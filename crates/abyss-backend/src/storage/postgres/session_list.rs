//! PostgreSQL session index ordered by latest activity.

use diesel::{
    PgConnection, QueryableByName, RunQueryDsl, sql_query,
    sql_types::{Array, BigInt, Bool, Integer, Nullable, Text, Timestamptz, Uuid as SqlUuid},
};
use jiff::Timestamp;
use jiff_diesel::ToDiesel as _;
use uuid::Uuid;

use crate::{
    error::AppError,
    usage::{
        session_list::{SessionListItem, SessionListResponse, ValidatedSessionListQuery},
        streams::EntryLabel,
    },
};

use super::repository::session_structure;

/// Per-session activity with the filters that apply before paging, read from
/// session rows and `session_usage`. A platform filter needs one device from
/// matching events because a session's current device can change. The scalar
/// lookup picks a single device so it cannot multiply the session totals.
///
/// Bind order: `$1` owner, `$2`/`$3` agent filter flag and names, `$4`/`$5`
/// lower activity bound, `$6`/`$7` upper start bound, `$8`/`$9` providers and
/// `$10`/`$11` models a session must have used at least one of.
/// `$12`/`$13` filter the device platform.
/// `$14`/`$15` limit the candidates by session key.
const ACTIVITY_CTE: &str = "\
    WITH activity AS ( \
        SELECT \
            s.id AS session_pk, \
            s.session_id AS session_id, \
            s.agent_name AS agent_name, \
            s.agent_version AS agent_version, \
            d.host_name AS host_name, \
            d.platform AS platform, \
            s.started_at AS started_at, \
            s.ended_at AS ended_at, \
            COALESCE(s.ended_at, s.started_at) AS last_activity_at, \
            COALESCE(SUM(u.event_count), 0)::bigint AS events, \
            COALESCE(SUM(u.total_tokens), 0)::bigint AS total_tokens, \
            st.title_event_pk AS title_event_pk, \
            title_facts.label_index AS title_entry_index, \
            title_facts.label_text AS title_text, \
            title_facts.label_length AS title_length, \
            st.purpose AS purpose \
        FROM agent_sessions s \
        JOIN devices d ON d.id = CASE WHEN $12 THEN ( \
            SELECT e.device_context_id FROM llm_usage_events e \
            JOIN devices ed ON ed.id = e.device_context_id \
            WHERE e.session_pk = s.id AND e.user_id = s.user_id \
                AND ed.platform = ANY($13) \
                AND ($4 = false OR e.observed_at >= $5) \
                AND ($6 = false OR e.observed_at < $7) \
                AND ($8 = false OR e.llm_provider = ANY($9)) \
                AND ($10 = false OR e.llm_model = ANY($11)) \
            ORDER BY e.observed_at DESC, e.id DESC LIMIT 1 \
        ) ELSE s.device_context_id END \
        LEFT JOIN session_titles st ON st.session_pk = s.id \
        LEFT JOIN llm_usage_event_stream_facts title_facts ON title_facts.event_pk = st.title_event_pk \
        LEFT JOIN session_usage u ON u.session_pk = s.id \
        WHERE s.user_id = $1 \
            AND ($2 = false OR s.agent_name = ANY($3)) \
            AND ($14 = false OR s.id = ANY($15)) \
            AND ($12 OR $8 = false OR EXISTS ( \
                SELECT 1 FROM session_usage p \
                WHERE p.session_pk = s.id AND p.llm_provider = ANY($9))) \
            AND ($12 OR $10 = false OR EXISTS ( \
                SELECT 1 FROM session_usage m \
                WHERE m.session_pk = s.id AND m.llm_model = ANY($11))) \
        GROUP BY s.id, d.host_name, d.platform, st.title_event_pk, \
                 title_facts.label_index, title_facts.label_text, title_facts.label_length, st.purpose \
    ), \
    filtered AS ( \
        SELECT * FROM activity \
        WHERE ($4 = false OR last_activity_at >= $5) \
            AND ($6 = false OR started_at < $7) \
    ) ";

#[derive(QueryableByName)]
struct SessionListRow {
    #[diesel(sql_type = SqlUuid)]
    session_pk: Uuid,
    #[diesel(sql_type = Text)]
    session_id: String,
    #[diesel(sql_type = Text)]
    agent_name: String,
    #[diesel(sql_type = Nullable<Text>)]
    agent_version: Option<String>,
    #[diesel(sql_type = Text)]
    host_name: String,
    #[diesel(sql_type = Text)]
    platform: String,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = jiff_diesel::Timestamp)]
    started_at: Timestamp,
    #[diesel(sql_type = Nullable<Timestamptz>)]
    #[diesel(deserialize_as = jiff_diesel::NullableTimestamp)]
    ended_at: Option<Timestamp>,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = jiff_diesel::Timestamp)]
    last_activity_at: Timestamp,
    #[diesel(sql_type = BigInt)]
    events: i64,
    #[diesel(sql_type = BigInt)]
    total_tokens: i64,
    #[diesel(sql_type = Nullable<SqlUuid>)]
    title_event_pk: Option<Uuid>,
    #[diesel(sql_type = Nullable<Integer>)]
    title_entry_index: Option<i32>,
    #[diesel(sql_type = Nullable<Text>)]
    title_text: Option<String>,
    #[diesel(sql_type = Nullable<Integer>)]
    title_length: Option<i32>,
    #[diesel(sql_type = Nullable<Text>)]
    purpose: Option<String>,
}

#[derive(QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    total: i64,
}

pub(super) fn list_sessions(
    connection: &mut PgConnection,
    user_id: Uuid,
    query: &ValidatedSessionListQuery,
) -> Result<SessionListResponse, AppError> {
    let has_agents = !query.agent_names.is_empty();
    let from = query.from.unwrap_or(Timestamp::UNIX_EPOCH);
    let to = query.to.unwrap_or(Timestamp::UNIX_EPOCH);

    let total = sql_query(format!(
        "{ACTIVITY_CTE} SELECT COUNT(*)::bigint AS total FROM filtered"
    ))
    .bind::<SqlUuid, _>(user_id)
    .bind::<Bool, _>(has_agents)
    .bind::<Array<Text>, _>(&query.agent_names)
    .bind::<Bool, _>(query.from.is_some())
    .bind::<Timestamptz, _>(from.to_diesel())
    .bind::<Bool, _>(query.to.is_some())
    .bind::<Timestamptz, _>(to.to_diesel())
    .bind::<Bool, _>(!query.llm_providers.is_empty())
    .bind::<Array<Text>, _>(&query.llm_providers)
    .bind::<Bool, _>(!query.llm_models.is_empty())
    .bind::<Array<Text>, _>(&query.llm_models)
    .bind::<Bool, _>(!query.platforms.is_empty())
    .bind::<Array<Text>, _>(&query.platforms)
    .bind::<Bool, _>(!query.session_pks.is_empty())
    .bind::<Array<SqlUuid>, _>(&query.session_pks)
    .get_result::<CountRow>(connection)?
    .total;

    let rows = sql_query(format!(
        "{ACTIVITY_CTE} SELECT * FROM filtered \
         ORDER BY last_activity_at DESC, session_pk DESC LIMIT $16 OFFSET $17"
    ))
    .bind::<SqlUuid, _>(user_id)
    .bind::<Bool, _>(has_agents)
    .bind::<Array<Text>, _>(&query.agent_names)
    .bind::<Bool, _>(query.from.is_some())
    .bind::<Timestamptz, _>(from.to_diesel())
    .bind::<Bool, _>(query.to.is_some())
    .bind::<Timestamptz, _>(to.to_diesel())
    .bind::<Bool, _>(!query.llm_providers.is_empty())
    .bind::<Array<Text>, _>(&query.llm_providers)
    .bind::<Bool, _>(!query.llm_models.is_empty())
    .bind::<Array<Text>, _>(&query.llm_models)
    .bind::<Bool, _>(!query.platforms.is_empty())
    .bind::<Array<Text>, _>(&query.platforms)
    .bind::<Bool, _>(!query.session_pks.is_empty())
    .bind::<Array<SqlUuid>, _>(&query.session_pks)
    .bind::<BigInt, _>(i64::from(query.page_size))
    .bind::<BigInt, _>(query.offset)
    .load::<SessionListRow>(connection)?;

    let turns = rows
        .iter()
        .map(|row| {
            Ok(session_structure(connection, user_id, row.session_pk)?
                .summary()
                .turns)
        })
        .collect::<Result<Vec<_>, AppError>>()?;
    let items = rows
        .into_iter()
        .zip(turns)
        .map(|(row, turns)| SessionListItem {
            session_pk: row.session_pk,
            session_id: row.session_id,
            agent_name: row.agent_name,
            agent_version: row.agent_version,
            host_name: row.host_name,
            platform: row.platform,
            started_at: row.started_at,
            ended_at: row.ended_at,
            last_activity_at: row.last_activity_at,
            turns,
            events: row.events,
            total_tokens: row.total_tokens,
            title: EntryLabel::from_columns(
                row.title_event_pk,
                row.title_entry_index,
                row.title_text,
                row.title_length,
            ),
            purpose: row.purpose,
        })
        .collect();
    Ok(SessionListResponse::new(query, total, items))
}
