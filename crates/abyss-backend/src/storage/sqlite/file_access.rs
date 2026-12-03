//! Page immutable response conversations and locate supported file calls in one owner snapshot.

use super::{
    models::{parse_uuid, timestamp_from_micros},
    repository::{session_structure, timestamp_to_micros},
    schema::{devices, llm_usage_events},
};
use crate::{
    error::AppError,
    usage::file_access::{
        FileAccessPage, FileAccessQuery, Observation, SCAN_SIZE, floor_to_microsecond,
    },
};
use diesel::{
    dsl::sql,
    prelude::*,
    sql_types::{BigInt, Bool, Text},
};
use uuid::Uuid;

type Row = (String, String, String, i64, String, String, String);

pub(super) fn page(
    connection: &mut SqliteConnection,
    owner: Uuid,
    filters: &FileAccessQuery,
) -> Result<FileAccessPage, AppError> {
    connection.transaction(|connection| {
        use llm_usage_events as e;
        let mut query = e::table
            .inner_join(devices::table)
            .filter(e::user_id.eq(owner.to_string()))
            .filter(e::event_type.eq("response"))
            .filter(e::conversation.is_not_null())
            .select((
                e::id,
                e::session_pk,
                e::session_id,
                e::observed_at,
                e::agent_name,
                devices::platform,
                e::conversation.assume_not_null(),
            ))
            .order((e::observed_at.desc(), e::id.desc()))
            .into_boxed();
        if let Some(agent) = &filters.agent {
            query = query.filter(e::agent_name.eq(agent));
        }
        if let Some(platform) = &filters.platform {
            query = query.filter(devices::platform.eq(platform));
        }
        if let Some(from) = filters.from {
            let floor = floor_to_microsecond(from);
            let time = timestamp_to_micros(floor);
            query = if from == floor {
                query.filter(e::observed_at.ge(time))
            } else {
                query.filter(e::observed_at.gt(time))
            };
        }
        if let Some(to) = filters.to {
            let floor = floor_to_microsecond(to);
            let time = timestamp_to_micros(floor);
            query = if to == floor {
                query.filter(e::observed_at.lt(time))
            } else {
                query.filter(e::observed_at.le(time))
            };
        }
        if let Some((before, id)) = filters.before.zip(filters.before_id) {
            let time = timestamp_to_micros(before);
            let id = id.to_string();
            // Keep the pair in a single index range, including at tied timestamps.
            let operator = if filters.offset.is_some() {
                " <= ("
            } else {
                " < ("
            };
            query = query.filter(
                sql::<Bool>("(llm_usage_events.observed_at, llm_usage_events.id)")
                    .sql(operator)
                    .bind::<BigInt, _>(time)
                    .sql(", ")
                    .bind::<Text, _>(id)
                    .sql(")"),
            );
        }
        let rows = query
            .limit(i64::from(SCAN_SIZE.saturating_add(1)))
            .load::<Row>(connection)?;
        let observations = rows
            .into_iter()
            .map(
                |(event_pk, session_pk, session_id, observed_at, agent, platform, conversation)| {
                    Ok(Observation {
                        event_pk: parse_uuid(&event_pk, "event id")?,
                        session_pk: parse_uuid(&session_pk, "session pk")?,
                        session_id,
                        observed_at: timestamp_from_micros(observed_at)?,
                        agent,
                        platform,
                        conversation: serde_json::from_str(&conversation).map_err(|e| {
                            AppError::internal(format!("invalid stored conversation: {e}"))
                        })?,
                    })
                },
            )
            .collect::<Result<Vec<_>, AppError>>()?;
        FileAccessPage::from_observations(observations, filters, |session_pk| {
            session_structure(connection, owner, session_pk)
        })
    })
}
