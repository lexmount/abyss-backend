//! Page immutable response conversations and locate supported file calls in one owner snapshot.

use super::repository::session_structure;
use crate::db::schema::{devices, llm_usage_events};
use crate::{
    error::AppError,
    usage::file_access::{
        FileAccessPage, FileAccessQuery, Observation, SCAN_SIZE, floor_to_microsecond,
    },
};
use diesel::{
    dsl::sql,
    prelude::*,
    sql_types::{Bool, Timestamptz, Uuid as SqlUuid},
};
use jiff_diesel::ToDiesel as _;
use uuid::Uuid;

type Row = (
    Uuid,
    Uuid,
    String,
    jiff_diesel::Timestamp,
    String,
    String,
    serde_json::Value,
);

pub(super) fn page(
    connection: &mut PgConnection,
    owner: Uuid,
    filters: &FileAccessQuery,
) -> Result<FileAccessPage, AppError> {
    connection
        .build_transaction()
        .read_only()
        .repeatable_read()
        .run(|connection| {
            use llm_usage_events as e;
            let mut query = e::table
                .inner_join(devices::table)
                .filter(e::user_id.eq(owner))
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
                let time = floor.to_diesel();
                query = if from == floor {
                    query.filter(e::observed_at.ge(time))
                } else {
                    query.filter(e::observed_at.gt(time))
                };
            }
            if let Some(to) = filters.to {
                let floor = floor_to_microsecond(to);
                let time = floor.to_diesel();
                query = if to == floor {
                    query.filter(e::observed_at.lt(time))
                } else {
                    query.filter(e::observed_at.le(time))
                };
            }
            if let Some((before, id)) = filters.before.zip(filters.before_id) {
                let time = before.to_diesel();

                // Keep the pair in a single index range, including at tied timestamps.
                let operator = if filters.offset.is_some() {
                    " <= ("
                } else {
                    " < ("
                };
                query = query.filter(
                    sql::<Bool>("(llm_usage_events.observed_at, llm_usage_events.id)")
                        .sql(operator)
                        .bind::<Timestamptz, _>(time)
                        .sql(", ")
                        .bind::<SqlUuid, _>(id)
                        .sql(")"),
                );
            }
            let rows = query
                .limit(i64::from(SCAN_SIZE.saturating_add(1)))
                .load::<Row>(connection)?;
            let observations = rows
                .into_iter()
                .map(
                    |(
                        event_pk,
                        session_pk,
                        session_id,
                        observed_at,
                        agent,
                        platform,
                        conversation,
                    )| Observation {
                        event_pk,
                        session_pk,
                        session_id,
                        observed_at: observed_at.to_jiff(),
                        agent,
                        platform,
                        conversation,
                    },
                )
                .collect();
            FileAccessPage::from_observations(observations, filters, |session_pk| {
                session_structure(connection, owner, session_pk)
            })
        })
}
