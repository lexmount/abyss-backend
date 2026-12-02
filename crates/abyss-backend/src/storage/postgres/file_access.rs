//! Page immutable response conversations and locate supported file calls in one owner snapshot.

use super::repository::session_structure;
use crate::db::schema::{devices, llm_usage_events};
use crate::{
    error::AppError,
    usage::file_access::{Cursor, FileAccessPage, Observation, PAGE_SIZE},
};
use diesel::prelude::*;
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
    cursor: Option<Cursor>,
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
            if let Some(cursor) = cursor {
                let time = cursor.before.to_diesel();
                query = query.filter(
                    e::observed_at
                        .lt(time)
                        .or(e::observed_at.eq(time).and(e::id.lt(cursor.before_id))),
                );
            }
            let rows = query
                .limit(i64::from(PAGE_SIZE.saturating_add(1)))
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
            FileAccessPage::from_observations(observations, |session_pk| {
                session_structure(connection, owner, session_pk)
            })
        })
}
