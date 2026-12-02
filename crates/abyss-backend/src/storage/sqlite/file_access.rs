//! Page immutable response conversations and locate supported file calls in one owner snapshot.

use super::{
    models::{parse_uuid, timestamp_from_micros},
    repository::{session_structure, timestamp_to_micros},
    schema::{devices, llm_usage_events},
};
use crate::{
    error::AppError,
    usage::file_access::{Cursor, FileAccessPage, Observation, PAGE_SIZE},
};
use diesel::prelude::*;
use uuid::Uuid;

type Row = (String, String, String, i64, String, String, String);

pub(super) fn page(
    connection: &mut SqliteConnection,
    owner: Uuid,
    cursor: Option<Cursor>,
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
        if let Some(cursor) = cursor {
            let time = timestamp_to_micros(cursor.before);
            query = query.filter(
                e::observed_at.lt(time).or(e::observed_at
                    .eq(time)
                    .and(e::id.lt(cursor.before_id.to_string()))),
            );
        }
        let rows = query
            .limit(i64::from(PAGE_SIZE.saturating_add(1)))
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
        FileAccessPage::from_observations(observations, |session_pk| {
            session_structure(connection, owner, session_pk)
        })
    })
}
