//! Persist notes beside immutable events and limit access to the authenticated owner.

use crate::{error::AppError, usage::annotations::ResponseAnnotation};
use diesel::{
    RunQueryDsl, SqliteConnection, sql_query,
    sql_types::{Integer, Text},
};
use uuid::Uuid;

/// Listing an inaccessible event yields the same empty collection as an unknown event.
pub fn list(
    connection: &mut SqliteConnection,
    owner: Uuid,
    event: Uuid,
) -> Result<Vec<ResponseAnnotation>, AppError> {
    Ok(sql_query(
        "SELECT a.entry_index, a.start_offset, a.end_offset, a.note
        FROM response_annotations a JOIN llm_usage_events e ON e.id = a.event_pk
        WHERE e.id = $1 AND e.user_id = $2 ORDER BY a.entry_index, a.start_offset, a.end_offset",
    )
    .bind::<Text, _>(event.to_string())
    .bind::<Text, _>(owner.to_string())
    .load(connection)?)
}

/// The primary key makes retries and edits to the same selected range atomic.
pub fn save(
    connection: &mut SqliteConnection,
    owner: Uuid,
    event: Uuid,
    annotation: &ResponseAnnotation,
) -> Result<(), AppError> {
    let source = super::repository::usage_event(connection, owner, event)?;
    annotation.validate(&source.event_type, source.conversation.as_ref())?;
    sql_query(
        "INSERT INTO response_annotations (event_pk, entry_index, start_offset, end_offset, note)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (event_pk, entry_index, start_offset, end_offset) DO UPDATE SET note = excluded.note",
    )
    .bind::<Text, _>(event.to_string())
    .bind::<Integer, _>(annotation.entry_index)
    .bind::<Integer, _>(annotation.start_offset)
    .bind::<Integer, _>(annotation.end_offset)
    .bind::<Text, _>(&annotation.note)
    .execute(connection)?;
    Ok(())
}
