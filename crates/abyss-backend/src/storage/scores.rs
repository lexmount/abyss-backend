//! Persistence of external scores on an authenticated owner's events.

use crate::{error::AppError, usage::scores::ExternalScore};
use diesel::{QueryableByName, RunQueryDsl, sql_query, sql_types::Text};
use uuid::Uuid;

#[cfg(feature = "postgres-es")]
use diesel::{PgConnection as ScoreConnection, sql_types::Uuid as ScoreId};
#[cfg(feature = "sqlite-fts")]
use diesel::{SqliteConnection as ScoreConnection, sql_types::Text as ScoreId};

// The two event stores use the same statements with their native ID encoding.
#[cfg(feature = "postgres-es")]
const fn storage_id(id: Uuid) -> Uuid {
    id
}
#[cfg(feature = "sqlite-fts")]
fn storage_id(id: Uuid) -> String {
    id.to_string()
}

/// Ownership and idempotency are enforced by a single database statement.
pub fn submit(
    connection: &mut ScoreConnection,
    owner: Uuid,
    event_pk: Uuid,
    score: &ExternalScore,
) -> Result<(), AppError> {
    let affected = sql_query(
        "INSERT INTO event_external_scores (event_pk, source, external_id, name, value_json)
         SELECT id, $1, $2, $3, $4 FROM llm_usage_events WHERE id = $5 AND user_id = $6
         ON CONFLICT (event_pk, source, external_id) DO UPDATE
         SET name = excluded.name, value_json = excluded.value_json",
    )
    .bind::<Text, _>(&score.source)
    .bind::<Text, _>(&score.external_id)
    .bind::<Text, _>(&score.name)
    .bind::<Text, _>(score.value.to_string())
    .bind::<ScoreId, _>(storage_id(event_pk))
    .bind::<ScoreId, _>(storage_id(owner))
    .execute(connection)?;
    if affected == 0 {
        return Err(AppError::not_found(format!(
            "usage event not found: {event_pk}"
        )));
    }
    Ok(())
}

#[derive(QueryableByName)]
struct ScoreRow {
    #[diesel(sql_type = Text)]
    source: String,
    #[diesel(sql_type = Text)]
    external_id: String,
    #[diesel(sql_type = Text)]
    name: String,
    #[diesel(sql_type = Text)]
    value_json: String,
}

/// Called inside the same read snapshot that authorized and loaded the event.
pub fn for_event(
    connection: &mut ScoreConnection,
    event_pk: Uuid,
) -> Result<Box<[ExternalScore]>, AppError> {
    sql_query(
        "SELECT source, external_id, name, value_json FROM event_external_scores
               WHERE event_pk = $1 ORDER BY source, external_id",
    )
    .bind::<ScoreId, _>(storage_id(event_pk))
    .load::<ScoreRow>(connection)?
    .into_iter()
    .map(|row| {
        Ok(ExternalScore {
            source: row.source,
            external_id: row.external_id,
            name: row.name,
            value: serde_json::from_str(&row.value_json)
                .map_err(|error| AppError::internal(format!("decode stored score: {error}")))?,
        })
    })
    .collect()
}
