//! Save and page confirmed examples at the authenticated owner's event boundary.

use crate::{
    error::AppError,
    usage::examples::{Example, ExampleQuery, SaveExample},
};
use diesel::{
    prelude::*,
    sql_query,
    sql_types::{BigInt, Nullable, Text},
};
use uuid::Uuid;

/// The insert authorizes the source row atomically. Repeating a submission updates the same example.
pub fn save(
    connection: &mut PgConnection,
    owner: Uuid,
    submission: Uuid,
    value: &SaveExample,
) -> Result<(), AppError> {
    const INSERT: &str = "INSERT INTO eval_examples (user_id, submission_id, source_event, dataset, input, expected)
        SELECT user_id, $2, id, $4, $5, $6 FROM llm_usage_events WHERE user_id = $1 AND id = $3
        ON CONFLICT (user_id, submission_id) DO UPDATE SET source_event = excluded.source_event, dataset = excluded.dataset, input = excluded.input, expected = excluded.expected";
    let count = sql_query(INSERT)
        .bind::<diesel::sql_types::Uuid, _>(owner)
        .bind::<diesel::sql_types::Uuid, _>(submission)
        .bind::<diesel::sql_types::Uuid, _>(value.source_event)
        .bind::<Text, _>(value.dataset.trim())
        .bind::<Text, _>(&value.input)
        .bind::<Text, _>(&value.expected)
        .execute(connection)?;
    if count == 0 {
        return Err(AppError::not_found("source event".into()));
    }
    Ok(())
}

/// Read bounded pages by insertion order. Only the omission flag is projected from capture metadata.
pub fn list(
    connection: &mut PgConnection,
    owner: Uuid,
    query: &ExampleQuery,
) -> Result<Box<[Example]>, AppError> {
    const PAGE: &str = "SELECT x.position, x.dataset, x.input, x.expected, CAST(e.session_pk AS TEXT) AS session_pk,
        CAST(x.source_event AS TEXT) AS source_event, (COALESCE(e.conversation->>'completeness', '') <> 'complete' OR COALESCE(jsonb_typeof(e.metadata->'omitted') = 'array' AND e.metadata->'omitted' <> '[]'::jsonb, false)) AS source_incomplete
        FROM eval_examples x JOIN llm_usage_events e ON e.id = x.source_event AND e.user_id = x.user_id
        WHERE x.user_id = $1 AND x.position < $2 AND (CAST($3 AS TEXT) IS NULL OR x.dataset = $3)
        ORDER BY x.position DESC LIMIT 20";
    Ok(sql_query(PAGE)
        .bind::<diesel::sql_types::Uuid, _>(owner)
        .bind::<BigInt, _>(query.before.unwrap_or(i64::MAX))
        .bind::<Nullable<Text>, _>(query.dataset.as_deref())
        .load::<Example>(connection)?
        .into_boxed_slice())
}
