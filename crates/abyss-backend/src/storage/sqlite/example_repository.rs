//! Save and page confirmed examples at the authenticated owner's event boundary.

use crate::{
    error::AppError,
    usage::examples::{Example, ExampleDraft, ExamplePage, ExampleQuery, PAGE_SIZE, SaveExample},
};
use diesel::{
    prelude::*,
    sql_query,
    sql_types::{BigInt, Nullable, Text},
};
use uuid::Uuid;

/// The insert authorizes the source row atomically. Repeating a submission updates the same example.
pub fn save(
    connection: &mut SqliteConnection,
    owner: Uuid,
    submission: Uuid,
    value: &SaveExample,
) -> Result<(), AppError> {
    const INSERT: &str = "INSERT INTO eval_examples (user_id, submission_id, source_event, dataset, input, expected)
        SELECT user_id, ?2, id, ?4, ?5, ?6 FROM llm_usage_events WHERE user_id = ?1 AND id = ?3
        ON CONFLICT (user_id, submission_id) DO UPDATE SET source_event = excluded.source_event, dataset = excluded.dataset, input = excluded.input, expected = excluded.expected";
    let count = sql_query(INSERT)
        .bind::<Text, _>(owner.to_string())
        .bind::<Text, _>(submission.to_string())
        .bind::<Text, _>(value.source_event.to_string())
        .bind::<Text, _>(value.dataset.trim())
        .bind::<Text, _>(&value.input)
        .bind::<Text, _>(&value.expected)
        .execute(connection)?;
    if count == 0 {
        return Err(AppError::not_found("source event".into()));
    }
    Ok(())
}

const CAPTURE_COLUMNS: &str = "e.conversation->>'completeness' AS completeness, COALESCE(e.metadata->'omitted', '[]') AS omitted";

/// The stored request facts delimit the new user entries. An unlabeled or undecoded request starts blank.
pub fn draft(
    connection: &mut SqliteConnection,
    owner: Uuid,
    event: Uuid,
) -> Result<ExampleDraft, AppError> {
    let sql = format!("SELECT COALESCE((SELECT group_concat(text, char(10)) FROM (
                SELECT j.value->>'text' AS text FROM json_each(e.conversation, '$.entries') j
                WHERE j.key BETWEEN f.new_from AND f.label_index
                  AND j.type = 'object' AND j.value->>'role' = 'user' AND json_type(j.value, '$.text') = 'text'
                  AND j.value->>'text' <> '' ORDER BY j.key)), '') AS input, {CAPTURE_COLUMNS}
        FROM llm_usage_events e LEFT JOIN llm_usage_event_stream_facts f ON f.event_pk = e.id
        WHERE e.user_id = ?1 AND e.id = ?2");
    sql_query(sql)
        .bind::<Text, _>(owner.to_string())
        .bind::<Text, _>(event.to_string())
        .get_result(connection)
        .optional()?
        .ok_or_else(|| AppError::not_found("source event".into()))
}

/// Read bounded pages by insertion order. Project only the two capture-status fields from the source.
pub fn list(
    connection: &mut SqliteConnection,
    owner: Uuid,
    query: &ExampleQuery,
) -> Result<ExamplePage, AppError> {
    let sql = format!("SELECT x.position, x.dataset, x.input, x.expected, CAST(e.session_pk AS TEXT) AS session_pk,
        CAST(x.source_event AS TEXT) AS source_event, {CAPTURE_COLUMNS}
        FROM eval_examples x JOIN llm_usage_events e ON e.id = x.source_event AND e.user_id = x.user_id
        WHERE x.user_id = ?1 AND x.position < ?2 AND (CAST(?3 AS TEXT) IS NULL OR x.dataset = ?3)
        ORDER BY x.position DESC LIMIT {}", PAGE_SIZE + 1);
    let rows = sql_query(sql)
        .bind::<Text, _>(owner.to_string())
        .bind::<BigInt, _>(query.before.unwrap_or(i64::MAX))
        .bind::<Nullable<Text>, _>(query.dataset.as_deref())
        .load::<Example>(connection)?;
    Ok(ExamplePage::from_rows(rows))
}
