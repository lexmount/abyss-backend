//! SQLite event counts and token sums of each session, by provider, model,
//! and agent version.

use diesel::{ExpressionMethods, QueryDsl, RunQueryDsl, SqliteConnection, upsert::excluded};
use uuid::Uuid;

use super::schema::session_usage::{
    self, agent_version, cache_read_tokens, cache_write_tokens, event_count, input_tokens,
    llm_model, llm_provider, output_tokens, reasoning_tokens, total_tokens,
};
use crate::{
    error::AppError,
    usage::{IngestUsageEvent, session_header::SessionUsage},
};

/// Adds one newly stored event, in the transaction that stored it.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "Diesel builds atomic SQL increments, not Rust integer additions."
)]
pub(super) fn add(
    connection: &mut SqliteConnection,
    session_pk: Uuid,
    event: &IngestUsageEvent,
) -> Result<(), AppError> {
    let tokens = &event.token_usage;
    diesel::insert_into(session_usage::table)
        .values((
            session_usage::session_pk.eq(session_pk.to_string()),
            llm_provider.eq(&event.llm.provider),
            llm_model.eq(&event.llm.model),
            agent_version.eq(event.agent.version.as_deref().unwrap_or_default()),
            event_count.eq(1_i64),
            input_tokens.eq(tokens.input_tokens.unwrap_or_default()),
            output_tokens.eq(tokens.output_tokens.unwrap_or_default()),
            cache_read_tokens.eq(tokens.cache_read_tokens.unwrap_or_default()),
            cache_write_tokens.eq(tokens.cache_write_tokens.unwrap_or_default()),
            reasoning_tokens.eq(tokens.reasoning_tokens.unwrap_or_default()),
            total_tokens.eq(tokens.total_tokens.unwrap_or_default()),
        ))
        .on_conflict((
            session_usage::session_pk,
            llm_provider,
            llm_model,
            agent_version,
        ))
        .do_update()
        .set((
            event_count.eq(event_count + 1_i64),
            input_tokens.eq(input_tokens + excluded(input_tokens)),
            output_tokens.eq(output_tokens + excluded(output_tokens)),
            cache_read_tokens.eq(cache_read_tokens + excluded(cache_read_tokens)),
            cache_write_tokens.eq(cache_write_tokens + excluded(cache_write_tokens)),
            reasoning_tokens.eq(reasoning_tokens + excluded(reasoning_tokens)),
            total_tokens.eq(total_tokens + excluded(total_tokens)),
        ))
        .execute(connection)?;
    Ok(())
}

/// The rows of one session the caller has already authorized.
pub(super) fn of_session(
    connection: &mut SqliteConnection,
    session_pk: Uuid,
) -> Result<Vec<SessionUsage>, AppError> {
    Ok(session_usage::table
        .filter(session_usage::session_pk.eq(session_pk.to_string()))
        .select((
            agent_version,
            llm_provider,
            llm_model,
            event_count,
            (
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
                reasoning_tokens,
                total_tokens,
            ),
        ))
        .load(connection)?)
}

#[cfg(test)]
mod tests {
    use diesel::{
        Connection, QueryDsl, RunQueryDsl, SqliteConnection, connection::SimpleConnection,
    };
    use serde_json::{Value, json};
    use uuid::Uuid;

    use super::super::{
        migrations,
        repository::{ingest_events, session_header},
        schema::agent_sessions,
    };
    use super::of_session;

    const OWNER_ID: Uuid = Uuid::from_u128(1);

    fn database() -> SqliteConnection {
        let mut database = SqliteConnection::establish(":memory:").expect("SQLite should open");
        migrations::run(&mut database).expect("migration should succeed");
        database
    }

    /// One event at `second` whose six token counts are all `tokens`.
    fn event(id: &str, second: i64, version: Option<&str>, model: &str, tokens: i64) -> Value {
        json!({
            "event_id": id,
            "observed_at": format!("2026-12-01T00:00:{second:02}Z"),
            "device": {"host_name": "local", "platform": "macos"},
            "agent": {"name": "codex", "version": version},
            "session_id": "session",
            "llm": {"provider": "openai", "model": model},
            "event_type": "response",
            "token_usage": {
                "input_tokens": tokens, "output_tokens": tokens,
                "cache_read_tokens": tokens, "cache_write_tokens": tokens,
                "reasoning_tokens": tokens, "total_tokens": tokens
            }
        })
    }

    fn ingest(database: &mut SqliteConnection, events: &[Value]) -> usize {
        let request = serde_json::from_value(json!({ "events": events })).expect("valid events");
        ingest_events(database, &request, OWNER_ID, 100)
            .expect("ingest should succeed")
            .accepted
    }

    fn session_pk(database: &mut SqliteConnection) -> Uuid {
        agent_sessions::table
            .select(agent_sessions::id)
            .first::<String>(database)
            .expect("one session")
            .parse()
            .expect("a UUID")
    }

    /// The stored rows as sortable text.
    fn rows(database: &mut SqliteConnection) -> Vec<String> {
        let session = session_pk(database);
        let mut rows = of_session(database, session)
            .expect("the session's rows")
            .into_iter()
            .map(|row| format!("{row:?}"))
            .collect::<Vec<_>>();
        rows.sort();
        rows
    }

    /// Late, repeated, and unversioned events over two models.
    fn mixed_session() -> SqliteConnection {
        let mut database = database();
        let first = [
            event("a", 5, Some("2.0"), "gpt-5", 1),
            event("b", 9, None, "gpt-5", 10),
            event("b", 9, None, "gpt-5", 10),
            event("c", 7, Some(""), "gpt-5", 100),
        ];
        assert_eq!(ingest(&mut database, &first), 3, "a repeat within a batch");
        let second = [
            event("a", 5, Some("2.0"), "gpt-5", 1),
            event("d", 2, Some("1.0"), "gpt-4", 1_000),
            event("e", 3, None, "gpt-5", 10_000),
        ];
        assert_eq!(ingest(&mut database, &second), 2, "a repeat across batches");
        database
    }

    #[test]
    fn the_header_sums_each_stored_event_once() {
        let mut database = mixed_session();
        assert_eq!(
            rows(&mut database).len(),
            3,
            "one row per version and model"
        );
        let session = session_pk(&mut database);
        let header = session_header(&mut database, OWNER_ID, session).expect("the header");
        let header = serde_json::to_value(header).expect("a JSON header");
        assert_eq!(header["event_count"], json!(5_i64));
        assert_eq!(header["tokens"]["input"], json!(11_111_i64));
        assert_eq!(header["tokens"]["total"], json!(11_111_i64));
        assert_eq!(
            header["agents"],
            json!([
                {"name": "codex", "version": null},
                {"name": "codex", "version": "1.0"},
                {"name": "codex", "version": "2.0"}
            ])
        );
        assert_eq!(header["models"], json!(["gpt-4", "gpt-5"]));
        assert_eq!(header["providers"], json!(["openai"]));
        assert_eq!(header["start"], json!("2026-12-01T00:00:02Z"));
        assert_eq!(header["end"], json!("2026-12-01T00:00:09Z"));
    }

    #[test]
    fn the_migration_backfills_what_ingestion_records() {
        let mut database = mixed_session();
        let ingested = rows(&mut database);
        for script in [
            include_str!("../../../migrations-sqlite/20261222000000_session_usage/down.sql"),
            include_str!("../../../migrations-sqlite/20261222000000_session_usage/up.sql"),
        ] {
            database.batch_execute(script).expect("the migration runs");
        }
        assert_eq!(rows(&mut database), ingested);
        assert_eq!(
            ingest(&mut database, &[event("f", 8, None, "gpt-5", 5)]),
            1,
            "a new event joins a backfilled row"
        );
        assert_eq!(rows(&mut database).len(), ingested.len());
    }
}
