//! PostgreSQL event counts and token sums of each session, by provider, model,
//! and agent version.

use diesel::{ExpressionMethods, PgConnection, QueryDsl, RunQueryDsl, upsert::excluded};
use uuid::Uuid;

use crate::{
    db::schema::session_usage::{
        self, agent_version, cache_read_tokens, cache_write_tokens, event_count, input_tokens,
        llm_model, llm_provider, output_tokens, reasoning_tokens, total_tokens,
    },
    error::AppError,
    usage::{IngestUsageEvent, session_header::SessionUsage},
};

/// Adds one newly stored event, in the transaction that stored it. That
/// transaction already holds the row lock of the event's session, so additions
/// to one session run one after another.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "Diesel builds atomic SQL increments, not Rust integer additions."
)]
pub(super) fn add(
    connection: &mut PgConnection,
    session_pk: Uuid,
    event: &IngestUsageEvent,
) -> Result<(), AppError> {
    let tokens = &event.token_usage;
    diesel::insert_into(session_usage::table)
        .values((
            session_usage::session_pk.eq(session_pk),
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
    connection: &mut PgConnection,
    session_pk: Uuid,
) -> Result<Vec<SessionUsage>, AppError> {
    Ok(session_usage::table
        .filter(session_usage::session_pk.eq(session_pk))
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
