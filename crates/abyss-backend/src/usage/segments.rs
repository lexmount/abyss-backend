//! The exchange layer of a session page: one segment's exchanges with their
//! times, models, token counts, and a preview of each request and response.

use std::collections::HashMap;

use diesel::Queryable;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    UsageEventResponse,
    preview::{ConversationPreview, PreviewQuery, Window, preview},
    streams::{SegmentExchange, SegmentRun},
};
use crate::error::AppError;

#[derive(Debug, Default, Deserialize)]
/// Query of a segment: how each exchange's preview is cut.
pub struct SegmentQuery {
    /// Runs of entries each preview gives; see [`PreviewQuery`].
    pub entries: Option<String>,
    /// Most UTF-16 code units of each previewed entry text.
    pub text_preview: Option<usize>,
}

#[derive(Debug)]
/// A validated [`SegmentQuery`].
pub struct ValidatedSegmentQuery {
    pub window: Window,
}

impl SegmentQuery {
    pub fn validate(self) -> Result<ValidatedSegmentQuery, AppError> {
        Ok(ValidatedSegmentQuery {
            window: Window::parse(&PreviewQuery {
                entries: self.entries,
                text_preview: self.text_preview,
            })?,
        })
    }
}

#[derive(Debug, Serialize)]
/// One segment's exchanges from the asked one to its end, all at once.
pub struct SegmentResponse {
    /// Session primary key.
    pub session_pk: Uuid,
    /// Head of the segment that now holds the asked exchange.
    pub segment: String,
    /// The exchanges in order.
    pub exchanges: Vec<SegmentExchangeResponse>,
}

#[derive(Debug, Serialize)]
/// One exchange with what its card shows.
pub struct SegmentExchangeResponse {
    #[serde(flatten)]
    pub exchange: SegmentExchange,
    /// Observation time of the request event.
    pub requested_at: Option<Timestamp>,
    /// Observation time of the response event.
    pub responded_at: Option<Timestamp>,
    /// Model of the request, else of the response.
    pub model: Option<String>,
    pub request_tokens: Option<TokenCounts>,
    pub response_tokens: Option<TokenCounts>,
    /// Response output tokens per second from request to response.
    pub response_tps: Option<f64>,
    pub request: Option<ConversationPreview>,
    pub response: Option<ConversationPreview>,
}

#[derive(Debug, Default, PartialEq, Eq, Queryable, Serialize)]
/// Token counts of one event as stored, or a sum of them.
pub struct TokenCounts {
    pub input: i64,
    pub output: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub total: i64,
}

impl TokenCounts {
    /// Adds `other` to these counts.
    pub const fn add(&mut self, other: &Self) {
        self.input = self.input.saturating_add(other.input);
        self.output = self.output.saturating_add(other.output);
        self.cache_read = self.cache_read.saturating_add(other.cache_read);
        self.cache_write = self.cache_write.saturating_add(other.cache_write);
        self.reasoning = self.reasoning.saturating_add(other.reasoning);
        self.total = self.total.saturating_add(other.total);
    }

    const fn of(event: &UsageEventResponse) -> Self {
        Self {
            input: event.token_usage.input_tokens,
            output: event.token_usage.output_tokens,
            cache_read: event.token_usage.cache_read_tokens,
            cache_write: event.token_usage.cache_write_tokens,
            reasoning: event.token_usage.reasoning_tokens,
            total: event.token_usage.total_tokens,
        }
    }
}

/// The primary keys of the events a run's exchanges hold.
pub fn run_event_pks(run: &SegmentRun) -> Vec<Uuid> {
    run.exchanges
        .iter()
        .flat_map(|exchange| [exchange.request_pk, exchange.response_pk])
        .flatten()
        .collect()
}

/// Fills a run with its events, keyed by primary key.
pub fn segment_response(
    session_pk: Uuid,
    run: SegmentRun,
    mut events: HashMap<Uuid, UsageEventResponse>,
    window: &Window,
) -> SegmentResponse {
    let exchanges = run
        .exchanges
        .into_iter()
        .map(|exchange| {
            let request = exchange.request_pk.and_then(|pk| events.remove(&pk));
            let response = exchange.response_pk.and_then(|pk| events.remove(&pk));
            let requested_at = request.as_ref().map(|event| event.observed_at);
            let responded_at = response.as_ref().map(|event| event.observed_at);
            let response_tokens = response.as_ref().map(TokenCounts::of);
            let output = response_tokens.as_ref().map_or(0, |tokens| tokens.output);
            SegmentExchangeResponse {
                response_tps: super::speed::timed(requested_at, responded_at, output)
                    .map(super::speed::per_second),
                requested_at,
                responded_at,
                model: request
                    .as_ref()
                    .or(response.as_ref())
                    .map(|event| event.llm.model.clone()),
                request_tokens: request.as_ref().map(TokenCounts::of),
                response_tokens,
                request: request.map(|event| preview(event, window)),
                response: response.map(|event| preview(event, window)),
                exchange,
            }
        })
        .collect();
    SegmentResponse {
        session_pk,
        segment: run.segment,
        exchanges,
    }
}
