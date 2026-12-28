//! API contracts and shared transformations for Agent usage collection.
//!
//! Ingest types preserve collector-provided observations, while response types
//! expose the normalized device/session hierarchy returned by every storage
//! backend. Deterministic validation and metadata transformations live here;
//! backend-specific persistence stays behind the storage compatibility layer.

pub mod annotations;
/// Image attachment contracts and validation.
pub mod attachments;
/// Comparison chart contracts.
pub mod comparison;
mod conversation;
/// Opaque diagnostic-capture ingest contracts.
pub mod diagnostics;
mod event;
pub mod file_access;
pub mod persistence;
/// Previews of an event's conversation entries.
pub mod preview;
/// One segment's exchanges for the session page.
pub mod segments;
/// The header of the session page.
pub mod session_header;
/// Owner-scoped session index contracts.
pub mod session_list;
mod speed;
/// Streams of a session: stream facts, bases, and segments.
pub mod streams;
/// Local calendar days for summaries grouped by day.
pub mod time_zone;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

pub use self::event::{
    DeclaredIds, EventAgent, EventDevice, EventLlm, EventTokenUsage, RecordedMetadata,
    UsageEventListItem, UsageEventResponse,
};

#[derive(Deserialize)]
/// Atomic batch accepted by the event-ingestion endpoint.
pub struct IngestEventsRequest {
    /// Usage observations to validate and persist.
    pub events: Vec<IngestUsageEvent>,
    /// Optional captures correlated with events from this same request.
    #[serde(default)]
    pub diagnostic_captures: Vec<diagnostics::IngestDiagnosticCapture>,
}

#[derive(Debug, Deserialize)]
/// One collector-observed LLM request or response.
pub struct IngestUsageEvent {
    /// Collector-generated global idempotency key.
    pub event_id: String,
    /// Time at which the collector observed the event.
    pub observed_at: Timestamp,
    /// Host context associated with the event.
    pub device: DevicePayload,
    /// Agent implementation that produced the event.
    pub agent: AgentPayload,
    /// Agent-native session identifier.
    pub session_id: String,
    /// Provider identity of the response this exchange produced; both events
    /// of the exchange carry it.
    pub response_id: Option<String>,
    /// The response this exchange's request continues after; the request then
    /// carries only the messages added since.
    pub previous_response_id: Option<String>,
    /// Id of the sub-agent this exchange belongs to, as the client declares
    /// it; absent on the main line and its side requests.
    pub subagent_id: Option<String>,
    /// Id of the sub-agent that started this one, as the client declares it;
    /// absent when the main line started it.
    pub parent_subagent_id: Option<String>,
    /// The turn this exchange works for: the user input that started it, as
    /// the client declares it. A sub-agent and a side request carry the value
    /// of the turn they work for.
    pub turn_id: Option<String>,
    /// LLM provider and model labels.
    pub llm: LlmPayload,
    /// Whether the event represents the request or response side of a call.
    pub event_type: UsageEventType,
    /// Conversation of the `AgentEvent`, stored exactly as received.
    #[serde(default)]
    pub conversation: Option<Value>,
    /// Token counters of the `AgentEvent`; absent counters are stored as zero.
    #[serde(default)]
    pub token_usage: TokenUsagePayload,
    /// Collector metadata retained with the raw event; the conversation is
    /// not part of it.
    #[serde(default = "empty_metadata")]
    pub metadata: Value,
    /// Optional image metadata and content ordered within the event.
    #[serde(default)]
    pub attachments: Vec<attachments::IngestImageAttachment>,
}

#[derive(Debug, Deserialize)]
/// Collector-supplied host identity used to group events by device context.
pub struct DevicePayload {
    /// User-visible host name, stored exactly as received.
    pub host_name: String,
    /// Operating-system or runtime platform label, stored exactly as received.
    pub platform: String,
    /// Optional operating-system version observed by the collector.
    pub os_version: Option<String>,
}

#[derive(Debug, Deserialize)]
/// Collector-supplied Agent identity.
pub struct AgentPayload {
    /// Agent name identified by the collector, stored exactly as received.
    pub name: String,
    /// Optional Agent build or release version.
    pub version: Option<String>,
}

#[derive(Debug, Deserialize)]
/// Collector-supplied LLM target identity.
pub struct LlmPayload {
    /// Provider name, stored exactly as received.
    pub provider: String,
    /// Provider-specific model identifier.
    pub model: String,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
/// Side of the LLM exchange represented by an event.
pub enum UsageEventType {
    /// Prompt or tool request sent to the provider.
    Request,
    /// Provider response returned to the Agent.
    Response,
}

impl UsageEventType {
    /// Returns the canonical value stored by backends and returned by APIs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Response => "response",
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[expect(
    clippy::struct_field_names,
    reason = "Public JSON token usage fields intentionally include the token suffix."
)]
/// Token counters of the `AgentEvent`, stored as sent.
///
/// Input, cache read, cache write, and output counters are disjoint;
/// reasoning is a breakdown of output.
pub struct TokenUsagePayload {
    /// Input tokens neither read from nor written into a provider cache.
    pub input_tokens: Option<i64>,
    /// Output tokens, including reasoning.
    pub output_tokens: Option<i64>,
    /// Input tokens served from a provider cache.
    pub cache_read_tokens: Option<i64>,
    /// Input tokens written to a provider cache.
    pub cache_write_tokens: Option<i64>,
    /// Part of output tokens spent on reasoning.
    pub reasoning_tokens: Option<i64>,
    /// Sum of the four disjoint counters.
    pub total_tokens: Option<i64>,
}

#[derive(Debug, Serialize)]
/// Counts returned after an atomic ingest batch finishes.
pub struct IngestEventsResponse {
    /// Newly persisted usage events.
    pub accepted: usize,
    /// Events skipped because their `event_id` already exists.
    pub duplicates: usize,
    /// Per-event rejection count; currently always zero because batches are atomic.
    pub rejected: usize,
    /// Per-event errors; currently empty because validation fails the whole request.
    pub errors: Vec<String>,
    /// Newly persisted diagnostic captures.
    pub accepted_diagnostic_captures: usize,
    /// Captures skipped because their `(user_id, capture_id)` already exists.
    pub duplicate_diagnostic_captures: usize,
}

#[derive(Clone, Debug, Deserialize)]
/// Filters, dimensions, and bounds for token-usage aggregation.
pub struct SummaryQuery {
    /// Inclusive lower observation-time bound.
    pub from: Option<Timestamp>,
    /// Exclusive upper observation-time bound.
    pub to: Option<Timestamp>,
    /// Comma-separated grouping dimensions.
    pub group_by: Option<String>,
    /// IANA time zone whose calendar days the `day` dimension follows; UTC
    /// when absent.
    pub tz: Option<String>,
    /// Selects the full or token-only response shape.
    pub fields: Option<SummaryFields>,
    /// Include one runtime estimate over the full filtered set, before grouping.
    #[serde(default)]
    pub include_runtime: bool,
    /// User UUID, name, or email filter retained for the summary contract.
    pub user_filter: Option<String>,
    /// Agent-name filter; repeat the key to match any of several Agents.
    #[serde(default)]
    pub agent_name: Vec<String>,
    /// Reported operating system; repeat the key to match any selected platform.
    #[serde(default)]
    pub platform: Vec<String>,
    /// Agent-native session identifier filter; repeat the key to match any of several.
    #[serde(default)]
    pub session_id: Vec<String>,
    /// LLM provider filter; repeat the key to match any of several providers.
    #[serde(default)]
    pub llm_provider: Vec<String>,
    /// LLM model filter; repeat the key to match any of several models.
    #[serde(default)]
    pub llm_model: Vec<String>,
    /// Event-side filter.
    pub event_type: Option<String>,
    /// Requested aggregate row limit.
    pub limit: Option<i64>,
}

impl SummaryQuery {
    /// Timing needs both sides of a call and is never part of a token projection.
    pub(crate) fn estimates_runtime(&self) -> bool {
        self.include_runtime
            && self.fields != Some(SummaryFields::TokenUsage)
            && self
                .event_type
                .as_deref()
                .is_none_or(|side| side.trim().is_empty())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
/// Response projection requested from the summary endpoint.
pub enum SummaryFields {
    /// Return dimensions, event counts, and every token counter.
    Full,
    /// Return only the day and disjoint token counters used by charts.
    TokenUsage,
}

#[derive(Debug, Serialize)]
/// Full summary response grouped by the requested dimensions.
pub struct SummaryResponse {
    /// Inclusive lower bound echoed from the request.
    pub from: Option<Timestamp>,
    /// Exclusive upper bound echoed from the request.
    pub to: Option<Timestamp>,
    /// Normalized grouping dimensions actually applied.
    pub group_by: Vec<String>,
    /// Aggregate rows ordered by token usage and stable tie-breakers.
    pub rows: Vec<SummaryRow>,
    /// Sum of active session intervals, omitted without a measurable pair.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_runtime_ms: Option<i64>,
    /// Reserved cursor field; summary queries are currently single-page.
    pub next_page_token: Option<String>,
}

#[derive(Debug, Serialize)]
/// One aggregate bucket from the full usage summary.
pub struct SummaryRow {
    /// This Agent's observed work, only when grouped solely by Agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_runtime_ms: Option<i64>,
    /// UTC calendar day when grouped by day.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub day: Option<String>,
    /// Owner UUID when grouped by user.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<Uuid>,
    /// Owner display name when grouped by user.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_name: Option<String>,
    /// Owner email when grouped by user.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_email: Option<String>,
    /// Device host name when grouped by device.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_name: Option<String>,
    /// Operating system when grouped by device or platform.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    /// Device OS version when grouped by device.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub os_version: Option<String>,
    /// Agent name as reported by the collector, when grouped by Agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    /// LLM provider when grouped by provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_provider: Option<String>,
    /// LLM model when grouped by model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_model: Option<String>,
    /// Request or response value when grouped by event type.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_type: Option<String>,
    /// Distinct sessions in this bucket.
    pub sessions: usize,
    /// Request events in this bucket.
    pub requests: i64,
    /// Response events in this bucket.
    pub responses: i64,
    /// Summed input tokens.
    pub input_tokens: i64,
    /// Summed output tokens.
    pub output_tokens: i64,
    /// Summed cache-read tokens.
    pub cache_read_tokens: i64,
    /// Summed cache-write tokens.
    pub cache_write_tokens: i64,
    /// Summed reasoning tokens.
    pub reasoning_tokens: i64,
    /// Summed provider or derived total tokens.
    pub total_tokens: i64,
}

#[derive(Debug, Serialize)]
/// Reduced summary response used by token-usage-only consumers.
pub struct TokenUsageSummaryResponse {
    /// Inclusive lower bound echoed from the request.
    pub from: Option<Timestamp>,
    /// Exclusive upper bound echoed from the request.
    pub to: Option<Timestamp>,
    /// Normalized grouping dimensions actually applied.
    pub group_by: Vec<String>,
    /// Token-only aggregate rows.
    pub rows: Vec<TokenUsageSummaryRow>,
    /// Reserved cursor field; summary queries are currently single-page.
    pub next_page_token: Option<String>,
}

impl TokenUsageSummaryResponse {
    /// Projects a full summary into its stable token-only representation.
    pub fn from_summary(summary: SummaryResponse) -> Self {
        Self {
            from: summary.from,
            to: summary.to,
            group_by: summary.group_by,
            rows: summary
                .rows
                .into_iter()
                .map(TokenUsageSummaryRow::from)
                .collect(),
            next_page_token: summary.next_page_token,
        }
    }
}

#[derive(Debug, Serialize)]
/// Minimal token counters for one summary bucket.
pub struct TokenUsageSummaryRow {
    /// UTC calendar day when day grouping was requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub day: Option<String>,
    /// Summed input tokens that were neither read from nor written to a cache.
    pub input_tokens: i64,
    /// Summed output tokens, including reasoning.
    pub output_tokens: i64,
    /// Summed input tokens read from a provider cache.
    pub cache_read_tokens: i64,
    /// Summed input tokens written into a provider cache.
    pub cache_write_tokens: i64,
    /// Summed total of the four disjoint counters.
    pub total_tokens: i64,
}

impl From<SummaryRow> for TokenUsageSummaryRow {
    fn from(row: SummaryRow) -> Self {
        Self {
            day: row.day,
            input_tokens: row.input_tokens,
            output_tokens: row.output_tokens,
            cache_read_tokens: row.cache_read_tokens,
            cache_write_tokens: row.cache_write_tokens,
            total_tokens: row.total_tokens,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
/// Filters and offset pagination for the raw-event endpoint.
pub struct RawEventsQuery {
    /// Inclusive lower observation-time bound.
    pub from: Option<Timestamp>,
    /// Exclusive upper observation-time bound.
    pub to: Option<Timestamp>,
    /// Agent-name filter; repeat the key to match any of several Agents.
    #[serde(default)]
    pub agent_name: Vec<String>,
    /// Reported operating system; repeat the key to match any selected platform.
    #[serde(default)]
    pub platform: Vec<String>,
    /// Agent-native session identifier filter; repeat the key to match any of several.
    #[serde(default)]
    pub session_id: Vec<String>,
    /// Backend session primary-key filter.
    pub session_pk: Option<Uuid>,
    /// LLM provider filter; repeat the key to match any of several providers.
    #[serde(default)]
    pub llm_provider: Vec<String>,
    /// LLM model filter; repeat the key to match any of several models.
    #[serde(default)]
    pub llm_model: Vec<String>,
    /// Request or response filter.
    pub event_type: Option<String>,
    /// Requested page size.
    pub limit: Option<i64>,
    /// Number of newest matching events to skip.
    pub offset: Option<i64>,
    /// Selects complete events or the content-free list projection.
    pub fields: Option<RawEventFields>,
    /// Includes each event's current segment and exchange when requested.
    #[serde(default)]
    pub locate: bool,
}

impl RawEventsQuery {
    /// Whether events carry their conversation, metadata, and attachments.
    pub fn includes_content(&self) -> bool {
        self.fields.unwrap_or_default() == RawEventFields::Full
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
/// Response projection requested from the raw-event endpoint.
pub enum RawEventFields {
    /// Return every event field, including conversation, metadata, and attachments.
    #[default]
    Full,
    /// Return what an event list shows. Conversations hold whole request
    /// bodies, so storage reads neither them nor metadata, and attachments are
    /// not loaded.
    List,
}

#[derive(Debug, Serialize)]
/// One page of raw usage events.
pub struct RawEventsResponse {
    /// Events ordered from newest to oldest observation time.
    pub events: Vec<UsageEventResponse>,
    /// Decimal offset for the next page, or `None` at the end.
    pub next_page_token: Option<String>,
}

#[derive(Debug, Serialize)]
/// One page of usage events without their content, for event lists.
pub struct RawEventListResponse {
    /// Events ordered from newest to oldest observation time.
    pub events: Vec<UsageEventListItem>,
    /// Decimal offset for the next page, or `None` at the end.
    pub next_page_token: Option<String>,
}

impl RawEventListResponse {
    /// Drops the content fields from a page loaded without them.
    pub fn from_events(response: RawEventsResponse) -> Self {
        Self {
            events: response
                .events
                .into_iter()
                .map(UsageEventListItem::from)
                .collect(),
            next_page_token: response.next_page_token,
        }
    }
}

/// Returns the JSON object used when optional metadata is absent.
pub fn empty_metadata() -> Value {
    json!({})
}

#[cfg(test)]
mod tests {
    use super::{
        IngestEventsRequest, RawEventFields, RawEventsQuery, SummaryFields, SummaryQuery,
        SummaryResponse, SummaryRow, TokenUsageSummaryResponse, UsageEventType,
    };
    use serde_json::json;

    #[test]
    fn ingest_event_accepts_device_context_without_client_user_id() {
        let request = serde_json::from_value::<IngestEventsRequest>(json!({
            "events": [
                {
                    "event_id": "evt-usage-001",
                    "observed_at": "2026-05-20T01:02:03Z",
                    "device": {
                        "host_name": "alice-mbp",
                        "platform": "macos",
                        "os_version": "15.5"
                    },
                    "agent": {
                        "name": "Codex",
                        "version": "1.2.3"
                    },
                    "session_id": "session-001",
                    "llm": {
                        "provider": "OpenAI",
                        "model": "gpt-5.5"
                    },
                    "event_type": "request",
                    "token_usage": {"input_tokens": 10_i64, "output_tokens": 0_i64, "cache_read_tokens": 2_i64, "cache_write_tokens": 0_i64, "reasoning_tokens": 0_i64, "total_tokens": 12_i64},
                    "conversation": {
                        "entries": [{"role": "user", "text": "hello"}],
                        "completeness": "complete"
                    },
                    "metadata": {
                        "source": "unit-test"
                    }
                }
            ]
        }))
        .expect("ingest payload should deserialize");

        let event = request
            .events
            .first()
            .expect("ingest request should contain one event");
        assert_eq!(
            event.device.host_name.as_str(),
            "alice-mbp",
            "device context should capture the host name without an external device id"
        );
        assert_eq!(
            event.event_type,
            UsageEventType::Request,
            "lowercase request event_type should deserialize"
        );
        assert_eq!(
            event.token_usage.input_tokens,
            Some(10_i64),
            "input token usage should be preserved"
        );
        assert_eq!(
            event.metadata,
            json!({ "source": "unit-test" }),
            "metadata should preserve arbitrary JSON object content"
        );
        assert_eq!(
            event.conversation,
            Some(json!({
                "entries": [{"role": "user", "text": "hello"}],
                "completeness": "complete"
            })),
            "the conversation should be kept as received"
        );
    }

    #[test]
    fn ingest_event_defaults_optional_token_usage_and_metadata() {
        let request = serde_json::from_value::<IngestEventsRequest>(json!({
            "events": [
                {
                    "event_id": "evt-usage-002",
                    "observed_at": "2026-05-20T01:03:03Z",
                    "device": {
                        "host_name": "alice-mbp",
                        "platform": "macos"
                    },
                    "agent": {
                        "name": "claude-code"
                    },
                    "session_id": "session-002",
                    "llm": {
                        "provider": "Anthropic",
                        "model": "claude-4"
                    },
                    "event_type": "response"
                }
            ]
        }))
        .expect("minimal ingest payload should deserialize");

        let event = request
            .events
            .first()
            .expect("ingest request should contain one event");
        assert_eq!(
            event.event_type,
            UsageEventType::Response,
            "lowercase response event_type should deserialize"
        );
        assert_eq!(
            event.token_usage.total_tokens, None,
            "omitted token_usage should leave every counter absent"
        );
        assert_eq!(
            event.metadata,
            json!({}),
            "omitted metadata should default to an empty object"
        );
        assert_eq!(
            event.conversation, None,
            "omitted conversation stays absent"
        );
    }

    #[test]
    fn only_full_two_sided_summaries_opt_into_runtime() {
        for (query, enabled) in [
            (json!({}), false),
            (json!({"include_runtime": true}), true),
            (
                json!({"include_runtime": true, "fields": "token_usage"}),
                false,
            ),
            (
                json!({"include_runtime": true, "event_type": "request"}),
                false,
            ),
        ] {
            let parsed = serde_json::from_value::<SummaryQuery>(query).expect("summary query");
            assert_eq!(parsed.estimates_runtime(), enabled);
        }
    }

    #[test]
    fn summary_query_accepts_token_usage_fields_mode() {
        let query = serde_json::from_value::<SummaryQuery>(json!({
            "fields": "token_usage"
        }))
        .expect("summary query should deserialize token usage field mode");

        assert_eq!(query.fields, Some(SummaryFields::TokenUsage));
    }

    #[test]
    fn raw_events_query_selects_the_list_projection() {
        let list = serde_json::from_value::<RawEventsQuery>(json!({"fields": "list"}))
            .expect("list query should deserialize");
        let full = serde_json::from_value::<RawEventsQuery>(json!({}))
            .expect("default query should deserialize");

        assert_eq!(list.fields, Some(RawEventFields::List));
        assert!(!list.includes_content());
        assert!(full.includes_content());
    }

    #[test]
    fn token_usage_summary_response_omits_non_token_fields() {
        let response = TokenUsageSummaryResponse::from_summary(SummaryResponse {
            from: None,
            to: None,
            group_by: vec!["day".to_owned()],
            estimated_runtime_ms: Some(1200),
            rows: vec![SummaryRow {
                estimated_runtime_ms: Some(1200),
                day: Some("2026-07-01".to_owned()),
                user_id: None,
                user_name: Some("Alice".to_owned()),
                user_email: Some("alice@example.invalid".to_owned()),
                host_name: Some("alice-mbp".to_owned()),
                platform: Some("macos".to_owned()),
                os_version: Some("15.5".to_owned()),
                agent_name: Some("codex".to_owned()),
                llm_provider: Some("openai".to_owned()),
                llm_model: Some("gpt-5".to_owned()),
                event_type: Some("request".to_owned()),
                sessions: 9_usize,
                requests: 7_i64,
                responses: 6_i64,
                input_tokens: 123_i64,
                output_tokens: 456_i64,
                cache_read_tokens: 11_i64,
                cache_write_tokens: 12_i64,
                reasoning_tokens: 13_i64,
                total_tokens: 615_i64,
            }],
            next_page_token: None,
        });

        let value = serde_json::to_value(response).expect("response should serialize");

        assert_eq!(
            value,
            json!({
                "from": null,
                "to": null,
                "group_by": ["day"],
                "rows": [
                    {
                        "day": "2026-07-01",
                        "input_tokens": 123_i64,
                        "output_tokens": 456_i64,
                        "cache_read_tokens": 11_i64,
                        "cache_write_tokens": 12_i64,
                        "total_tokens": 615_i64
                    }
                ],
                "next_page_token": null
            }),
            "token usage summary should only expose chart token fields"
        );
    }
}
