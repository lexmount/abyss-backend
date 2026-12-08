//! HTTP boundary for standalone Agent event ingestion and queries.
//!
//! The health endpoints are public, while every event, attachment, summary,
//! session, and search endpoint authenticates the deployment bearer token.
//! Storage implementation details remain behind the configured backend trait.

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, HeaderValue, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
// Filter keys repeat to select several values, e.g. `llm_model=a&llm_model=b`;
// axum's own Query cannot collect repeated keys.
use axum_extra::extract::Query;
use serde::Serialize;
use tower_http::trace::TraceLayer;
use uuid::Uuid;

use crate::{
    error::AppError,
    identity::IdentityAuthenticator,
    search::{
        InSessionSearchQuery, InSessionSearchResponse, SessionSearchQuery, SessionSearchResponse,
    },
    storage::StorageBackend,
    usage::{
        IngestEventsRequest, IngestEventsResponse, RawEventListResponse, RawEventsQuery,
        SummaryFields, SummaryQuery, TokenUsageSummaryResponse, UsageEventResponse,
        comparison::{ComparisonQuery, ComparisonResponse},
        preview::{ConversationPreview, PreviewQuery, Window},
        segments::{SegmentQuery, SegmentResponse},
        session_header::SessionHeaderResponse,
        session_list::{SessionListQuery, SessionListResponse},
        streams::{
            EventLocationResponse, SessionStreamsResponse, SessionStructureResponse,
            SessionTurnsResponse,
        },
    },
};

const MAX_INGEST_REQUEST_BODY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
/// Cloneable dependencies and request limits shared by all Axum handlers.
pub struct AppState {
    /// Deployment label exposed by the informational root endpoint.
    pub environment: String,
    /// Maximum events and diagnostic captures accepted per ingest request.
    pub max_ingest_batch_size: usize,
    /// Default upper bound for summary aggregation rows.
    pub summary_scan_limit: i64,
    /// Default raw-event page size.
    pub default_page_size: i64,
    /// Deployment-wide bearer-token validator.
    pub identity: IdentityAuthenticator,
    /// Compile-time-selected event storage and search implementation.
    pub storage: std::sync::Arc<dyn StorageBackend>,
}

/// Builds the complete HTTP router for one backend process.
///
/// The ingest body limit is intentionally route-local so future endpoints do
/// not inherit a large request allowance by accident.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/healthz", get(health))
        .route("/readyz", get(ready))
        .route(
            "/v1/agent-usage/events",
            post(ingest_events)
                .get(raw_events)
                .layer(DefaultBodyLimit::max(MAX_INGEST_REQUEST_BODY_BYTES)),
        )
        .route("/v1/agent-usage/events/{event_pk}", get(usage_event))
        .route(
            "/v1/agent-usage/events/{event_pk}/location",
            get(event_location),
        )
        .route(
            "/v1/agent-usage/attachments/{attachment_id}",
            get(image_attachment),
        )
        .route("/v1/agent-usage/summary", get(usage_summary))
        .route("/v1/agent-usage/comparison", post(usage_comparison))
        .route("/v1/agent-usage/search", get(session_search))
        .route("/v1/agent-usage/sessions", get(list_sessions))
        .route(
            "/v1/agent-usage/sessions/{session_pk}/structure",
            get(session_structure),
        )
        .route(
            "/v1/agent-usage/sessions/{session_pk}/header",
            get(session_header),
        )
        .route(
            "/v1/agent-usage/sessions/{session_pk}/streams",
            get(session_streams),
        )
        .route(
            "/v1/agent-usage/sessions/{session_pk}/turns",
            get(session_turns),
        )
        .route(
            "/v1/agent-usage/sessions/{session_pk}/segments/{head}",
            get(session_segment),
        )
        .route(
            "/v1/agent-usage/sessions/{session_pk}/search",
            get(search_in_session),
        )
        .route(
            "/v1/agent-usage/events/{event_pk}/conversation",
            get(event_conversation),
        )
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn root(State(state): State<AppState>) -> Json<RootResponse> {
    Json(RootResponse {
        service: "abyss-backend",
        environment: state.environment,
        status: "ok",
    })
}

async fn health() -> Json<ServiceStatus> {
    Json(ServiceStatus {
        service: "abyss-backend",
        status: "ok",
    })
}

async fn ready(State(state): State<AppState>) -> Result<Json<ServiceStatus>, AppError> {
    // Readiness checks the authoritative database. In the PostgreSQL profile,
    // a temporary failure of the optional search projection must not remove
    // ingestion capacity.
    state.storage.ready().await?;
    Ok(Json(ServiceStatus {
        service: "abyss-backend",
        status: "ok",
    }))
}

async fn ingest_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<IngestEventsRequest>,
) -> Result<Json<IngestEventsResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    let max_batch_size = state.max_ingest_batch_size;
    let response = state
        .storage
        .ingest_events(user_id, request, max_batch_size)
        .await?;
    Ok(Json(response))
}

async fn usage_comparison(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(query): Json<ComparisonQuery>,
) -> Result<Json<ComparisonResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(state.storage.usage_comparison(user_id, query).await?))
}

async fn usage_summary(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SummaryQuery>,
) -> Result<Response, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    let scan_limit = state.summary_scan_limit;
    let fields = query.fields.unwrap_or(SummaryFields::Full);
    let response = state
        .storage
        .usage_summary(user_id, query, scan_limit)
        .await?;
    if fields == SummaryFields::TokenUsage {
        return Ok(Json(TokenUsageSummaryResponse::from_summary(response)).into_response());
    }
    Ok(Json(response).into_response())
}

async fn session_search(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SessionSearchQuery>,
) -> Result<Json<SessionSearchResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(state.storage.session_search(user_id, query).await?))
}

async fn list_sessions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SessionListQuery>,
) -> Result<Json<SessionListResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    let query = query.validate()?;
    Ok(Json(state.storage.list_sessions(user_id, query).await?))
}

/// Header, segments, and turns of one session in a single read snapshot.
async fn session_structure(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_pk): Path<Uuid>,
) -> Result<Json<SessionStructureResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(
        state.storage.session_structure(user_id, session_pk).await?,
    ))
}

/// Segments of one session, without content.
async fn session_streams(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_pk): Path<Uuid>,
) -> Result<Json<SessionStreamsResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(
        state.storage.session_streams(user_id, session_pk).await?,
    ))
}

/// Turns of one session, each with its executors' segments, without content.
async fn session_turns(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_pk): Path<Uuid>,
) -> Result<Json<SessionTurnsResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(
        state.storage.session_turns(user_id, session_pk).await?,
    ))
}

/// Every hit of a query in one session, each with the head of the segment
/// holding its event.
async fn search_in_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_pk): Path<Uuid>,
    Query(query): Query<InSessionSearchQuery>,
) -> Result<Json<InSessionSearchResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(
        state
            .storage
            .search_in_session(user_id, session_pk, query)
            .await?,
    ))
}

/// Agents, time span, counts, and token totals of one session.
async fn session_header(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(session_pk): Path<Uuid>,
) -> Result<Json<SessionHeaderResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(
        state.storage.session_header(user_id, session_pk).await?,
    ))
}

/// A segment's exchanges from exchange `head` to the segment end, with a
/// preview of each request and response.
async fn session_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((session_pk, head)): Path<(Uuid, String)>,
    Query(query): Query<SegmentQuery>,
) -> Result<Json<SegmentResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    let query = query.validate()?;
    Ok(Json(
        state
            .storage
            .session_segment(user_id, session_pk, head, query)
            .await?,
    ))
}

/// The conversation of one event, all of it or the asked entries.
async fn event_conversation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(event_pk): Path<Uuid>,
    Query(query): Query<PreviewQuery>,
) -> Result<Json<ConversationPreview>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    let window = Window::parse(&query)?;
    Ok(Json(
        state
            .storage
            .event_conversation(user_id, event_pk, window)
            .await?,
    ))
}

/// Resolves an event anchor against the current session structure.
async fn event_location(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(event_pk): Path<Uuid>,
) -> Result<Json<EventLocationResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(state.storage.event_location(user_id, event_pk).await?))
}

async fn usage_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(event_pk): Path<Uuid>,
) -> Result<Json<UsageEventResponse>, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    Ok(Json(state.storage.usage_event(user_id, event_pk).await?))
}

async fn image_attachment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(attachment_id): Path<Uuid>,
) -> Result<Response, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    let attachment = state
        .storage
        .image_attachment(user_id, attachment_id)
        .await?;

    let mut response = Bytes::from(attachment.content).into_response();
    let response_headers = response.headers_mut();
    response_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(attachment.media_type.as_str()),
    );
    response_headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "inline; filename=\"abyss-image.{extension}\"",
            extension = attachment.media_type.file_extension()
        ))
        .map_err(|error| {
            AppError::internal(format!("build image content-disposition header: {error}"))
        })?,
    );
    response_headers.insert(
        header::ETAG,
        HeaderValue::from_str(&format!("\"{}\"", attachment.sha256))
            .map_err(|error| AppError::internal(format!("build image etag header: {error}")))?,
    );
    response_headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    // Attachments may contain sensitive conversation context. Disallow MIME
    // sniffing, shared caching, and cross-origin embedding even for valid images.
    response_headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response_headers.insert(
        "cross-origin-resource-policy",
        HeaderValue::from_static("same-origin"),
    );
    Ok(response)
}

async fn raw_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<RawEventsQuery>,
) -> Result<Response, AppError> {
    let user_id = state.identity.authenticate(&headers)?;
    let default_page_size = state.default_page_size;
    let includes_content = query.includes_content();
    let response = state
        .storage
        .raw_events(user_id, query, default_page_size)
        .await?;
    if !includes_content {
        return Ok(Json(RawEventListResponse::from_events(response)).into_response());
    }
    Ok(Json(response).into_response())
}

#[derive(Serialize)]
struct RootResponse {
    service: &'static str,
    environment: String,
    status: &'static str,
}

#[derive(Serialize)]
struct ServiceStatus {
    service: &'static str,
    status: &'static str,
}

#[cfg(all(test, feature = "sqlite-fts"))]
mod tests {
    use std::convert::Infallible;

    use axum::{
        ServiceExt,
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use sha2::{Digest as _, Sha256};

    use super::*;
    use crate::{
        config::Config,
        identity::{IdentityConfig, OWNER_ID},
        storage,
    };

    const TOKEN: &str = "session-structure-test";

    #[tokio::test]
    async fn session_structure_matches_the_separate_projections() {
        let config = Config {
            addr: "127.0.0.1:0".parse().unwrap(),
            environment: "test".to_owned(),
            blackbox_allow_non_loopback: false,
            log_level: "info".to_owned(),
            database_url: ":memory:".to_owned(),
            database_pool_size: 1,
            run_migrations: true,
            max_ingest_batch_size: 1,
            summary_scan_limit: 1,
            default_page_size: 1,
            identity: IdentityConfig::parse(&hex::encode(Sha256::digest(TOKEN))).unwrap(),
        };
        let storage = storage::build(&config).unwrap();
        let batch = serde_json::from_value(json!({
            "events": [{
                "event_id": "request",
                "observed_at": "2026-08-24T08:00:00Z",
                "device": {"host_name": "test", "platform": "test"},
                "agent": {"name": "codex"},
                "session_id": "structure-test",
                "event_type": "request",
                "llm": {"provider": "openai", "model": "test"},
                "conversation": {
                    "entries": [{"role": "user", "text": "A session title"}],
                    "completeness": "complete"
                }
            }]
        }))
        .unwrap();
        storage.ingest_events(OWNER_ID, batch, 1).await.unwrap();
        let mut router = router(AppState {
            environment: config.environment,
            max_ingest_batch_size: config.max_ingest_batch_size,
            summary_scan_limit: config.summary_scan_limit,
            default_page_size: config.default_page_size,
            identity: IdentityAuthenticator::new(config.identity),
            storage,
        });
        let events =
            read_json(get(&mut router, "/v1/agent-usage/events?fields=list", true).await).await;
        let session_pk = events["events"][0]["session_pk"].as_str().unwrap();
        let base = format!("/v1/agent-usage/sessions/{session_pk}");
        let structure_path = format!("{base}/structure");
        let structure = read_json(get(&mut router, &structure_path, true).await).await;
        let header = read_json(get(&mut router, &format!("{base}/header"), true).await).await;
        let streams = read_json(get(&mut router, &format!("{base}/streams"), true).await).await;
        let turns = read_json(get(&mut router, &format!("{base}/turns"), true).await).await;
        assert_eq!(
            structure,
            json!({"session_pk": session_pk, "header": header, "segments": streams["segments"], "turns": turns["turns"]}),
            "the bundle must return all three existing projections",
        );
        assert_eq!(
            get(&mut router, &structure_path, false).await.status(),
            StatusCode::UNAUTHORIZED,
            "session data requires a bearer token",
        );
        let missing_path = format!("/v1/agent-usage/sessions/{}/structure", Uuid::nil());
        assert_eq!(
            get(&mut router, &missing_path, true).await.status(),
            StatusCode::NOT_FOUND,
            "an unknown session has no structure",
        );
    }

    async fn get<S>(service: &mut S, path: &str, authenticated: bool) -> Response
    where
        S: ServiceExt<Request<Body>, Error = Infallible, Response = Response>,
    {
        let mut request = Request::builder().uri(path);
        if authenticated {
            request = request.header(header::AUTHORIZATION, format!("Bearer {TOKEN}"));
        }
        std::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        service
            .call(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    async fn read_json(response: Response) -> Value {
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "the request should succeed"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }
}
