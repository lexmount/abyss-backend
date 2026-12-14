//! In-process HTTP route tests backed by SQLite.

use std::convert::Infallible;

use axum::{
    ServiceExt,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
    response::Response,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use uuid::Uuid;

use super::{AppState, router};
use crate::{
    config::Config,
    identity::{IdentityAuthenticator, IdentityConfig, OWNER_ID},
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
