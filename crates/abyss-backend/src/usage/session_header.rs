//! The header of a session page: who took part, when, and how much.

use std::collections::BTreeSet;

use diesel::Queryable;
use jiff::Timestamp;
use serde::Serialize;
use uuid::Uuid;

use super::{
    segments::TokenCounts,
    streams::{EntryLabel, StreamSummary},
};

/// The session's own columns the header reads.
pub struct HeaderSession {
    pub session_id: String,
    pub agent_name: String,
    /// Earliest event time.
    pub start: Timestamp,
    /// Latest event time.
    pub end: Timestamp,
}

/// The events of one session that share an agent version, provider, and model.
#[derive(Debug, Queryable)]
pub struct SessionUsage {
    /// Empty when the events reported none.
    pub agent_version: String,
    pub provider: String,
    pub model: String,
    pub event_count: i64,
    pub tokens: TokenCounts,
}

#[derive(Debug, Serialize)]
/// One session's agents, time span, counts, token totals, and models.
pub struct SessionHeaderResponse {
    /// Session primary key.
    pub session_pk: Uuid,
    /// Session id the agent declared.
    pub session_id: String,
    /// The earliest request's new-part label, shared with every session view.
    pub title: Option<EntryLabel>,
    /// Agents that reported events, by name and version.
    pub agents: Vec<HeaderAgent>,
    /// Earliest event time.
    pub start: Timestamp,
    /// Latest event time.
    pub end: Timestamp,
    pub event_count: usize,
    pub exchange_count: usize,
    /// Requests that open a turn.
    pub turn_count: usize,
    pub segment_count: usize,
    /// Token counts summed over every event.
    pub tokens: TokenCounts,
    pub providers: Vec<String>,
    pub models: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct HeaderAgent {
    pub name: String,
    pub version: Option<String>,
}

/// The header of a session with at least one event.
pub fn session_header(
    session_pk: Uuid,
    session: HeaderSession,
    usage: Vec<SessionUsage>,
    summary: &StreamSummary,
    title: Option<EntryLabel>,
) -> SessionHeaderResponse {
    let mut event_count = 0_i64;
    let mut versions = BTreeSet::new();
    let mut providers = BTreeSet::new();
    let mut models = BTreeSet::new();
    let mut tokens = TokenCounts::default();
    for row in usage {
        event_count = event_count.saturating_add(row.event_count);
        tokens.add(&row.tokens);
        versions.insert(Some(row.agent_version).filter(|version| !version.is_empty()));
        providers.insert(row.provider);
        models.insert(row.model);
    }
    SessionHeaderResponse {
        session_pk,
        session_id: session.session_id,
        title,
        agents: versions
            .into_iter()
            .map(|version| HeaderAgent {
                name: session.agent_name.clone(),
                version,
            })
            .collect(),
        start: session.start,
        end: session.end,
        event_count: usize::try_from(event_count).unwrap_or_default(),
        exchange_count: summary.exchanges,
        turn_count: summary.turns,
        segment_count: summary.segments,
        tokens,
        providers: providers.into_iter().collect(),
        models: models.into_iter().collect(),
    }
}
