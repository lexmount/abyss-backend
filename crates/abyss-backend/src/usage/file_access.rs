//! Owner-scoped file operation requests derived from observed response tool calls.

use std::collections::{HashMap, hash_map::Entry};

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{conversation::Conversation, streams::SessionStructure};
use crate::error::AppError;

mod tools;

/// The cursor addresses the last scanned event, even on a page with no matching calls.
#[derive(Deserialize, Serialize)]
pub struct Cursor {
    pub before: Timestamp,
    pub before_id: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileAccessQuery {
    before: Option<Timestamp>,
    before_id: Option<Uuid>,
}

impl FileAccessQuery {
    pub fn cursor(self) -> Result<Option<Cursor>, AppError> {
        match (self.before, self.before_id) {
            (None, None) => Ok(None),
            (Some(before), Some(before_id)) => Ok(Some(Cursor { before, before_id })),
            _ => Err(AppError::validation(
                "both cursor fields are required".to_owned(),
            )),
        }
    }
}

pub const PAGE_SIZE: u16 = 32;

/// Fields selected from an authorized response event and its device.
pub struct Observation {
    pub event_pk: Uuid,
    pub session_pk: Uuid,
    pub session_id: String,
    pub observed_at: Timestamp,
    pub agent: String,
    pub platform: String,
    pub conversation: Value,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Read,
    Write,
    Execute,
}

#[derive(Serialize)]
struct FileRequest {
    tool: String,
    operation: Operation,
    path: String,
}

#[derive(Serialize)]
struct EventRequests {
    event_pk: Uuid,
    session_pk: Uuid,
    session_id: String,
    turn: Option<i64>,
    observed_at: Timestamp,
    agent: String,
    platform: String,
    requests: Box<[FileRequest]>,
}

#[derive(Serialize)]
pub struct FileAccessPage {
    events: Vec<EventRequests>,
    next: Option<Cursor>,
}

impl FileAccessPage {
    /// Resolve the turn once per matched session inside the storage read snapshot.
    pub fn from_observations<F>(
        mut observations: Vec<Observation>,
        mut load: F,
    ) -> Result<Self, AppError>
    where
        F: FnMut(Uuid) -> Result<SessionStructure, AppError>,
    {
        let has_more = observations.len() > usize::from(PAGE_SIZE);
        observations.truncate(usize::from(PAGE_SIZE));
        let next = observations.last().filter(|_| has_more).map(|last| Cursor {
            before: last.observed_at,
            before_id: last.event_pk,
        });
        let mut sessions = HashMap::new();
        let mut events = Vec::new();
        for observation in observations {
            let Some(conversation) = Conversation::read(Some(&observation.conversation)) else {
                continue;
            };
            let requests: Box<[_]> = conversation
                .entries
                .into_iter()
                .filter(|entry| entry.role == "tool_call")
                .flat_map(|entry| {
                    tools::file_requests(&observation.agent, &observation.platform, entry)
                })
                .collect();
            if requests.is_empty() {
                continue;
            }
            let session = match sessions.entry(observation.session_pk) {
                Entry::Vacant(slot) => slot.insert(load(observation.session_pk)?),
                Entry::Occupied(slot) => slot.into_mut(),
            };
            let turn = session
                .event_position(observation.event_pk)
                .and_then(|position| position.turn);
            events.push(EventRequests {
                event_pk: observation.event_pk,
                session_pk: observation.session_pk,
                session_id: observation.session_id,
                turn,
                observed_at: observation.observed_at,
                agent: observation.agent,
                platform: observation.platform,
                requests,
            });
        }
        Ok(Self { events, next })
    }
}
