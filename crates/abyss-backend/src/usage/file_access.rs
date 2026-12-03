//! Owner-scoped file operation requests derived from observed response tool calls.

use std::collections::{HashMap, hash_map::Entry};

use caseless::default_case_fold_str;
use jiff::{RoundMode, Timestamp, TimestampRound, Unit};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{conversation::Conversation, streams::SessionStructure};
use crate::error::AppError;

mod codex_exec;
mod tools;

/// Without an offset the event has been consumed. With one, resume at that request.
#[derive(Serialize)]
struct Cursor {
    before: Timestamp,
    before_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    offset: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileAccessQuery {
    pub before: Option<Timestamp>,
    pub before_id: Option<Uuid>,
    pub offset: Option<usize>,
    pub from: Option<Timestamp>,
    pub to: Option<Timestamp>,
    pub agent: Option<String>,
    pub platform: Option<String>,
    operation: Option<Operation>,
    #[serde(default)]
    q: String,
    limit: Option<u16>,
}

impl FileAccessQuery {
    pub fn validate(mut self) -> Result<Self, AppError> {
        if !matches!(
            (self.before, self.before_id, self.offset),
            (Some(_), Some(_), _) | (None, None, None)
        ) {
            return Err(AppError::validation(
                "both cursor fields are required".to_owned(),
            ));
        }
        if self.from.zip(self.to).is_some_and(|(from, to)| from >= to) {
            return Err(AppError::validation("from must precede to".to_owned()));
        }
        if self.limit.is_some_and(|n| !(1..=100).contains(&n)) {
            return Err(AppError::validation(
                "limit must be between 1 and 100".to_owned(),
            ));
        }
        self.q = default_case_fold_str(self.q.trim());
        Ok(self)
    }
}

/// Stored event times have microsecond precision. Compare an unaligned lower bound
/// strictly above its floor and an unaligned upper bound inclusively at its floor.
pub fn floor_to_microsecond(bound: Timestamp) -> Timestamp {
    bound
        .round(
            TimestampRound::new()
                .smallest(Unit::Microsecond)
                .mode(RoundMode::Floor),
        )
        .expect("a microsecond floor stays within the timestamp range")
}

pub const SCAN_SIZE: u16 = 32;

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

#[derive(Deserialize, Serialize, PartialEq)]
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
        filters: &FileAccessQuery,
        mut load: F,
    ) -> Result<Self, AppError>
    where
        F: FnMut(Uuid) -> Result<SessionStructure, AppError>,
    {
        let has_more = observations.len() > usize::from(SCAN_SIZE);
        observations.truncate(usize::from(SCAN_SIZE));
        let mut next = observations.last().filter(|_| has_more).map(|last| Cursor {
            before: last.observed_at,
            before_id: last.event_pk,
            offset: None,
        });
        let mut sessions = HashMap::new();
        let mut events = Vec::new();
        let mut remaining = usize::from(filters.limit.unwrap_or(25));
        for observation in observations {
            let Some(conversation) = Conversation::read(Some(&observation.conversation)) else {
                continue;
            };
            let skip = filters
                .offset
                .filter(|_| filters.before_id == Some(observation.event_pk))
                .unwrap_or(0);
            let matches_session = filters.q.is_empty()
                || default_case_fold_str(&observation.session_id).contains(&filters.q);
            let mut requests = Vec::new();
            let mut full = false;
            for (index, request) in conversation
                .entries
                .into_iter()
                .filter(|entry| entry.role == "tool_call")
                .flat_map(|entry| {
                    tools::file_requests(&observation.agent, &observation.platform, entry)
                })
                .enumerate()
                .skip(skip)
            {
                if filters
                    .operation
                    .as_ref()
                    .is_some_and(|op| *op != request.operation)
                    || !(matches_session
                        || default_case_fold_str(&request.path).contains(&filters.q)
                        || default_case_fold_str(&request.tool).contains(&filters.q))
                {
                    continue;
                }
                if remaining == 0 {
                    next = Some(Cursor {
                        before: observation.observed_at,
                        before_id: observation.event_pk,
                        offset: Some(index),
                    });
                    full = true;
                    break;
                }
                remaining = remaining.saturating_sub(1);
                requests.push(request);
            }
            if requests.is_empty() && full {
                break;
            }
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
                requests: requests.into_boxed_slice(),
            });
            if full {
                break;
            }
        }
        Ok(Self { events, next })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn microsecond_floors_preserve_extreme_and_pre_epoch_bounds() {
        assert_eq!(floor_to_microsecond(Timestamp::MIN), Timestamp::MIN);
        let max = floor_to_microsecond(Timestamp::MAX);
        assert!(
            max <= Timestamp::MAX,
            "the maximum floor stays representable"
        );
        assert_eq!(max.as_nanosecond().rem_euclid(1_000), 0);
        let almost_epoch = Timestamp::from_nanosecond(-1).unwrap();
        assert_eq!(floor_to_microsecond(almost_epoch).as_nanosecond(), -1_000);
    }

    #[test]
    fn offset_counts_all_extracted_requests_even_when_siblings_do_not_match() {
        let id = Uuid::now_v7();
        let entries = ["out/a", "ignore", "out/b", "out/c"].map(|path| {
            json!({
                "role":"tool_call", "name":"write_file", "text":json!({"path":path}).to_string()
            })
        });
        let observation = || Observation {
            event_pk: id,
            session_pk: id,
            session_id: "sample".into(),
            observed_at: Timestamp::UNIX_EPOCH,
            agent: "hermes".into(),
            platform: "linux".into(),
            conversation: json!({"completeness":"complete", "entries": entries}),
        };
        let mut params = json!({"q":" OUT/ ", "limit":1_u16});
        for (expected, next_offset) in [("out/a", Some(2)), ("out/b", Some(3)), ("out/c", None)] {
            let filters: FileAccessQuery = serde_json::from_value(params.clone()).unwrap();
            let result = FileAccessPage::from_observations(
                vec![observation()],
                &filters.validate().unwrap(),
                |_| Ok(SessionStructure::derive(Vec::new())),
            )
            .unwrap();
            assert_eq!(result.events.len(), 1);
            assert_eq!(result.events[0].requests.len(), 1);
            assert_eq!(result.events[0].requests[0].path, expected);
            assert_eq!(
                result.next.as_ref().and_then(|cursor| cursor.offset),
                next_offset
            );
            if let Some(cursor) = result.next {
                params["before"] = json!(cursor.before);
                params["before_id"] = json!(cursor.before_id);
                params["offset"] = json!(cursor.offset);
            }
        }
    }
}
