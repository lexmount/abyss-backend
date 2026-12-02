//! Public contract for confirmed examples. Source content never enters the write payload.

use crate::error::AppError;
use diesel::{
    QueryableByName,
    sql_types::{BigInt, Json, Nullable, Text},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveExample {
    pub source_event: Uuid,
    pub dataset: String,
    pub input: String,
    pub expected: String,
}

const MAX_TEXT_BYTES: usize = 64 * 1024;

impl SaveExample {
    /// Bound each stored field and retain meaningful whitespace in the example.
    pub fn validate(&self) -> Result<(), AppError> {
        for (name, value, limit) in [
            ("dataset", &self.dataset, 200),
            ("input", &self.input, MAX_TEXT_BYTES),
            ("expected", &self.expected, MAX_TEXT_BYTES),
        ] {
            if value.trim().is_empty() || value.len() > limit || value.contains('\0') {
                return Err(AppError::validation(format!(
                    "{name} must contain text and fit in {limit} bytes"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
pub struct ExampleQuery {
    pub before: Option<i64>,
    pub dataset: Option<String>,
}

/// Fields returned for each example. The source event belongs to the current owner.
#[derive(Serialize, QueryableByName)]
pub struct Example {
    #[diesel(sql_type = BigInt)]
    pub position: i64,
    #[diesel(sql_type = Text)]
    pub dataset: String,
    #[diesel(sql_type = Text)]
    pub input: String,
    #[diesel(sql_type = Text)]
    pub expected: String,
    #[diesel(sql_type = Text)]
    pub session_pk: String,
    #[diesel(sql_type = Text)]
    pub source_event: String,
    #[diesel(embed)]
    #[serde(flatten)]
    pub capture: SourceCapture,
}

/// Only the recorded completeness and category names accompany edited text.
#[derive(Serialize, QueryableByName)]
pub struct SourceCapture {
    #[diesel(sql_type = Nullable<Text>)]
    pub completeness: Option<String>,
    #[diesel(sql_type = Json, deserialize_as = serde_json::Value)]
    pub omitted: OmittedCategories,
}

#[derive(Serialize)]
#[serde(transparent)]
pub struct OmittedCategories(Box<[String]>);

impl From<serde_json::Value> for OmittedCategories {
    fn from(value: serde_json::Value) -> Self {
        // Legacy free-form metadata uses the same missing/malformed semantics as the event API.
        Self(Box::<[String]>::deserialize(value).unwrap_or_default())
    }
}

/// Initial input contains only the user text blocks from the initiating request's new part.
#[derive(Serialize, QueryableByName)]
pub struct ExampleDraft {
    #[diesel(sql_type = Text)]
    pub input: String,
    #[diesel(embed)]
    #[serde(flatten)]
    pub capture: SourceCapture,
}

pub const PAGE_SIZE: usize = 20;

#[derive(Serialize)]
pub struct ExamplePage {
    pub items: Box<[Example]>,
    pub next_before: Option<i64>,
}

impl ExamplePage {
    /// Storage fetches one extra row to prove another page exists.
    pub fn from_rows(mut rows: Vec<Example>) -> Self {
        let next_before = if rows.len() > PAGE_SIZE {
            rows.truncate(PAGE_SIZE);
            rows.last().map(|item| item.position)
        } else {
            None
        };
        Self {
            items: rows.into_boxed_slice(),
            next_before,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn confirmed_fields_are_nonempty_and_bounded_in_bytes() {
        let mut draft = SaveExample {
            source_event: Uuid::nil(),
            dataset: "arithmetic".into(),
            input: "2+2".into(),
            expected: "4".into(),
        };
        assert!(draft.validate().is_ok(), "valid example");
        draft.expected = " ".into();
        assert!(draft.validate().is_err(), "expected result required");
        draft.expected = "é".repeat(32 * 1024 + 1);
        assert!(draft.validate().is_err(), "byte limit applies to UTF-8");
    }
}
