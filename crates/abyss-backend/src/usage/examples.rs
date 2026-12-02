//! Public contract for confirmed examples. Source content never enters the write payload.

use crate::error::AppError;
use diesel::{
    QueryableByName,
    sql_types::{BigInt, Bool, Text},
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
    #[diesel(sql_type = Bool)]
    pub source_incomplete: bool,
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
