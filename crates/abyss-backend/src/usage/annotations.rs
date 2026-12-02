//! Owner review notes anchored to UTF-16 ranges in retained assistant responses.

use diesel::{
    QueryableByName,
    sql_types::{Integer, Text},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::AppError;

/// An exclusive-end range in one recorded entry, and its owner-authored note.
#[derive(Debug, Deserialize, Serialize, QueryableByName)]
pub struct ResponseAnnotation {
    #[diesel(sql_type = Integer)]
    pub entry_index: i32,
    #[diesel(sql_type = Integer)]
    pub start_offset: i32,
    #[diesel(sql_type = Integer)]
    pub end_offset: i32,
    #[diesel(sql_type = Text)]
    pub note: String,
}

impl ResponseAnnotation {
    /// Check the selection against the immutable source rather than a client-supplied quote.
    pub fn validate(&self, event_type: &str, conversation: Option<&Value>) -> Result<(), AppError> {
        if self.note.trim().is_empty()
            || self.note.contains('\0')
            || self.note.encode_utf16().count() > 4096
        {
            return Err(AppError::validation(
                "Enter a note of at most 4096 UTF-16 code units.".to_owned(),
            ));
        }
        let entry = usize::try_from(self.entry_index)
            .ok()
            .and_then(|index| conversation?.get("entries")?.as_array()?.get(index));
        let text = entry
            .filter(|e| event_type == "response" && e["role"] == "assistant")
            .and_then(|e| e["text"].as_str())
            .ok_or_else(|| {
                AppError::validation("Select retained assistant response text.".to_owned())
            })?;
        let mut offsets = text.chars().scan(0_usize, |offset, c| {
            *offset = offset.saturating_add(c.len_utf16());
            Some(*offset)
        });
        let start = usize::try_from(self.start_offset).ok();
        let end = usize::try_from(self.end_offset).ok();
        if self.start_offset < self.end_offset
            && (start == Some(0) || offsets.any(|pos| Some(pos) == start))
            && offsets.any(|pos| Some(pos) == end)
        {
            return Ok(());
        }
        Err(AppError::validation(
            "Invalid response text range.".to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn note_limit_matches_browser_textarea_length() {
        let body = serde_json::json!({"entries": [{"role":"assistant","text":"x"}]});
        let mut note = ResponseAnnotation {
            entry_index: 0,
            start_offset: 0,
            end_offset: 1,
            note: "😀".repeat(2048),
        };
        assert!(
            note.validate("response", Some(&body)).is_ok(),
            "4096 UTF-16 units fit"
        );
        note.note.push('x');
        assert!(
            note.validate("response", Some(&body)).is_err(),
            "4097 UTF-16 units exceed the limit"
        );
    }

    #[test]
    fn only_character_boundaries_in_retained_response_entries_are_valid() {
        let body = serde_json::json!({"entries": [{"role":"assistant","text":"😀hi hi"}]});
        let valid = |event_type, start: i32, end: i32| {
            ResponseAnnotation {
                entry_index: 0,
                start_offset: start,
                end_offset: end,
                note: "review".into(),
            }
            .validate(event_type, Some(&body))
            .is_ok()
        };
        assert!(valid("response", 5_i32, 7_i32), "second occurrence");
        assert!(!valid("request", 5_i32, 7_i32), "request body");
        assert!(!valid("response", 1_i32, 2_i32), "split surrogate");
        assert!(!valid("response", 5_i32, 8_i32), "past end");
        assert!(!valid("response", 5_i32, 5_i32), "empty range");
    }
}
