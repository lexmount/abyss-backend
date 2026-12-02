//! External evaluation results attached to a single owner-visible event.

use crate::error::AppError;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Serialize, Deserialize)]
pub struct ExternalScore {
    pub name: String,
    pub source: String,
    pub external_id: String,
    pub value: Value,
}

impl ExternalScore {
    /// Bound the user-supplied labels and accept a scalar evaluation result.
    pub fn validate(&self) -> Result<(), AppError> {
        for label in [&self.source, &self.external_id, &self.name] {
            if label.trim().is_empty() || label.len() > 256 || label.contains('\0') {
                return Err(AppError::validation(
                    "score labels must be nonblank, NUL-free and at most 256 bytes".to_owned(),
                ));
            }
        }
        match &self.value {
            Value::Bool(_) | Value::Number(_) => Ok(()),
            Value::String(text) if text.len() <= 4096 => Ok(()),
            _ => Err(AppError::validation(
                "score value must be a boolean, number or string of at most 4096 bytes".to_owned(),
            )),
        }
    }
}

/// Enrich only the owner detail response, keeping other event projections unchanged.
#[derive(Serialize)]
pub struct ScoredEvent {
    #[serde(flatten)]
    pub event: super::UsageEventResponse,
    pub external_scores: Box<[ExternalScore]>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accepts_scalar_results_and_rejects_invalid_labels_or_values() {
        let mut score = ExternalScore {
            source: "ci".into(),
            external_id: "42".into(),
            name: "match".into(),
            value: Value::Null,
        };
        for value in [json!(false), json!(0_i32), json!("failed")] {
            score.value = value;
            assert!(score.validate().is_ok(), "valid scalar: {:?}", score.value);
        }
        for value in [Value::Null, json!([]), json!({}), json!("x".repeat(4097))] {
            score.value = value;
            assert!(
                score.validate().is_err(),
                "invalid value: {:?}",
                score.value
            );
        }
        score.value = json!(true);
        for id in [" ".into(), "x".repeat(257), "a\0b".into()] {
            score.external_id = id;
            assert!(score.validate().is_err(), "invalid result identifier");
        }
    }
}
