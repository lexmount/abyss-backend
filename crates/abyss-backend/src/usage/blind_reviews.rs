//! Owner-scoped blind review contracts and the text projection visible before a vote.

use super::conversation::Conversation;
use crate::error::AppError;
use aho_corasick::{AhoCorasickBuilder, MatchKind};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Deserialize)]
pub struct StartReview {
    pub responses: [Uuid; 2],
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Choice {
    A,
    B,
    Tie,
}

impl Choice {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::A => "a",
            Self::B => "b",
            Self::Tie => "tie",
        }
    }
}

#[derive(Deserialize)]
pub struct Vote {
    pub choice: Choice,
}

#[derive(Serialize)]
pub struct BlindReview {
    pub id: Uuid,
    question: String,
    answers: [String; 2],
}

#[derive(Serialize, diesel::QueryableByName)]
pub struct Source {
    #[diesel(sql_type=diesel::sql_types::Text)]
    event_pk: String,
    #[diesel(sql_type=diesel::sql_types::Text)]
    session_pk: String,
    #[diesel(sql_type=diesel::sql_types::Text)]
    provider: String,
    #[diesel(sql_type=diesel::sql_types::Text)]
    model: String,
}

#[derive(Serialize)]
pub struct Decision {
    pub choice: Choice,
    pub sources: [Source; 2],
}

pub struct Candidate {
    question: Box<[String]>,
    answer: String,
    model: String,
    provider: String,
}

impl Candidate {
    pub(crate) fn read(
        request: Option<&Value>,
        response: Option<&Value>,
        model: String,
        provider: String,
    ) -> Result<Self, AppError> {
        let invalid = || {
            AppError::validation(
                "Both responses need a recorded user question and assistant text.".into(),
            )
        };
        let input = Conversation::read(request).ok_or_else(invalid)?;
        // Protocols may split one message into several adjacent user blocks.
        let first = input
            .entries
            .iter()
            .rposition(|entry| entry.role != "user")
            .map_or(0, |i| i.saturating_add(1));
        let question: Box<[_]> = input
            .entries
            .into_iter()
            .skip(first)
            .map(|entry| entry.text)
            .collect();
        let answer = Conversation::read(response)
            .ok_or_else(invalid)?
            .entries
            .into_iter()
            .filter(|entry| entry.role == "assistant")
            .map(|entry| entry.text)
            .collect::<Vec<_>>()
            .join("\n\n");
        if question.iter().all(|part| part.trim().is_empty()) || answer.trim().is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            question,
            answer,
            model,
            provider,
        })
    }
}

impl BlindReview {
    pub(crate) fn create([a, b]: [Candidate; 2]) -> Result<Self, AppError> {
        if a.question != b.question {
            return Err(AppError::validation(
                "The two responses must answer the same user question.".into(),
            ));
        }
        // Mask literal source labels even when an answer introduces its model by name.
        let names: Vec<_> = [&a.provider, &a.model, &b.provider, &b.model]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect();
        let mask = AhoCorasickBuilder::new()
            .ascii_case_insensitive(true)
            .match_kind(MatchKind::LeftmostLongest)
            .build(&names)
            .map_err(|e| AppError::internal(format!("build source label matcher: {e}")))?;
        let replacements = vec!["[…]"; names.len()];
        let hide = |text: &str| mask.replace_all(text, &replacements);
        Ok(Self {
            id: Uuid::now_v7(),
            question: hide(&a.question.join("\n")),
            answers: [hide(&a.answer), hide(&b.answer)],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample(question: &str) -> Candidate {
        let req = json!({"completeness":"complete","entries":[{"role":"user","text":question}]});
        let res = json!({"completeness":"complete","entries":[{"role":"reasoning","text":"secret"},{"role":"assistant","text":"Hi from MODEL-ONE"}]});
        Candidate::read(
            Some(&req),
            Some(&res),
            "model-one".into(),
            "provider-one".into(),
        )
        .expect("valid pair")
    }

    #[test]
    fn blind_projection_masks_identifiers_and_omits_private_fields() {
        let review = BlindReview::create([sample("ask"), sample("ask")]).expect("equal questions");
        assert_eq!(
            review.answers,
            ["Hi from […]", "Hi from […]"],
            "only visible assistant text is included"
        );
        assert_eq!(
            serde_json::to_value(review)
                .expect("JSON")
                .as_object()
                .expect("object")
                .len(),
            3,
            "only id, question and answers are public"
        );
    }

    #[test]
    fn mismatch_is_rejected() {
        assert!(
            BlindReview::create([sample("one"), sample("two")]).is_err(),
            "different questions cannot be compared"
        );
    }
}
