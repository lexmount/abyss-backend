//! Validated, content-free comparison queries with explicit local-time bucket boundaries.

use crate::error::AppError;
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonDimension {
    Agent,
    Model,
    Provider,
    Platform,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ComparisonFilters {
    pub agent: Vec<String>,
    pub model: Vec<String>,
    pub provider: Vec<String>,
    pub platform: Vec<String>,
    pub session: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComparisonBucket {
    pub start: Timestamp,
    pub end: Timestamp,
}

impl ComparisonBucket {
    /// Bucket identifiers count whole milliseconds from the epoch, rounding down.
    pub(crate) fn start_millis(&self) -> i64 {
        i64::try_from(self.start.as_nanosecond().div_euclid(1_000_000))
            .expect("all Jiff timestamps fit in i64 milliseconds")
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonMeasure {
    CacheRead,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComparisonQuery {
    /// Optional projection for comparable input counters by provider and model.
    pub measure: Option<ComparisonMeasure>,
    pub group_by: Option<ComparisonDimension>,
    pub buckets: Vec<ComparisonBucket>,
    #[serde(default)]
    pub filters: ComparisonFilters,
}

impl ComparisonQuery {
    /// Bind the same millisecond labels and exact bounds in each storage time type.
    pub(crate) fn bound_buckets<T>(&self, convert: impl Fn(Timestamp) -> T) -> Vec<(i64, T, T)> {
        self.buckets
            .iter()
            .map(|bucket| {
                (
                    bucket.start_millis(),
                    convert(bucket.start),
                    convert(bucket.end),
                )
            })
            .collect()
    }

    pub fn validate(&self) -> Result<(), AppError> {
        let invalid = |message: &str| AppError::validation(message.to_owned());
        let (Some(first), Some(last)) = (self.buckets.first(), self.buckets.last()) else {
            return Err(invalid("at least one time bucket is required"));
        };
        if self.buckets.len() > 400
            || last.end.duration_since(first.start) > SignedDuration::from_hours(367 * 24)
        {
            return Err(invalid(
                "comparison range must not exceed 367 days or 400 buckets",
            ));
        }
        if self.buckets.iter().any(|bucket| bucket.start >= bucket.end)
            || self
                .buckets
                .windows(2)
                .any(|pair| pair[0].end != pair[1].start)
        {
            return Err(invalid(
                "time buckets must be ordered, contiguous and non-empty",
            ));
        }
        for values in [
            &self.filters.agent,
            &self.filters.model,
            &self.filters.provider,
            &self.filters.platform,
            &self.filters.session,
        ] {
            if values.len() > 100
                || values
                    .iter()
                    .any(|value| value.trim().is_empty() || value.len() > 4096)
            {
                return Err(invalid(
                    "filters must contain at most 100 non-empty values of at most 4096 bytes",
                ));
            }
        }
        // Cache rows always group by provider and model. A model filter narrows
        // that table to matching models, just as a provider filter does.
        if self.measure.is_some() {
            return if matches!(self.group_by, Some(ComparisonDimension::Model)) {
                Ok(())
            } else {
                Err(invalid("cache_read requires group_by model"))
            };
        }
        let compared_values = self.group_by.map(|dimension| match dimension {
            ComparisonDimension::Agent => &self.filters.agent,
            ComparisonDimension::Model => &self.filters.model,
            ComparisonDimension::Provider => &self.filters.provider,
            ComparisonDimension::Platform => &self.filters.platform,
        });
        if compared_values.is_some_and(|values| !values.is_empty()) {
            return Err(invalid("a comparison dimension cannot also be a filter"));
        }
        Ok(())
    }
}

#[derive(diesel::Queryable, Serialize)]
pub struct ComparisonRow {
    pub bucket: i64,
    pub value: String,
    pub total_tokens: i64,
    pub requests: i64,
}

#[derive(diesel::Queryable, Serialize)]
pub struct ComparisonOption {
    pub dimension: String,
    pub value: String,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum ComparisonResponse {
    Usage {
        rows: Vec<ComparisonRow>,
        options: Vec<ComparisonOption>,
    },
    CacheRead {
        cache_rows: Vec<CacheReadRow>,
    },
}

/// A sparse time bucket. A zero denominator means the rate is undefined.
#[derive(diesel::Queryable, Serialize)]
pub struct CacheReadRow {
    pub bucket: i64,
    pub provider: String,
    pub model: String,
    pub cache_read_tokens: i64,
    pub comparable_input_tokens: i64,
    pub unknown_events: i64,
}

#[cfg(test)]
mod tests {
    use super::ComparisonQuery;

    fn query(buckets: &serde_json::Value) -> ComparisonQuery {
        serde_json::from_value(serde_json::json!({"group_by":"agent","buckets":buckets}))
            .expect("valid wire query")
    }

    #[test]
    fn cache_read_requires_model_groups_and_accepts_model_filters() {
        let mut value = query(&serde_json::json!([{
            "start":"2026-12-01T00:00:00Z", "end":"2026-12-02T00:00:00Z"
        }]));
        value.measure = Some(super::ComparisonMeasure::CacheRead);
        assert!(
            value.validate().is_err(),
            "other groupings cannot label a model rate"
        );
        value.group_by = Some(super::ComparisonDimension::Model);
        value.filters.model.push("demo".to_owned());
        assert!(
            value.validate().is_ok(),
            "a model can be isolated for inspection"
        );
    }

    #[test]
    fn validates_dst_length_days_and_rejects_overlap_and_dimension_conflicts() {
        let mut value = query(&serde_json::json!([
            {"start":"2026-11-01T04:00:00Z","end":"2026-11-02T05:00:00Z"},
            {"start":"2026-11-02T05:00:00Z","end":"2026-11-03T05:00:00Z"}
        ]));
        assert!(value.validate().is_ok(), "a local day may be 25 hours");
        value.filters.agent.push("codex".to_owned());
        assert!(
            value.validate().is_err(),
            "comparison and filter are exclusive"
        );
        value.filters.agent.clear();
        value.buckets[1].start = value.buckets[0].start;
        assert!(
            value.validate().is_err(),
            "overlaps would double count events"
        );
        assert!(
            query(&serde_json::json!([])).validate().is_err(),
            "empty ranges are invalid"
        );
    }

    #[test]
    fn limits_bucket_count_and_total_duration_before_building_the_query() {
        use jiff::{SignedDuration, Timestamp};

        let start = "2026-01-01T00:00:00Z"
            .parse::<Timestamp>()
            .expect("valid timestamp");
        let buckets: Vec<_> = (0..400)
            .map(|index| {
                serde_json::json!({
                    "start": start + SignedDuration::from_mins(index),
                    "end": start + SignedDuration::from_mins(index + 1),
                })
            })
            .collect();
        let mut value = query(&serde_json::json!(buckets));
        assert!(value.validate().is_ok(), "400 bound buckets are supported");
        value.buckets.push(super::ComparisonBucket {
            start: start + SignedDuration::from_mins(400),
            end: start + SignedDuration::from_mins(401),
        });
        assert!(
            value.validate().is_err(),
            "reject oversized bucket sets before SQL generation"
        );

        let mut value = query(&serde_json::json!([{
            "start": start,
            "end": start + SignedDuration::from_hours(367 * 24),
        }]));
        assert!(
            value.validate().is_ok(),
            "the documented maximum span is inclusive"
        );
        value.buckets[0].end += SignedDuration::from_micros(1);
        assert!(
            value.validate().is_err(),
            "even a fractional excess is rejected"
        );
    }

    #[test]
    fn pre_epoch_bucket_keeps_its_millisecond_key() {
        let value = query(&serde_json::json!([{
            "start": "1969-12-31T15:59:59.999999999-08:00",
            "end": "1970-01-01T00:00:00Z"
        }]));
        assert_eq!(value.buckets[0].start_millis(), -1);
    }

    #[test]
    fn rejects_empty_reversed_and_gapped_buckets() {
        for buckets in [
            serde_json::json!([{ "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:00:00Z" }]),
            serde_json::json!([{ "start": "2026-01-02T00:00:00Z", "end": "2026-01-01T00:00:00Z" }]),
            serde_json::json!([
                { "start": "2026-01-01T00:00:00Z", "end": "2026-01-02T00:00:00Z" },
                { "start": "2026-01-03T00:00:00Z", "end": "2026-01-04T00:00:00Z" },
            ]),
        ] {
            assert!(
                query(&buckets).validate().is_err(),
                "buckets must partition the entire requested interval"
            );
        }
    }
}
