//! Typed comparison aggregation and authorized filter options; no event content is loaded.

use super::repository::timestamp_to_micros;
use crate::{
    error::AppError,
    storage::sqlite::schema::{devices, llm_usage_events},
    usage::comparison::{
        ComparisonDimension, ComparisonOption, ComparisonQuery, ComparisonResponse, ComparisonRow,
    },
};
use diesel::sqlite::Sqlite;
use diesel::{
    IntoSql, SqliteConnection, define_sql_function,
    dsl::count,
    prelude::*,
    sql_types::{BigInt, Bool, Nullable, Text},
};
use std::collections::BTreeSet;
use uuid::Uuid;

// SQLite SUM over integer tokens returns an integer, unlike PostgreSQL numeric.
define_sql_function! {
    #[aggregate]
    #[sql_name = "sum"]
    fn sum_tokens(value: BigInt) -> Nullable<BigInt>;
}
define_sql_function!(fn coalesce(value: Nullable<BigInt>, fallback: BigInt) -> BigInt);

pub(super) fn compare(
    connection: &mut SqliteConnection,
    query: &ComparisonQuery,
    user_id: Uuid,
) -> Result<ComparisonResponse, AppError> {
    use llm_usage_events as e;

    query.validate()?;
    let user_id = user_id.to_string();
    let (first, last) = query
        .buckets
        .first()
        .zip(query.buckets.last())
        .ok_or_else(|| AppError::validation("missing time range".to_owned()))?;

    // One indexed range read per bucket. Joining a bucket list instead lets SQLite put
    // the events outside and test every event against every bucket.
    macro_rules! aggregate_by {
        ($dimension:expr) => {
            aggregate_by!($dimension, $dimension)
        };
        ($dimension:expr, $grouping:expr) => {{
            let mut rows = Vec::new();
            for bucket in &query.buckets {
                rows.extend(
                    e::table
                        .inner_join(devices::table)
                        .filter(e::observed_at.ge(timestamp_to_micros(bucket.start)))
                        .filter(e::observed_at.lt(timestamp_to_micros(bucket.end)))
                        .filter(comparison_filters(query, &user_id))
                        .group_by($grouping)
                        .select((
                            bucket.start_millis().into_sql::<BigInt>(),
                            $dimension,
                            coalesce(sum_tokens(e::total_tokens), 0_i64),
                            count(e::id).aggregate_filter(e::event_type.eq("request")),
                        ))
                        .order($grouping)
                        .load::<ComparisonRow>(connection)?,
                );
            }
            rows
        }};
    }
    let rows = match query.group_by {
        Some(ComparisonDimension::Agent) => aggregate_by!(e::agent_name),
        Some(ComparisonDimension::Model) => aggregate_by!(e::llm_model),
        Some(ComparisonDimension::Provider) => aggregate_by!(e::llm_provider),
        Some(ComparisonDimension::Platform) => aggregate_by!(devices::platform),
        // Grouping by the filtered user yields one total, and no row for an empty bucket.
        None => aggregate_by!("all".into_sql::<Text>(), e::user_id),
    };

    // Facets retain the authorized time window before optional chart filters.
    let source = e::table
        .inner_join(devices::table)
        .filter(e::user_id.eq(&user_id))
        .filter(e::observed_at.ge(timestamp_to_micros(first.start)))
        .filter(e::observed_at.lt(timestamp_to_micros(last.end)));
    let used = source
        .select((
            e::agent_name,
            e::llm_model,
            e::llm_provider,
            devices::platform,
        ))
        .distinct()
        .load::<(String, String, String, String)>(connection)?;
    let options = used
        .into_iter()
        .flat_map(|(agent, model, provider, platform)| {
            [
                ("agent", agent),
                ("model", model),
                ("provider", provider),
                ("platform", platform),
            ]
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|(dimension, value)| ComparisonOption {
            dimension: dimension.to_owned(),
            value,
        })
        .collect();
    Ok(ComparisonResponse { rows, options })
}

type ComparisonPredicate<'a> = Box<
    dyn BoxableExpression<
            diesel::dsl::InnerJoinQuerySource<llm_usage_events::table, devices::table>,
            Sqlite,
            SqlType = Bool,
        > + 'a,
>;

fn comparison_filters<'a>(query: &'a ComparisonQuery, user_id: &'a str) -> ComparisonPredicate<'a> {
    use llm_usage_events as e;
    let mut predicate: ComparisonPredicate<'a> = Box::new(e::user_id.eq(user_id));
    if !query.filters.agent.is_empty() {
        predicate = Box::new(predicate.and(e::agent_name.eq_any(&query.filters.agent)));
    }
    if !query.filters.model.is_empty() {
        predicate = Box::new(predicate.and(e::llm_model.eq_any(&query.filters.model)));
    }
    if !query.filters.provider.is_empty() {
        predicate = Box::new(predicate.and(e::llm_provider.eq_any(&query.filters.provider)));
    }
    if !query.filters.platform.is_empty() {
        predicate = Box::new(predicate.and(devices::platform.eq_any(&query.filters.platform)));
    }
    if !query.filters.session.is_empty() {
        predicate = Box::new(predicate.and(e::session_id.eq_any(&query.filters.session)));
    }
    predicate
}
