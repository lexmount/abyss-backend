//! Durable review assignment and atomic first-choice recording in the owner's event store.

#[cfg(feature = "postgres-es")]
use super::postgres::repository::{session_structure, usage_event as event};
#[cfg(feature = "sqlite-fts")]
use super::sqlite::repository::{session_structure, usage_event as event};
use crate::{
    error::AppError,
    usage::blind_reviews::{BlindReview, Candidate, Choice, Decision, Source},
};
use diesel::{Connection, RunQueryDsl, sql_query, sql_types::Text};
#[cfg(feature = "postgres-es")]
use diesel::{PgConnection as Db, sql_types::Uuid as Id};
#[cfg(feature = "sqlite-fts")]
use diesel::{SqliteConnection as Db, sql_types::Text as Id};
use uuid::Uuid;

#[cfg(feature = "postgres-es")]
const fn key(id: Uuid) -> Uuid {
    id
}
#[cfg(feature = "sqlite-fts")]
fn key(id: Uuid) -> String {
    id.to_string()
}

fn load(connection: &mut Db, owner: Uuid, response: Uuid) -> Result<Candidate, AppError> {
    let output = event(connection, owner, response)?;
    let structure = session_structure(connection, owner, output.session_pk)?;
    for request_pk in structure.requests_for_response(response) {
        let input = event(connection, owner, request_pk)?;
        if let Some(question) = Candidate::question(input.conversation.as_ref())? {
            return Candidate::read(
                question,
                output.conversation.as_ref(),
                output.llm.model,
                output.llm.provider,
            );
        }
    }
    Err(AppError::validation(
        "Select a response with a recorded user question.".into(),
    ))
}

pub fn start(
    connection: &mut Db,
    owner: Uuid,
    mut sides: [Uuid; 2],
) -> Result<BlindReview, AppError> {
    if sides[0] == sides[1] {
        return Err(AppError::validation(
            "Select two different response events.".into(),
        ));
    }
    if rand::random() {
        sides.swap(0, 1);
    }
    connection.transaction(|conn| {
        let [a, b] = sides;
        let review = BlindReview::create([load(conn, owner, a)?, load(conn, owner, b)?])?;
        sql_query("INSERT INTO blind_output_reviews (id, owner_id, a, b) VALUES ($1,$2,$3,$4)")
            .bind::<Id, _>(key(review.id))
            .bind::<Id, _>(key(owner))
            .bind::<Id, _>(key(a))
            .bind::<Id, _>(key(b))
            .execute(conn)?;
        Ok(review)
    })
}

pub fn vote(
    connection: &mut Db,
    owner: Uuid,
    review: Uuid,
    choice: Choice,
) -> Result<Decision, AppError> {
    connection.transaction(|conn| {
        // The conditional update serializes competing decisions and permits a lost reply to be retried.
        let updated = sql_query(
            "UPDATE blind_output_reviews SET choice=$1
             WHERE id=$2 AND owner_id=$3 AND (choice IS NULL OR choice=$1)",
        )
        .bind::<Text, _>(choice.as_str())
        .bind::<Id, _>(key(review))
        .bind::<Id, _>(key(owner))
        .execute(conn)?;
        if updated == 0 {
            return Err(AppError::not_found(
                "Review unavailable for this choice.".into(),
            ));
        }
        let sources = sql_query(
            "SELECT CAST(e.id AS TEXT) AS event_pk, CAST(e.session_pk AS TEXT) AS session_pk,
                    e.llm_provider AS provider, e.llm_model AS model
             FROM blind_output_reviews r
             JOIN llm_usage_events e ON e.user_id=r.owner_id AND e.id IN (r.a,r.b)
             WHERE r.id=$1 AND r.owner_id=$2 ORDER BY CASE WHEN e.id=r.a THEN 0 ELSE 1 END",
        )
        .bind::<Id, _>(key(review))
        .bind::<Id, _>(key(owner))
        .load::<Source>(conn)?
        .try_into()
        .map_err(|_| AppError::internal("Missing review source.".into()))?;
        Ok(Decision { choice, sources })
    })
}
