CREATE TABLE event_external_scores (
    event_pk uuid NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    name TEXT NOT NULL,
    value_json TEXT NOT NULL,
    PRIMARY KEY (event_pk, source, external_id)
);
