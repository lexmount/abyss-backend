-- Event count and token sums of one session's events, one row per distinct
-- provider, model, and agent version. Ingestion adds each stored event in the
-- same transaction, so the session header reads no event row. agent_version
-- is empty for events that reported none.
CREATE TABLE session_usage (
    session_pk uuid NOT NULL REFERENCES agent_sessions(id) ON DELETE CASCADE,
    llm_provider text NOT NULL,
    llm_model text NOT NULL,
    agent_version text NOT NULL,
    event_count bigint NOT NULL,
    input_tokens bigint NOT NULL,
    output_tokens bigint NOT NULL,
    cache_read_tokens bigint NOT NULL,
    cache_write_tokens bigint NOT NULL,
    reasoning_tokens bigint NOT NULL,
    total_tokens bigint NOT NULL,
    PRIMARY KEY (session_pk, llm_provider, llm_model, agent_version)
);

INSERT INTO session_usage (
    session_pk, llm_provider, llm_model, agent_version, event_count,
    input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
    reasoning_tokens, total_tokens
)
SELECT
    session_pk, llm_provider, llm_model, COALESCE(agent_version, ''), COUNT(*),
    SUM(input_tokens), SUM(output_tokens), SUM(cache_read_tokens),
    SUM(cache_write_tokens), SUM(reasoning_tokens), SUM(total_tokens)
FROM llm_usage_events
GROUP BY session_pk, llm_provider, llm_model, COALESCE(agent_version, '');
