-- Event count and token sums of one session's events, one row per distinct
-- provider, model, and agent version. Ingestion adds each stored event in the
-- same transaction, so the session header reads no event row. agent_version
-- is empty for events that reported none.
CREATE TABLE session_usage (
    session_pk TEXT NOT NULL REFERENCES agent_sessions(id) ON DELETE CASCADE,
    llm_provider TEXT NOT NULL,
    llm_model TEXT NOT NULL,
    agent_version TEXT NOT NULL,
    event_count INTEGER NOT NULL,
    input_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    cache_read_tokens INTEGER NOT NULL,
    cache_write_tokens INTEGER NOT NULL,
    reasoning_tokens INTEGER NOT NULL,
    total_tokens INTEGER NOT NULL,
    PRIMARY KEY (session_pk, llm_provider, llm_model, agent_version)
) STRICT;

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
