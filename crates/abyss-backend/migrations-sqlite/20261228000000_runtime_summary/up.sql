-- Keep observation pairs in the summary index, off the conversation pages.
DROP INDEX llm_usage_events_summary_cover_idx;
CREATE INDEX llm_usage_events_summary_cover_idx
    ON llm_usage_events (
        user_id, observed_at, agent_name, llm_provider, llm_model, event_type,
        device_context_id, session_pk, session_id,
        input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
        reasoning_tokens, total_tokens, id, response_id
    );
