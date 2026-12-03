CREATE INDEX llm_usage_events_file_page_idx
    ON llm_usage_events (user_id, event_type, observed_at DESC, id DESC)
    WHERE conversation IS NOT NULL;
