CREATE TABLE response_annotations (
    event_pk UUID NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    entry_index INTEGER NOT NULL CHECK (entry_index >= 0),
    start_offset INTEGER NOT NULL CHECK (start_offset >= 0),
    end_offset INTEGER NOT NULL CHECK (end_offset > start_offset),
    note TEXT NOT NULL,
    PRIMARY KEY (event_pk, entry_index, start_offset, end_offset)
);
