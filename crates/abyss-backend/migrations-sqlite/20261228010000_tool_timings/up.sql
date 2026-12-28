-- Project complete tool exchanges once. No prompts, arguments or results
-- are copied into the timing index. A replay can be recognized even when
-- the first result falls outside a dashboard filter.
CREATE TABLE llm_usage_tool_timings (
    event_pk TEXT NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    entry_index INTEGER NOT NULL,
    session_pk TEXT NOT NULL,
    observed_at INTEGER NOT NULL,
    turn_id TEXT,
    subagent_id TEXT,
    call_id TEXT NOT NULL,
    is_result INTEGER NOT NULL,
    duration_us INTEGER,
    PRIMARY KEY (event_pk, entry_index)
) STRICT, WITHOUT ROWID;

CREATE INDEX llm_usage_tool_session ON llm_usage_tool_timings (session_pk);

-- Apply the same projection during upgrade and on subsequent writes.
-- new_from is the first entry after the last model output. Earlier results
-- belong to replayed context. Skip mixed user prompts conservatively.
CREATE VIEW llm_usage_tool_source AS
WITH entries AS (
    SELECT f.event_pk, j.key AS entry_index, e.session_pk, e.observed_at,
           f.turn_id, f.subagent_id, e.event_type, e.agent_name,
           CASE WHEN j.type = 'object' THEN j.value ELSE '{}' END AS item
    FROM llm_usage_event_stream_facts f
    JOIN llm_usage_events e ON e.id = f.event_pk
    JOIN json_each(e.conversation, '$.entries') j
    WHERE json_extract(e.conversation, '$.completeness') = 'complete'
      AND json_type(e.conversation, '$.entries') = 'array'
      AND ((e.event_type = 'response' AND json_array_length(f.output_skeleton) > 0)
        OR (e.event_type = 'request' AND f.label_index IS NULL AND j.key >= f.new_from
            AND (f.new_from > 0 OR json_array_length(f.result_ids) > 0)))
), tools AS (
    SELECT *, json_extract(item, '$.call_id') AS call_id,
           CASE WHEN agent_name = 'codex' AND event_type = 'request'
                THEN substr(json_extract(item, '$.text'), 1, 160) END AS header
    FROM entries
    WHERE json_type(item, '$.call_id') = 'text'
      AND json_extract(item, '$.role') =
          CASE event_type WHEN 'response' THEN 'tool_call' ELSE 'tool_result' END
), headers AS (
    SELECT *, CASE WHEN header GLOB 'Chunk ID: *' AND instr(header, char(10)) > 0
                   THEN substr(header, instr(header, char(10)) + 1)
                   ELSE header END AS timing
    FROM tools
), seconds AS (
    SELECT *, substr(timing, 12, instr(timing, ' seconds') - 12) AS number
    FROM headers
    WHERE TRIM(call_id, char(
        9, 10, 11, 12, 13, 32, 133, 160, 5760,
        8192, 8193, 8194, 8195, 8196, 8197, 8198, 8199, 8200,
        8201, 8202, 8232, 8233, 8239, 8287, 12288
    )) <> ''
)
SELECT event_pk, entry_index, session_pk, observed_at, turn_id, subagent_id,
       call_id, event_type = 'request' AS is_result,
       -- Only the Codex wrapper's leading "Wall time: N seconds" line.
       -- Do not scan arbitrary command output for durations.
       CASE WHEN substr(timing, 1, instr(timing || char(10), char(10)) - 1)
                      = 'Wall time: ' || number || ' seconds'
                 AND length(number) BETWEEN 1 AND 16
                 AND number NOT GLOB '*[^0-9.]*' AND json_valid(number)
                 AND CAST(number AS REAL) BETWEEN 0 AND 86400
            THEN CAST(round(CAST(number AS REAL) * 1000000) AS INTEGER)
       END AS duration_us
FROM seconds;

CREATE TRIGGER llm_usage_record_tools
AFTER INSERT ON llm_usage_event_stream_facts
BEGIN
    INSERT INTO llm_usage_tool_timings
    SELECT * FROM llm_usage_tool_source WHERE event_pk = NEW.event_pk;
END;

INSERT INTO llm_usage_tool_timings SELECT * FROM llm_usage_tool_source;
