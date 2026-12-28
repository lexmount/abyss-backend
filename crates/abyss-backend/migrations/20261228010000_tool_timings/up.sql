-- Project complete tool exchanges once. No prompts, arguments or results
-- are copied into the timing index. A replay can be recognized even when
-- the first result falls outside a dashboard filter.
CREATE TABLE llm_usage_tool_timings (
    event_pk uuid NOT NULL REFERENCES llm_usage_events(id) ON DELETE CASCADE,
    entry_index INTEGER NOT NULL,
    session_pk uuid NOT NULL,
    observed_at timestamptz NOT NULL,
    turn_id TEXT,
    subagent_id TEXT,
    call_id TEXT NOT NULL,
    is_result boolean NOT NULL,
    duration_us bigint,
    PRIMARY KEY (event_pk, entry_index)
);

CREATE INDEX llm_usage_tool_session ON llm_usage_tool_timings (session_pk);

-- Apply the same projection during upgrade and on subsequent writes.
-- new_from is the first entry after the last model output. Earlier results
-- belong to replayed context. Skip mixed user prompts conservatively.
CREATE VIEW llm_usage_tool_source AS
WITH tools AS (
    SELECT f.event_pk, (j.ordinality - 1)::integer AS entry_index, e.session_pk,
           e.observed_at, f.turn_id, f.subagent_id, j.item->>'call_id' AS call_id,
           e.event_type = 'request' AS is_result,
           -- Only the Codex wrapper's leading "Wall time: N seconds" line.
           -- Do not scan arbitrary command output for durations.
           CASE WHEN e.agent_name = 'codex' AND e.event_type = 'request'
                THEN substring(left(j.item->>'text', 160)
                    FROM '^(?:Chunk ID: [^\n]*\n)?Wall time: ([0-9.]{1,16}) seconds(?:\n|$)')
           END AS number
    FROM llm_usage_event_stream_facts f
    JOIN llm_usage_events e ON e.id = f.event_pk
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(e.conversation->'entries') = 'array'
             THEN e.conversation->'entries' ELSE '[]'::jsonb END
    ) WITH ORDINALITY j(item, ordinality)
    WHERE e.conversation->>'completeness' = 'complete'
      AND jsonb_typeof(j.item->'call_id') = 'string'
      AND ((e.event_type = 'response' AND f.output_skeleton <> '[]'::jsonb
            AND j.item->>'role' = 'tool_call')
        OR (e.event_type = 'request' AND f.label_index IS NULL AND j.ordinality > f.new_from
            AND (f.new_from > 0 OR f.result_ids <> '[]'::jsonb)
            AND j.item->>'role' = 'tool_result'))
)
SELECT event_pk, entry_index, session_pk, observed_at, turn_id, subagent_id,
       call_id, is_result,
       CASE WHEN number ~ '^(0|[1-9][0-9]*)(\.[0-9]+)?$' THEN
           CASE WHEN number::numeric <= 86400 THEN round(number::numeric * 1000000)::bigint END
       END AS duration_us
FROM tools
WHERE BTRIM(call_id,
        U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680' ||
        U&'\2000\2001\2002\2003\2004\2005\2006\2007\2008' ||
        U&'\2009\200A\2028\2029\202F\205F\3000'
    ) <> '';

CREATE FUNCTION llm_usage_record_tools() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO llm_usage_tool_timings
    SELECT * FROM llm_usage_tool_source WHERE event_pk = NEW.event_pk;
    RETURN NEW;
END;
$$;

CREATE TRIGGER llm_usage_record_tools
AFTER INSERT ON llm_usage_event_stream_facts
FOR EACH ROW EXECUTE FUNCTION llm_usage_record_tools();

INSERT INTO llm_usage_tool_timings SELECT * FROM llm_usage_tool_source;
