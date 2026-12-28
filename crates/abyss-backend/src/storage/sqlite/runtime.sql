-- Both sides must survive the summary's scope and filters. An ambiguous
-- identity cannot establish a duration, even if its first and last times differ.
WITH pairs AS (
    SELECT session_pk, response_id, MIN(agent_name) AS agent,
           MIN(observed_at) FILTER (WHERE event_type = 'request') AS started,
           MAX(observed_at) FILTER (WHERE event_type = 'response') AS finished
    FROM matched
    -- SQL's default trim only strips spaces. Use Unicode White_Space to
    -- reject blank identifiers, preserving the original key for grouping.
    WHERE TRIM(response_id, char(
        9, 10, 11, 12, 13, 32, 133, 160, 5760,
        8192, 8193, 8194, 8195, 8196, 8197, 8198, 8199, 8200,
        8201, 8202, 8232, 8233, 8239, 8287, 12288
    )) <> ''
    GROUP BY session_pk, response_id
    HAVING COUNT(*) = 2
), model_calls AS (
    SELECT agent, session_pk, started, finished,
           MAX(finished) OVER (
               PARTITION BY session_pk ORDER BY started, finished, response_id
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ) AS previous_end
    FROM pairs
    WHERE finished > started
), ranked_tools AS (
    -- Rank before filtering endpoints. Neither a replay nor an ambiguous
    -- call can become eligible just because a filter hid the original.
    SELECT t.*,
           COUNT(*) OVER identity_scope AS occurrences,
           ROW_NUMBER() OVER (
               identity_scope ORDER BY observed_at, event_pk, entry_index
           ) AS position
    FROM llm_usage_tool_timings t
    WHERE session_pk IN (SELECT session_pk FROM matched)
    WINDOW identity_scope AS (
        PARTITION BY session_pk, subagent_id, turn_id, call_id, is_result
    )
), tools AS (
    SELECT t.session_pk, MIN(endpoint.agent_name) AS agent,
           MIN(t.observed_at) FILTER (WHERE NOT is_result) AS started,
           MIN(t.observed_at) FILTER (WHERE is_result) AS finished,
           MAX(t.duration_us) AS duration_us
    FROM ranked_tools t
    JOIN matched endpoint ON endpoint.event_pk = t.event_pk
    WHERE position = 1 AND (is_result OR occurrences = 1)
    GROUP BY t.session_pk, t.subagent_id, t.turn_id, t.call_id
), spans AS (
    -- Bridge short dispatch gaps between model calls only. UNION collapses
    -- identical spans so the final window order is unambiguous.
    SELECT agent, session_pk,
           CASE WHEN started > previous_end AND started - previous_end <= 5000000
                THEN previous_end ELSE started END AS started,
           finished
    FROM model_calls
    UNION
    -- Anchor a reported duration at the result, clipped to the observed
    -- window. An unmeasured long wait could be an approval or a paused job.
    SELECT agent, session_pk,
           CASE WHEN duration_us IS NULL THEN started
                ELSE MAX(started, finished - duration_us) END,
           finished
    FROM tools
    WHERE finished > started AND (duration_us IS NULL OR duration_us > 0)
      AND (duration_us IS NOT NULL OR finished - started <= 600000000)
), intervals AS (
    -- Nested model calls and parallel tools count once within a session.
    SELECT agent, started, finished,
           MAX(finished) OVER (
               PARTITION BY session_pk ORDER BY started, finished
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ) AS previous_end
    FROM spans
)
-- Keep microseconds until the final projection. A stored session belongs
-- to exactly one Agent, including when its provider or device changes.
SELECT agent, SUM(CASE
    WHEN previous_end IS NULL OR started > previous_end THEN finished - started
    ELSE MAX(finished - previous_end, 0)
END) AS runtime_us
FROM intervals
GROUP BY agent
