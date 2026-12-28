-- Both sides must survive the summary's scope and filters. An ambiguous
-- identity cannot establish a duration, even if its first and last times differ.
WITH pairs AS (
    SELECT session_pk, response_id, MIN(agent_name) AS agent,
           MIN(observed_at) FILTER (WHERE event_type = 'request') AS started,
           MAX(observed_at) FILTER (WHERE event_type = 'response') AS finished
    FROM matched
    -- SQL's default trim only strips spaces. Use Unicode White_Space to
    -- reject blank identifiers, preserving the original key for grouping.
    WHERE BTRIM(response_id,
        U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680' ||
        U&'\2000\2001\2002\2003\2004\2005\2006\2007\2008' ||
        U&'\2009\200A\2028\2029\202F\205F\3000'
    ) <> ''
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
           CASE WHEN started > previous_end AND started - previous_end <= INTERVAL '5 seconds'
                THEN previous_end ELSE started END AS started,
           finished
    FROM model_calls
    UNION
    -- Anchor a reported duration at the result, clipped to the observed
    -- window. An unmeasured long wait could be an approval or a paused job.
    SELECT agent, session_pk,
           CASE WHEN duration_us IS NULL THEN started
                ELSE GREATEST(started, finished - duration_us * INTERVAL '1 microsecond') END,
           finished
    FROM tools
    WHERE finished > started AND (duration_us IS NULL OR duration_us > 0)
      AND (duration_us IS NOT NULL OR finished - started <= INTERVAL '10 minutes')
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
SELECT agent, SUM(EXTRACT(EPOCH FROM CASE
    WHEN previous_end IS NULL OR started > previous_end THEN finished - started
    ELSE GREATEST(finished - previous_end, INTERVAL '0 seconds')
END) * 1000000) AS runtime_us
FROM intervals
GROUP BY agent
