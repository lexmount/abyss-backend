-- Both sides must survive the summary's scope and filters. An ambiguous
-- identity cannot establish a duration, even if its first and last times differ.
WITH pairs AS (
    SELECT session_pk, response_id,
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
), intervals AS (
    -- A nested call can finish before an earlier one. LAG(finished) would
    -- charge some of the enclosing call twice. Break ties deterministically.
    SELECT started, finished,
           MAX(finished) OVER (
               PARTITION BY session_pk ORDER BY started, finished, response_id
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ) AS previous_end
    FROM pairs
    WHERE finished > started
)
-- Bridge at most five seconds of tool/dispatch time. A longer gap adds
-- nothing. Sum before rounding so short calls accumulate across sessions.
SELECT CAST(ROUND(SUM(CASE
    WHEN previous_end IS NULL OR started - previous_end > 5000000 THEN finished - started
    ELSE MAX(finished - previous_end, 0)
END) / 1000.0) AS INTEGER)
FROM intervals
