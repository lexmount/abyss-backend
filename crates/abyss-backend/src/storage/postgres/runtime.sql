-- Both sides must survive the summary's scope and filters. An ambiguous
-- identity cannot establish a duration, even if its first and last times differ.
WITH pairs AS (
    SELECT session_pk, response_id,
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
SELECT ROUND(SUM(EXTRACT(EPOCH FROM CASE
    WHEN previous_end IS NULL OR started - previous_end > INTERVAL '5 seconds'
        THEN finished - started
    ELSE GREATEST(finished - previous_end, INTERVAL '0 seconds')
END)) * 1000)::bigint
FROM intervals
