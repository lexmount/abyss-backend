# Standalone usage API — estimating Agent runtime

A session can stay open overnight. A user wants to know how long their Agents
worked in the selected range. The difference between the first and last event
can mostly be time spent waiting for the next prompt.

## What the number measures

The personal dashboard requests `include_runtime=true` on its full usage
summary. The optional top-level `estimated_runtime_ms` covers **all** matching
events before grouping or limiting rows. Both sides must pass the same owner,
time (inclusive start, exclusive end), session, Agent, operating system, provider and model
filters. A single-side filter cannot supply a pair.

Within one stored session, match one request and one later response by
nonblank `response_id`. Bridge gaps of at most five seconds between model
calls for dispatch. Longer gaps require separate evidence of tool use.

Match a response's `tool_call` to the first new `tool_result` in a subsequent
request by nonblank `call_id`, session, subagent and turn (including absent
IDs). Require complete conversations. Ignore ambiguous calls, replayed
history before the last model output, requests with new user text, missing
sides and reversed times. Rank results before filtering so hiding the first
result cannot make a replay count. Both endpoints must match the filters.

For Codex, use the leading `Wall time: N seconds` line when present (optionally
after a chunk ID). Count backwards from the result within the observed span.
Otherwise, use the call-to-result window only if it is at most ten minutes.
This heuristic can include dispatch or short approval waits. It skips longer
unmeasured waits entirely, even for genuine work. Tools without captured
results, ongoing calls and exchanges crossing the selected range can be missed.

Merge model and tool spans using the furthest end seen so far. Parallel tools
and nested model calls count once in a session. Independent sessions add even
when concurrent. Sum before rounding to milliseconds. For example, 8 s and
12 s of work an idle hour apart add 20 s. Without a measurable interval the
field is omitted. No new collector, payload or permission is required.

## Read path

Compute a scalar over the same filtered events in the same database statement
as the summary. This keeps timing and counts on one snapshot and sends no
event identities or conversation data to the browser. The extra grouping and
window sort run only on request. Ordinary and token-only summaries keep their
existing shape. Values remain bound parameters. Only fixed SQL fragments vary.
SQLite rebuilds the summary covering index
with the response ID so timing reads avoid event pages holding large bodies.
This costs index space and a one-time rebuild. The down migration restores
the original index. No event data changes.

The tool timing migration backfills a compact table from stored conversations
and stream facts. An insert trigger applies the same projection to new events
in their ingestion transaction. Only identifiers, timestamps, role and
reported duration are copied. The runtime query reads this session-indexed
table without parsing conversation bodies. Allow for a one-time scan of stored
events and additional storage per tool entry. Roll back the reader before
dropping the projection. Original events are unchanged.

## Runtime by Agent

On the personal `/comparison` page, one vertical bar per Agent shows the
cumulative duration in the selected range. The horizontal axis lists Agents
in descending order of runtime. Bar heights use the same linear scale from
zero. Labels show elapsed time, and the legend shows each share of measured
work. Omit missing and zero durations. Distinguish an empty result from
events without a timed pair.

Reuse the personal filters for time, Agent, OS, provider, model and session.
Apply and reset affect only this chart. A single-side event selector would
make every interval invalid, so omit it. The existing token chart, heatmap
and administrator view are independent.

Request the full time window once with `include_runtime=true&group_by=agent`.
A session belongs to one Agent. The summary groups merged session intervals
by Agent in microseconds before projecting an optional `estimated_runtime_ms`
on each matching row. Round the pre-limit total separately from the rows.
Other groupings omit row timing to avoid repeating time across dimensions.
Keeping the range intact preserves pairs spanning midnight. The chart uses
the summary limit of 100,000 Agents, well above the expected cardinality.
No new endpoint, shared UI package version or migration is needed for this
chart. Update the API first. An old API lacks the row projections.

## Operating system filter

The summary, recent events and session list accept a repeatable `platform`
parameter. It matches the stored device platform exactly, using the same
trim, de-duplication and empty-list rules as Agent names. Alternatives
within the filter are combined with OR. All other filters still apply.
Use the existing device relation before matching call pairs, aggregating
daily rows, counting sessions or paging. The summary also accepts
`group_by=platform` so the dashboard can discover available systems without
requesting host names or OS versions. Grouping by device keeps its full
meaning. No schema change or search reindexing is needed.

A session may move between systems. With a platform filter the session
list chooses the most recent device from that session's matching events,
including the time, model and provider constraints, before paging. This
keeps one row and full-session totals. Unfiltered requests retain the
session's current device without an event lookup. An optional repeated
`session_pk` restricts the same owner-scoped list to candidates such as
a page of full-text results.

## Delivery and evidence

Deploy each API before its dashboard. Exercise overlapping calls, the exact
gap boundary, long idle time, missing sides and filter isolation. Verify
the HTTP result and desktop and mobile rendering on both review stacks.
Compare two separately timed tasks in the same live Agent session with their
combined estimate. [Validation evidence](https://github.com/lexmount/abyss-backend/pull/39) includes the
real-session comparison. Both deployments estimated 8.068 s over two turns
timed at 9.409 s in total, excluding 102.005 s between tasks.

A second Codex session ran two commands timed independently at 6.880 s
and 6.891 s. The captured events carried matching tool IDs without elapsed
times. Adding the two observed windows (14.250 s) raised the estimate from
8.011 s to **22.261 s** against 23.309 s measured across both turns. Neither
deployment counted the 102.006 s idle between them. The review handoff
includes the local HTML report and screenshots.

- [Agent Data API design](https://github.com/lexmount/abyss-services/blob/task/estimate-agent-runtime/docs/estimate-agent-runtime.md) · [PR](https://github.com/lexmount/abyss-services/pull/59)
- [Standalone usage dashboard design](https://github.com/lexmount/abyss-dashboard/blob/task/estimate-agent-runtime/docs/estimate-agent-runtime.md) · [PR](https://github.com/lexmount/abyss-dashboard/pull/43)
- [Personal usage dashboard design](https://github.com/lexmount/abyss-frontend/blob/task/estimate-agent-runtime/docs/estimate-agent-runtime.md) · [PR](https://github.com/lexmount/abyss-frontend/pull/118)
