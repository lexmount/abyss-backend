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

Within one stored session, one request and one later response with the same
nonblank `response_id` give one observed interval. Ignore missing, ambiguous
and nonpositive pairs. Merge overlaps in start order using the furthest end
seen so far, including nested calls. Bridge gaps of at most five seconds to
allow for short tool calls and dispatch. A longer gap contributes **nothing**.
For example, 8 s and 12 s of work one hour apart add 20 s. Independent
sessions add even when concurrent. Sum before rounding to milliseconds.

This estimates observed work. Local-only tools, long waits between calls,
ongoing calls and exchanges crossing a range boundary can be missed. Short
human pauses may count. No usable pair means the estimate is unavailable.
There is no new collector, payload or permission requirement.

## Read path

Compute a scalar over the same filtered events in the same database statement
as the summary. This keeps timing and counts on one snapshot and sends no
event identities or conversation data to the browser. The extra grouping and
window sort run only on request. Ordinary and token-only summaries keep their
existing shape. Values remain bound parameters. Only fixed SQL fragments vary.
PostgreSQL needs no migration. SQLite rebuilds the summary covering index
with the response ID so timing reads avoid event pages holding large bodies.
This costs index space and a one-time rebuild. The down migration restores
the original index. No event data changes.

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
timed at 9.409 s in total, excluding 102.005 s between tasks. The review
handoff includes the local HTML report and screenshots.

- [Agent Data API design](https://github.com/lexmount/abyss-services/blob/task/estimate-agent-runtime/docs/estimate-agent-runtime.md) · [PR](https://github.com/lexmount/abyss-services/pull/59)
- [Standalone usage dashboard design](https://github.com/lexmount/abyss-dashboard/blob/task/estimate-agent-runtime/docs/estimate-agent-runtime.md) · [PR](https://github.com/lexmount/abyss-dashboard/pull/43)
- [Personal usage dashboard design](https://github.com/lexmount/abyss-frontend/blob/task/estimate-agent-runtime/docs/estimate-agent-runtime.md) · [PR](https://github.com/lexmount/abyss-frontend/pull/118)
