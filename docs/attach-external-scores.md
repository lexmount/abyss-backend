# External scores on event details

A test runner can attach a result to the stored primary key of one request or
response. The authenticated owner submits a JSON object to
`POST /v1/agent-usage/events/{event_pk}/scores`.

```json
{"name":"schema check","source":"integration-tests","external_id":"run-42","value":false}
```

The score value can be a number, boolean or string. Identifiers and names
must be nonblank and fit within 256 UTF-8 bytes. String values can contain
up to 4096 bytes. Within one event and source, an external ID identifies one
score. Resubmission updates that score's value and name. Distinct sources can
use the same external ID. Success returns HTTP 204. A missing or foreign
event returns HTTP 404.

The existing authenticated single-event GET includes an `external_scores`
array ordered by source and external ID. Raw event lists and shared snapshots
keep their existing projections.

A cascading foreign key ties the score to the immutable event. A single
insert-select filters by the authenticated owner before the database applies
the composite-key upsert. Event details load scores inside the existing read
snapshot after the event passes its ownership check.

Upgrade every standalone dashboard proxy before deploying the backend with score
imports, or roll out both components atomically. Older dashboard proxies attach
their bearer credential to score writes. The updated dashboard supports backends
that omit the score collection.

Verification covers scalar values,
repeated writes, distinct events, owner isolation and the rendered properties.

## Coordinated changes

- [abyss-services PR #46](https://github.com/lexmount/abyss-services/pull/46)
- [abyss-dashboard PR #32](https://github.com/lexmount/abyss-dashboard/pull/32)
- [abyss-frontend PR #106](https://github.com/lexmount/abyss-frontend/pull/106)

The pull request for this document links the test evidence and related pull requests.

Integrations submit scores directly to the authenticated backend. Dashboard
proxies reserve their deployment credential for dashboard operations.
