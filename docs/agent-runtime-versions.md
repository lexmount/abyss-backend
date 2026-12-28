# Local deployment with Agent runtime metrics

Prepare backend v3.0.0 for local deployments using the SQLite+FTS release.
The previous public binary, v2.0.2, predates the runtime summary, platform
filters and session structure query. This line also removes the former
summary-level turn counts. Read the session structure for turn detail.

Keep the workspace metadata and its lock entry in sync. The version tag must
match the embedded Cargo version. The release workflow generates SHA256SUMS
alongside native macOS ARM64 and Linux x86_64 binaries. Container consumers
use the published image by digest. This bump adds no migrations beyond
those already on main.

Check both storage profiles, the native release contract and the HTTP black
boxes. Verify a new SQLite instance and an upgrade of an existing instance
with the dashboard. Publish the matching binary and checksums before
updating the CLI.

## Verification and integration

The [validation record](https://github.com/lexmount/abyss-backend/pull/40) covers the package checks and the
upgrade trial. The local report is in
`task-artifacts/agent-runtime-versions/report.html` in the review workspace.
Eight events recorded on v2.0.2 produced 20 seconds for Codex and 6 seconds
for Claude Code after upgrading a copy of the database. The Codex total
includes an eight-second tool call and excludes an idle hour. Upgrade the
backend before the dashboard to provide the session structure API.

- [abyss-dashboard design](https://github.com/lexmount/abyss-dashboard/blob/task/agent-runtime-versions/docs/agent-runtime-versions.md) · [PR #44](https://github.com/lexmount/abyss-dashboard/pull/44)
- [abyss-rs design](https://github.com/lexmount/abyss-rs/blob/task/agent-runtime-versions/docs/agent-runtime-versions.md) · [PR #172](https://github.com/lexmount/abyss-rs/pull/172)
