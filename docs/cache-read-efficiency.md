# Model cache-read efficiency

The comparison endpoint accepts an opt-in cache_read measure grouped by model. It reuses the authenticated bucket join, time bounds and filters. The database groups by provider, model and bucket and returns cache reads, comparable input and the number of events whose input coverage is unknown. Existing comparison queries keep their response shape. No migration is necessary.

Abyss records disjoint ordinary input, cache reads and cache writes. OpenAI-style counters are partitioned during capture. Native Anthropic Messages reports cache counters separately. The denominator sums all three input counters. Output and reasoning never contribute. Policy-omitted events and requests with no recorded input have unknown coverage. Claude Web can estimate usage from visible text without recording its origin, so web completion traffic without cache evidence is also excluded. Early delivery versions omitted the HTTP path. Pathless Claude Desktop / Anthropic input without cache evidence is likewise uncertain. An explicit Messages path still supports a measured miss. Unknown token volume cannot be reconstructed.

Before disjoint normalization, a pathless request with cache details used its raw input as its total. For that legacy shape, first-party OpenAI input already includes cache, whereas first-party Anthropic input excludes it. Custom gateways could report either convention. Ambiguous legacy gateway rows and inconsistent OpenAI cache details are counted as unknown.

The service and standalone backend deploy before their web clients. Tests vary output from 10 to 100 while holding ordinary input at 60 and cache reads at 40. Both windows must show 40/100. Verification also covers cache writes, missing input, known misses, and scope. See the task PR for the review environment and validation evidence.

## Companion designs

- [abyss-services](https://github.com/lexmount/abyss-services/blob/task/cache-read-efficiency/docs/cache-read-efficiency.md)
- [abyss-dashboard](https://github.com/lexmount/abyss-dashboard/blob/task/cache-read-efficiency/docs/cache-read-efficiency.md)
- [abyss-frontend](https://github.com/lexmount/abyss-frontend/blob/task/cache-read-efficiency/docs/cache-read-efficiency.md)
