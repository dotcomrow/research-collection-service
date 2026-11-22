# Research collection service

Kafka-driven scheduler and connector runtime for the Suncoast research
platform. It turns collection specifications into immutable artifacts and
publishes artifact events for downstream processing.

Initial connector implementations support `manual-note`, `public-web`,
`public-api`, `rss-atom`, `apple-app-store`, and `hacker-news`. The Apple
connector emits independent product listings and recent review artifacts with
pricing, ratings, counts, versions, and product identity metadata. The Hacker
News connector emits independent stories and comments with engagement metadata.
HTTP connectors reject loopback, link-local, and
private-network targets before every request and redirect. Provider-specific
connectors can be added behind the same interface without changing the event or
artifact model.

The scheduler also executes continuous research programs. It leases due entries
from a durable discovery frontier, stores each successful fetch as an immutable
artifact, publishes it for processing, discovers bounded child links, schedules
revisits, and applies retry backoff after failures. Program pause, resume, and
stop controls are honored without discarding previously discovered URLs.

Frontier fetches can be tuned through the generic `research-policy` Drools
container. The returned action plan controls review blocking, link expansion,
priority, and revisit timing. Before each decision, the worker loads the active,
versioned rules for the project from `research.project_policy_rules` in Oracle
PostgreSQL and passes them to KIE as facts. The collection worker owns all
resulting side effects and records each decision in `research.decisions`; a
deterministic fallback applies the same project rules when KIE is disabled or
unavailable. The deployed configuration enables KIE now that `research-policy`
is published and STARTED.

Intervals accept seconds or values such as `15m`, `6h`, and `1d`. Cron
expressions use the collection specification's timezone.

```sh
cp .env.example .env
npm install
npm run dev
```

Validation:

```sh
npm run typecheck
npm test
npm run build
kubectl apply --dry-run=client -f manifests/
```
