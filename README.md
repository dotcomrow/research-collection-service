# Research collection service

Kafka-driven scheduler and connector runtime for the Suncoast research
platform. It turns collection specifications into immutable artifacts and
publishes artifact events for downstream processing.

Initial connector implementations support `manual-note`, `public-web`,
`public-api`, `public-video`, `rss-atom`, `apple-app-store`, `google-play`, and `hacker-news`. The Apple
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

## Public API tasks

The `public-api` connector supports REST and GraphQL, GET/POST/PUT/PATCH,
public headers and query parameters, JSON request bodies or GraphQL variables,
JSON, XML, or plain-text responses, dot-path response mapping for structured
responses, optional basic JSON Schema validation, and bounded
page, offset, or cursor pagination. Runs are limited to 20 pages of 500 records
per page, 10 MiB per HTTP response, 25 MiB of response data per run, and may
pause up to 10 seconds between pages.

Web tasks use the same Vault-backed bearer, API-key, basic, and OAuth client
credentials. Video tasks can preserve a supplied transcript, fetch a transcript
document, call a URL-capable transcription API, or defer a direct media file to
the user's OpenWebUI speech-to-text service.

Bearer tokens, API keys, and basic-auth passwords are read only at execution
time. A task stores a reference such as `secret/research-source-example-token`;
the referenced Vault secret must be flat and contain exactly one key named
`value`. Never put `Authorization`, cookies, API keys, or passwords in the
public-header configuration. The service account reads only matching
`secret/research-api-*` and `secret/research-source-*` values through Kubernetes authentication.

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

### Collect app reviews for opportunity research

Apple sources with `queryDefinition.ai_extraction` set to `{"enabled":true,"profile":"review-v1"}` collect review bodies only. Set `queryDefinition.track_id` to a string of 1–20 digits to check an exact app in the selected storefront. Otherwise the collector searches by name and samples across up to ten apps in round-robin order. The total `review_limit` defaults to 25 and is capped at 100. Only the latest feed page per app is sampled, so counts do not represent total demand. Product name, rating and author stay in metadata. The app page is used when the feed supplies no review link.

The API expands the profile for the processing worker. Existing tasks without the profile keep the listing and review behavior. Use a new task to analyze already-seen reviews because collection skips identical records on the same connection.


### Google Play public storefront

The credential-free `google-play` connector reads public category and app-detail
HTML. Supply a `queryDefinition.category` such as `BUSINESS` (discover bounded
visible app links) or a `queryDefinition.package_id` such as
`com.whentowork.webview` (one exact app). A plain query text containing a valid
category or package ID is also accepted. Example category task:

```json
{
  "category": "BUSINESS",
  "country": "us",
  "max_apps": 10,
  "min_downloads": 100000,
  "max_rating": 3.5,
  "min_rating_count": 500,
  "review_limit": 25,
  "ai_extraction": {"enabled": true, "profile": "review-v1"}
}
```

Only apps visible on the selected category page are candidates; this is not
an exhaustive store inventory. Downloads are the displayed **lower bound**
(e.g. 1M+), not exact install counts. Rating count and review count are
separate fields. Missing values are null and cannot satisfy numeric filters.
Reviews are the public detail-page sample, not a complete or necessarily
recent review feed. Both positive and negative reviews can be sampled.
`max_apps` is capped at 25 and `review_limit` at 100 across all apps; the
actual number of reviews can be much lower. Review-v1 collects only genuine
review bodies, with stable package/review IDs and app metadata.

The connector checks Google Play robots policy, uses bounded paced requests, and
rejects redirects. It does not request disallowed search or bulk review
endpoints, private RPCs, or credentials. If policy or page structure cannot
be interpreted, collection fails explicitly instead of inventing data.
Live HTML parsing should be smoke-tested before enabling scheduled collection.

## License

Original work in this repository is licensed under the
[GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).
Third-party materials and files with separate license notices retain their own terms.
