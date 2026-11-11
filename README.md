# Research collection service

Kafka-driven scheduler and connector runtime for the Suncoast research
platform. It turns collection specifications into immutable artifacts and
publishes artifact events for downstream processing.

Initial connector implementations support `manual-note`, `public-web`,
`public-api`, and `rss-atom`. HTTP connectors reject loopback, link-local, and
private-network targets before every request and redirect. Provider-specific
connectors can be added behind the same interface without changing the event or
artifact model.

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
