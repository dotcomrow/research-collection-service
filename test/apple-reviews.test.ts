import assert from "node:assert/strict";
import test from "node:test";
import type { CollectionContext } from "../src/connectors.js";

Object.assign(process.env, { DB_HOST: "localhost", DB_USER: "test", DB_PASSWORD: "test", KAFKA_BROKERS: "localhost:9092" });
const { collectAppleAppStore } = await import("../src/connectors.js");

function task(fields = {}): CollectionContext {
  return {
    sourceTypeKey: "apple-app-store", queryText: null, connectionConfiguration: {},
    queryDefinition: { ai_extraction: { enabled: true, profile: "review-v1" }, ...fields },
  };
}

const catalog = { results: [7, 42].map((trackId) => ({
  trackId, trackName: `App ${trackId}`, trackViewUrl: `https://apps.apple.com/us/app/id${trackId}`,
})) };
const feed = { feed: { entry: [1, 2, 3].map((id) => ({
  id: { label: String(id) }, content: { label: `Body ${id}` }, author: { name: { label: "Name" } },
})) } };
const request = async (url: string) => ({ text: JSON.stringify(url.includes("/rss/") ? feed : catalog) });

test("a pinned profile checks identity and keeps review text separate from metadata", async () => {
  const urls: string[] = [];
  const rows = await collectAppleAppStore(task({ track_id: "42", country: "GB", review_limit: 1 }), async (url) => {
    urls.push(url);
    return request(url);
  });
  assert.deepEqual(urls, ["https://itunes.apple.com/lookup?id=42&country=gb&entity=software",
    "https://itunes.apple.com/gb/rss/customerreviews/id=42/sortBy=mostRecent/json"]);
  assert.deepEqual(rows.map((row) => row.externalId), ["apple-app:42:review:1"]);
  assert.equal(rows[0]?.bodyText, "Body 1");
  assert.equal(rows[0]?.sourceMetadata.app_name, "App 42");
  assert.equal(rows[0]?.canonicalUrl, "https://apps.apple.com/us/app/id42");
});

test("review profile spreads a name search over apps and ordinary tasks retain listings", async () => {
  const query = { target_name: "Utility", review_limit: 3 };
  const reviews = await collectAppleAppStore(task(query), request);
  assert.deepEqual(reviews.map((row) => row.sourceMetadata.track_id), ["7", "42", "7"]);
  const original = await collectAppleAppStore(task({ ...query, ai_extraction: { enabled: false } }), request);
  assert.deepEqual(original.map((row) => row.sourceMetadata.record_kind), ["listing", "listing", "review", "review", "review"]);
  assert.match(original[2]?.bodyText ?? "", /Review of App 7/);
});

test("invalid pins, mismatched lookups and failed feeds cannot silently fall back to listings", async () => {
  await assert.rejects(collectAppleAppStore(task({ track_id: "7&country=xx" }), request), /track_id/);
  await assert.rejects(collectAppleAppStore(task({ track_id: "11" }), request), /unavailable/);
  await assert.rejects(collectAppleAppStore(task({ track_id: "7", review_limit: 0 }), request), /review_limit/);
  await assert.rejects(collectAppleAppStore(task({ track_id: "7" }), async (url) => {
    if (url.includes("/rss/")) throw new Error("offline");
    return request(url);
  }), /feeds unavailable/);
});
