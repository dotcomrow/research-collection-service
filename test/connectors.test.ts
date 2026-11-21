import assert from "node:assert/strict";
import test from "node:test";

process.env.DB_HOST = "localhost";
process.env.DB_USER = "test";
process.env.DB_PASSWORD = "test";
process.env.KAFKA_BROKERS = "localhost:9092";

const { assertPublicUrl, discoverLinks, parseAppleSearchPayload, parseAppleReviewPayload, parseHackerNewsPayload, pinnedLookup } = await import("../src/connectors.js");

test("HTTP connector rejects loopback and URL credentials", async () => {
  await assert.rejects(() => assertPublicUrl("http://127.0.0.1/private"), /private, loopback/);
  await assert.rejects(() => assertPublicUrl("https://user:password@example.com/"), /credentials/);
});

test("pinned DNS lookup supports Node's all-address callback mode", async () => {
  const lookup = pinnedLookup("203.0.113.10", 4);
  await new Promise<void>((resolve, reject) => lookup("example.com", { all: true }, (error, addresses) => {
    if (error) return reject(error);
    assert.deepEqual(addresses, [{ address: "203.0.113.10", family: 4 }]);
    resolve();
  }));
});

test("Apple catalog results retain pricing, ratings, and product identity", () => {
  const [item] = parseAppleSearchPayload({ results: [{
    trackId: 42, trackName: "Focus List", artistName: "Example Labs", price: 4.99,
    formattedPrice: "$4.99", currency: "USD", averageUserRating: 3.7, userRatingCount: 1200,
    version: "2.1", genres: ["Productivity"], description: "A focused task list.",
    trackViewUrl: "https://apps.apple.com/us/app/focus-list/id42",
  }] }, "task manager");
  assert.equal(item?.externalId, "apple-app:42:listing");
  assert.match(item?.bodyText ?? "", /Price: \$4\.99/);
  assert.equal(item?.sourceMetadata.rating_count, 1200);
});

test("Apple reviews and Hacker News hits become independent evidence records", () => {
  const reviews = parseAppleReviewPayload({ feed: { entry: [{
    id: { label: "review-1" }, title: { label: "Missing export" },
    content: { label: "I wish it had CSV export." }, "im:rating": { label: "2" },
    author: { name: { label: "customer" } }, updated: { label: "2026-11-14T00:00:00Z" },
  }] } }, "42", "Focus List", "task manager");
  assert.equal(reviews.length, 1);
  assert.match(reviews[0]?.bodyText ?? "", /wish it had CSV export/);

  const discussions = parseHackerNewsPayload({ hits: [{
    objectID: "99", title: "Task managers are too complex", story_text: "I want a simpler workflow.",
    author: "analyst", points: 17, num_comments: 8, created_at: "2026-11-14T00:00:00Z",
  }] }, "task manager");
  assert.equal(discussions[0]?.externalId, "hacker-news:99");
  assert.equal(discussions[0]?.sourceMetadata.points, 17);
});

test("link discovery resolves relative URLs and removes tracking parameters", () => {
  const links = discoverLinks(
    '<a href="/reviews?utm_source=test&id=4#comments">Reviews</a><a href="https://other.example/apps">Apps</a>',
    "https://example.com/products/current",
    10,
  );
  assert.deepEqual(links, ["https://example.com/reviews?id=4", "https://other.example/apps"]);
});
