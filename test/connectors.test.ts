import assert from "node:assert/strict";
import test from "node:test";

process.env.DB_HOST = "localhost";
process.env.DB_USER = "test";
process.env.DB_PASSWORD = "test";
process.env.KAFKA_BROKERS = "localhost:9092";

const { assertPublicUrl, discoverLinks, mapPublicApiRecords, parseAppleSearchPayload, parseAppleReviewPayload, parseHackerNewsPayload, parseSourceResponse, pinnedLookup, validateJsonSchema, valueAtPath } = await import("../src/connectors.js");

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

test("public API mapping supports nested arrays and stable artifact fields", () => {
  const payload = { data: { records: [{ uuid: "a-1", attributes: { title: "Account pain", body: "Export is missing." }, links: { web: "https://example.com/a-1" }, created: "2026-11-27T12:00:00Z" }] } };
  const items = mapPublicApiRecords(payload, {
    response: {
      records_path: "data.records", id_path: "uuid", title_path: "attributes.title",
      content_path: "attributes.body", url_path: "links.web", published_at_path: "created",
    },
    response_schema: { type: "object", required: ["data"] },
  }, "https://api.example.com/records");
  assert.equal(items.length, 1);
  assert.equal(items[0]?.externalId, "a-1");
  assert.equal(items[0]?.title, "Account pain");
  assert.equal(items[0]?.bodyText, "Export is missing.");
  assert.equal(items[0]?.canonicalUrl, "https://example.com/a-1");
});

test("public API schema validation reports missing required fields", () => {
  assert.throws(() => validateJsonSchema({ title: "Missing id" }, {
    type: "object", required: ["id"], properties: { id: { type: "string" } },
  }), /response\.id is required/);
  assert.equal(valueAtPath({ data: { items: [{ id: 4 }] } }, "data.items.0.id"), 4);
});

test("public API responses support XML mapping and plain text", () => {
  const xml = parseSourceResponse("<response><records><record><id>7</id><title>XML evidence</title><body>Requested export.</body></record></records></response>", "xml", "application/xml");
  assert.equal(xml.format, "xml");
  const items = mapPublicApiRecords(xml.value, {
    response: { records_path: "response.records.record", id_path: "id", title_path: "title", content_path: "body" },
  }, "https://api.example.com/xml");
  assert.equal(items[0]?.externalId, "7");
  assert.equal(items[0]?.bodyText, "Requested export.");

  const plain = parseSourceResponse("unstructured research response", "auto", "text/plain; charset=utf-8");
  assert.equal(plain.format, "text");
  assert.equal(plain.value, "unstructured research response");
});


test("Apple continuous reviews filter by rating-count proxy and retain listings and review metadata", async () => {
  const { collectAppleAppStore } = await import("../src/connectors.js");
  const calls: string[] = [];
  const items = await collectAppleAppStore({
    sourceTypeKey: "apple-app-store", queryText:"schedule", connectionConfiguration:{}, credentialValue:null,
    queryDefinition:{min_rating_count:1000,max_rating:3.5,max_apps:5,review_limit:2,include_listings:true,ai_extraction:{enabled:true,profile:"review-v1"}},
  }, async url => {
    calls.push(url);
    if (url.includes("/search?")) return {text:JSON.stringify({results:[
      {trackId:42,trackName:"Qualifying",averageUserRating:2.5,userRatingCount:1200,trackViewUrl:"https://apps.apple.com/us/app/id42"},
      {trackId:43,trackName:"Well liked",averageUserRating:4.7,userRatingCount:6000},
      {trackId:44,trackName:"Unknown",averageUserRating:2.5},
    ]})};
    return {text:JSON.stringify({feed:{entry:[{id:{label:"r1"},content:{label:"Sync fails"}, "im:rating":{label:"1"}}]}})};
  });
  assert.equal(calls.length,2);
  assert.match(calls[1]!, /id=42/);
  assert.equal(items.length,2);
  assert.equal(items[0]?.sourceMetadata.record_kind,"listing");
  assert.equal(items[1]?.sourceMetadata.app_rating_count,1200);
  assert.equal(items[1]?.sourceMetadata.downloads_lower_bound,null);
  assert.equal(items[1]?.sourceMetadata.audience_measure,"rating-count-proxy");
});
