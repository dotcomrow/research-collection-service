import assert from "node:assert/strict";
import test from "node:test";

process.env.DB_HOST = "localhost";
process.env.DB_USER = "test";
process.env.DB_PASSWORD = "test";
process.env.KAFKA_BROKERS = "localhost:9092";

const { assertPublicUrl } = await import("../src/connectors.js");

test("HTTP connector rejects loopback and URL credentials", async () => {
  await assert.rejects(() => assertPublicUrl("http://127.0.0.1/private"), /private, loopback/);
  await assert.rejects(() => assertPublicUrl("https://user:password@example.com/"), /credentials/);
});
