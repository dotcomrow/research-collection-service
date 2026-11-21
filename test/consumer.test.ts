import assert from "node:assert/strict";
import test from "node:test";
import { processCollectionMessage } from "../src/consumer.js";

test("a failed collection message is logged without rejecting the Kafka handler", async () => {
  const logged: unknown[] = [];
  await processCollectionMessage(
    Buffer.from(JSON.stringify({ event_id: "test", payload: {} })),
    async () => { throw new Error("source unavailable"); },
    (_message, error) => logged.push(error)
  );
  assert.equal(logged.length, 1);
  assert.match(String(logged[0]), /source unavailable/);
});
