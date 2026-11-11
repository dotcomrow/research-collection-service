import assert from "node:assert/strict";
import test from "node:test";
import { intervalMilliseconds, nextRunAt } from "../src/schedule.js";

test("interval expressions are normalized", () => {
  assert.equal(intervalMilliseconds("30"), 30_000);
  assert.equal(intervalMilliseconds("15m"), 900_000);
  assert.equal(intervalMilliseconds("2h"), 7_200_000);
});

test("next interval is based on supplied clock", () => {
  const from = new Date("2026-01-01T00:00:00Z");
  assert.equal(nextRunAt("interval", "1h", "UTC", from)?.toISOString(), "2026-01-01T01:00:00.000Z");
  assert.equal(nextRunAt("manual", null, "UTC", from), null);
});
