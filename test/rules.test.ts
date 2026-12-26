import assert from "node:assert/strict";
import test from "node:test";

process.env.DB_HOST = "localhost";
process.env.DB_USER = "test";
process.env.DB_PASSWORD = "test";
process.env.KAFKA_BROKERS = "localhost:9092";
process.env.RESEARCH_RULES_ENABLED = "true";

const { evaluateResearchPolicy } = await import("../src/rules.js");

const discoveryRule = {
  ruleKey: "priority-source",
  version: 3,
  decisionPoint: "discovery-frontier",
  minimumComplaints: 0,
  minimumFeatureRequests: 0,
  minimumStrengths: 0,
  minimumDistinctSources: 0,
  minimumRatingCount: 0,
  maximumRating: null,
  minimumEngagementScore: 0,
  sourceTypes: ["hacker-news"],
  baseScore: 70,
  complaintWeight: 0,
  featureRequestWeight: 0,
  sourceWeight: 0,
  strengthWeight: 0,
  maximumScoreContribution: 100,
  priority: 250,
  revisitHours: 4,
  minimumConfidence: 0.7,
  useAiSummary: null,
  promoteImmediately: false,
  reason: "priority-source"
};

test("project policy rules are sent to Drools and preserved by fallback", async () => {
  const originalFetch = globalThis.fetch;
  const originalWarn = console.warn;
  let requestBody: Record<string, unknown> | undefined;
  try {
    globalThis.fetch = async (_input, init) => {
      requestBody = JSON.parse(String(init?.body)) as Record<string, unknown>;
      const body = requestBody as { commands: [{ insert: { object: { "com.dotcomrow.rules.research.ResearchPolicyRequest": { requestId: string } } } }] };
      const { requestId } = body.commands[0].insert.object["com.dotcomrow.rules.research.ResearchPolicyRequest"];
      return new Response(JSON.stringify({
        result: {
          "com.dotcomrow.rules.research.ResearchPolicyDecision": {
            requestId,
            decisionPoint: "discovery-frontier",
            outcome: "PROCESS",
            ruleVersion: "project-policy-priority-source-v3",
            reasons: ["priority-source"]
          }
        }
      }), { status: 200, headers: { "content-type": "application/json" } });
    };

    const drools = await evaluateResearchPolicy({
      decisionPoint: "discovery-frontier",
      sourceType: "hacker-news"
    }, [discoveryRule]);
    assert.equal(drools.provider, "drools");
    const commands = requestBody?.commands as Array<Record<string, unknown>>;
    assert.equal(commands.length, 4);
    assert.deepEqual(commands[1], {
      insert: {
        object: { "com.dotcomrow.rules.research.ProjectPolicyRule": discoveryRule },
        "out-identifier": "policy-rule-0"
      }
    });

    console.warn = () => undefined;
    globalThis.fetch = async () => { throw new Error("KIE unavailable"); };
    const fallback = await evaluateResearchPolicy({
      decisionPoint: "discovery-frontier",
      sourceType: "hacker-news",
      currentPriority: 100
    }, [discoveryRule]);
    assert.equal(fallback.provider, "builtin");
    assert.equal(fallback.decision.outcome, "PROMOTE");
    assert.equal(fallback.decision.opportunityScore, 70);
    assert.equal(fallback.decision.priority, 250);
    assert.equal(fallback.decision.revisitHours, 4);
    assert.equal(fallback.decision.minimumConfidence, 0.7);
    assert.ok(fallback.decision.reasons.includes("priority-source"));
  } finally {
    globalThis.fetch = originalFetch;
    console.warn = originalWarn;
  }
});
