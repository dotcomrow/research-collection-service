import { createHash, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import path from "node:path";
import { collect, discoverLinks, type CollectedItem } from "./connectors.js";
import { processCollectionMessage } from "./consumer.js";
import { config } from "./config.js";
import { pool, withWorkspace } from "./db.js";
import { consumer, producer, publishEvent, type ResearchEvent } from "./kafka.js";
import { intervalMilliseconds, nextRunAt } from "./schedule.js";
import { evaluateResearchPolicy, type ProjectPolicyRule } from "./rules.js";
import { readCredentialValue } from "./vault.js";
import { startPreviewCleanupServer } from "./preview-cleanup-server.js";
import { purgeStagedWorkspace } from "./staging-cleanup.js";

let kafkaReady = false;
let shuttingDown = false;

function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function numeric(value: unknown, fallback = 0): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

async function loadProjectPolicyRules(workspaceId: string, projectId: string): Promise<ProjectPolicyRule[]> {
  return withWorkspace(workspaceId, async (client) => {
    const result = await client.query<{
      rule_key: string;
      version: number;
      decision_point: string;
      conditions: unknown;
      actions: unknown;
    }>(
      `SELECT rule_key, version, decision_point, conditions, actions
       FROM research.project_policy_rules
       WHERE project_id = $1 AND status = 'active'
       ORDER BY sort_order, rule_key`, [projectId]
    );
    return result.rows.map((row) => {
      const conditions = record(row.conditions);
      const actions = record(row.actions);
      const maximumRating = conditions.maximum_rating;
      const minimumConfidence = actions.minimum_confidence;
      const useAiSummary = actions.use_ai_summary;
      return {
        ruleKey: row.rule_key,
        version: Number(row.version),
        decisionPoint: row.decision_point,
        minimumComplaints: numeric(conditions.minimum_complaints),
        minimumFeatureRequests: numeric(conditions.minimum_feature_requests),
        minimumStrengths: numeric(conditions.minimum_strengths),
        minimumDistinctSources: numeric(conditions.minimum_distinct_sources),
        minimumRatingCount: numeric(conditions.minimum_rating_count),
        maximumRating: maximumRating === null || maximumRating === undefined ? null : numeric(maximumRating),
        minimumEngagementScore: numeric(conditions.minimum_engagement_score),
        sourceTypes: Array.isArray(conditions.source_types)
          ? conditions.source_types.filter((value): value is string => typeof value === "string")
          : [],
        baseScore: numeric(actions.base_score),
        complaintWeight: numeric(actions.complaint_weight),
        featureRequestWeight: numeric(actions.feature_request_weight),
        sourceWeight: numeric(actions.source_weight),
        strengthWeight: numeric(actions.strength_weight),
        maximumScoreContribution: numeric(actions.maximum_score_contribution, 100),
        priority: numeric(actions.priority, 100),
        revisitHours: numeric(actions.revisit_hours, 168),
        minimumConfidence: minimumConfidence === null || minimumConfidence === undefined ? null : numeric(minimumConfidence),
        useAiSummary: typeof useAiSummary === "boolean" ? useAiSummary : null,
        promoteImmediately: actions.promote_immediately === true,
        reason: typeof actions.reason === "string" ? actions.reason : row.rule_key
      };
    });
  });
}

function payloadText(item: CollectedItem): string {
  return item.bodyText ?? JSON.stringify(item.inlinePayload);
}

function eventActor(event: ResearchEvent, fallback?: string | null): string {
  const payloadActor = event.payload.requested_by;
  const actor = event.actor_principal_id
    ?? (typeof payloadActor === "string" ? payloadActor : null)
    ?? fallback;
  if (!actor) throw new Error("research event lacks actor_principal_id");
  return actor;
}

async function recordAction(input: {
  workspaceId: string;
  projectId: string;
  actorPrincipalId: string;
  actionKey: string;
  resourceType: string;
  resourceId: string;
  correlationId: string;
  status: "requested" | "running" | "succeeded" | "partial" | "failed" | "cancelled";
  metadata?: Record<string, unknown>;
}): Promise<void> {
  await withWorkspace(input.workspaceId, (client) => client.query(
    `INSERT INTO research.action_audit
      (workspace_id, project_id, actor_principal_id, action_key, resource_type,
       resource_id, correlation_id, status, metadata)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
    [input.workspaceId, input.projectId, input.actorPrincipalId, input.actionKey,
     input.resourceType, input.resourceId, input.correlationId, input.status, input.metadata ?? {}]
  ));
}

async function persistArtifact(workspaceId: string, projectId: string, runId: string, sourceConnectionId: string, actorPrincipalId: string, item: CollectedItem) {
  const content = payloadText(item);
  const digest = sha256(content);
  const bytes = Buffer.byteLength(content);
  const externalId = item.externalId ? item.externalId + "#sha256=" + digest : digest;
  return withWorkspace(workspaceId, async (client) => {
    await client.query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", ["billing-preview-" + workspaceId]);
    const { rowCount } = await client.query("SELECT 1 FROM research.workspaces WHERE id = $1 AND status = 'active'", [workspaceId]);
    if (rowCount !== 1) return undefined;

    let bodyText = item.bodyText;
    let inlinePayload = item.inlinePayload;
    let objectUri: string | null = null;
    let storageProfile = "inline";
    if (bytes > config.INLINE_MAX_BYTES) {
      const relative = path.join(workspaceId, projectId, new Date().toISOString().slice(0, 10), digest);
      const target = path.join(config.ARTIFACT_STAGING_PATH, relative);
      await mkdir(path.dirname(target), { recursive: true });
      await writeFile(target, content, { flag: "wx" }).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== "EEXIST") throw error;
      });
      bodyText = null;
      inlinePayload = null;
      objectUri = `file://${target}`;
      storageProfile = "cluster-staging";
    }
    const result = await client.query(
      `INSERT INTO research.artifacts
        (workspace_id, project_id, collection_run_id, source_connection_id, artifact_type,
         source_external_id, canonical_url, title, media_type, published_at, content_sha256,
         content_bytes, body_text, inline_payload, object_uri, storage_profile, source_metadata, attributed_to)
       VALUES ($1, $2, $3, $4, 'source-document', $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
       ON CONFLICT (source_connection_id, source_external_id) WHERE source_external_id IS NOT NULL
       DO NOTHING RETURNING id, captured_at`,
      [workspaceId, projectId, runId, sourceConnectionId, externalId, item.canonicalUrl, item.title,
       item.mediaType, item.publishedAt, digest, bytes, bodyText, inlinePayload, objectUri, storageProfile, item.sourceMetadata,
       actorPrincipalId]);
    return result.rows[0] as { id: string; captured_at: string } | undefined;
  });
}

type ProgramContext = {
  program_id: string | null;
  program_source_id: string | null;
  discovery_policy: Record<string, unknown> | null;
  revisit_policy: Record<string, unknown> | null;
};

function integer(value: unknown, fallback: number): number {
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : fallback;
}

async function recordProgramDiscovery(input: {
  workspaceId: string;
  projectId: string;
  collectionSpecId: string;
  sourceConnectionId: string;
  program: ProgramContext;
  item: CollectedItem;
  depth?: number;
  parentFrontierId?: string | null;
  followLinks?: boolean;
}): Promise<void> {
  const { program, item } = input;
  if (!program.program_id || !item.canonicalUrl) return;
  const canonicalUrl = item.canonicalUrl;
  const depth = input.depth ?? 0;
  const policy = program.discovery_policy ?? {};
  const maxDepth = integer(policy.max_depth, 2);
  const maxLinks = Math.min(200, integer(policy.max_links_per_page, 40));
  const followLinks = input.followLinks ?? policy.follow_links !== false;
  const contentDigest = sha256(payloadText(item));
  const currentId = await withWorkspace(input.workspaceId, async (client) => {
    const result = await client.query(
      `INSERT INTO research.discovery_frontier
        (workspace_id, project_id, program_id, program_source_id, collection_spec_id,
         source_connection_id, parent_frontier_id, canonical_url, url_sha256, depth,
         status, last_content_sha256, last_fetched_at, next_fetch_at, discovered_from)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'indexed',$11,now(),now() + interval '7 days',$12)
       ON CONFLICT (program_id, url_sha256) DO UPDATE SET
         status = 'indexed', last_content_sha256 = EXCLUDED.last_content_sha256,
         last_fetched_at = now(), updated_at = now(), error_summary = NULL
       RETURNING id`,
      [input.workspaceId, input.projectId, program.program_id, program.program_source_id,
       input.collectionSpecId, input.sourceConnectionId, input.parentFrontierId ?? null,
       canonicalUrl, sha256(canonicalUrl), depth, contentDigest,
       input.parentFrontierId ? "followed-link" : "scheduled-source"]);
    return result.rows[0]!.id as string;
  });
  if (!followLinks || depth >= maxDepth || !item.bodyText || !item.mediaType.includes("html")) return;
  const links = discoverLinks(item.bodyText, canonicalUrl, maxLinks);
  await withWorkspace(input.workspaceId, async (client) => {
    for (const url of links) {
      await client.query(
        `INSERT INTO research.discovery_frontier
          (workspace_id, project_id, program_id, program_source_id, collection_spec_id,
           source_connection_id, parent_frontier_id, canonical_url, url_sha256, depth,
           status, next_fetch_at, discovered_from)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'discovered',now(),$11)
         ON CONFLICT (program_id, url_sha256) DO NOTHING`,
        [input.workspaceId, input.projectId, program.program_id, program.program_source_id,
         input.collectionSpecId, input.sourceConnectionId, currentId, url, sha256(url), depth + 1,
         canonicalUrl]);
    }
  });
}

async function updateInvestigationStep(
  workspaceId: string,
  stepId: string | null,
  status: "running" | "succeeded" | "failed",
  summary: Record<string, unknown> = {},
  errorSummary: string | null = null
): Promise<void> {
  if (!stepId) return;
  await withWorkspace(workspaceId, async (client) => {
    await client.query(
      `UPDATE research.investigation_steps SET status = $2,
         started_at = CASE WHEN $2 = 'running' THEN COALESCE(started_at, now()) ELSE started_at END,
         finished_at = CASE WHEN $2 IN ('succeeded','failed') THEN now() ELSE NULL END,
         result_summary = CASE WHEN $2 = 'succeeded' THEN $3 ELSE result_summary END,
         error_summary = $4, updated_at = now()
       WHERE id = $1`, [stepId, status, summary, errorSummary]);
    await client.query(
      `UPDATE research.investigations i SET
         status = CASE
           WHEN EXISTS (SELECT 1 FROM research.investigation_steps s WHERE s.investigation_id = i.id AND s.status = 'running') THEN 'running'
           WHEN EXISTS (SELECT 1 FROM research.investigation_steps s WHERE s.investigation_id = i.id AND s.status IN ('planned','queued')) THEN 'running'
           WHEN EXISTS (SELECT 1 FROM research.investigation_steps s WHERE s.investigation_id = i.id AND s.status = 'failed')
             AND EXISTS (SELECT 1 FROM research.investigation_steps s WHERE s.investigation_id = i.id AND s.status = 'succeeded') THEN 'partial'
           WHEN EXISTS (SELECT 1 FROM research.investigation_steps s WHERE s.investigation_id = i.id AND s.status = 'failed') THEN 'failed'
           ELSE 'completed'
         END,
         completed_at = CASE WHEN NOT EXISTS (
           SELECT 1 FROM research.investigation_steps s WHERE s.investigation_id = i.id
           AND s.status IN ('planned','queued','running')) THEN now() ELSE NULL END,
         updated_at = now()
       WHERE i.id = (SELECT investigation_id FROM research.investigation_steps WHERE id = $1)`, [stepId]);
  });
}

async function handleCollection(event: ResearchEvent): Promise<void> {
  const workspaceId = event.workspace_id;
  const projectId = event.project_id;
  const specId = event.payload.collection_spec_id;
  if (!workspaceId || !projectId || typeof specId !== "string") throw new Error("collection command lacks workspace, project, or collection_spec_id");

  const loaded = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `SELECT cs.id, cs.project_id, cs.created_by, sc.id AS source_connection_id, sc.source_type_key,
              sc.configuration AS connection_configuration, sc.credential_ref, sq.query_text, sq.query_definition,
              istep.id AS investigation_step_id,
              rpt.program_id, rpt.program_source_id, rp.discovery_policy, rp.revisit_policy
       FROM research.collection_specs cs
       JOIN research.source_connections sc ON sc.id = cs.source_connection_id
       LEFT JOIN research.search_queries sq ON sq.id = cs.search_query_id
       LEFT JOIN research.investigation_task_links itl ON itl.collection_spec_id = cs.id
       LEFT JOIN research.investigation_steps istep ON istep.id = itl.investigation_step_id
       LEFT JOIN research.research_program_tasks rpt ON rpt.collection_spec_id = cs.id
       LEFT JOIN research.research_programs rp ON rp.id = rpt.program_id
       WHERE cs.id = $1 AND cs.project_id = $2 AND cs.status = 'active'`, [specId, projectId]);
    return result.rows[0] as {
      id: string; project_id: string; created_by: string | null; source_connection_id: string; source_type_key: string;
      connection_configuration: Record<string, unknown>; query_text: string | null; query_definition: Record<string, unknown>;
      credential_ref: string | null;
      investigation_step_id: string | null;
      program_id: string | null; program_source_id: string | null;
      discovery_policy: Record<string, unknown> | null; revisit_policy: Record<string, unknown> | null;
    } | undefined;
  });
  if (!loaded) throw new Error("collection specification is unavailable in this workspace");
  const actorPrincipalId = eventActor(event, loaded.created_by);

  const runId = randomUUID();
  const created = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `INSERT INTO research.collection_runs
        (id, collection_spec_id, workspace_id, project_id, idempotency_key, status, started_at, correlation_id, requested_by)
       VALUES ($1, $2, $3, $4, $5, 'running', now(), $6, $7)
       ON CONFLICT (collection_spec_id, idempotency_key) DO NOTHING RETURNING id`,
      [runId, specId, workspaceId, projectId, event.idempotency_key, event.correlation_id, actorPrincipalId]);
    return result.rowCount === 1;
  });
  if (!created) return;
  await recordAction({ workspaceId, projectId, actorPrincipalId, actionKey: "collection_run.execute",
    resourceType: "collection_run", resourceId: runId, correlationId: event.correlation_id, status: "running" });
  await updateInvestigationStep(workspaceId, loaded.investigation_step_id, "running");

  try {
    const credentialValue = loaded.credential_ref ? await readCredentialValue(loaded.credential_ref) : null;
    const items = await collect({
      sourceTypeKey: loaded.source_type_key,
      connectionConfiguration: loaded.connection_configuration ?? {},
      queryText: loaded.query_text,
      queryDefinition: loaded.query_definition ?? {},
      credentialValue,
    });
    let createdCount = 0;
    for (const item of items) {
      const artifact = await persistArtifact(workspaceId, projectId, runId, loaded.source_connection_id, actorPrincipalId, item);
      await recordProgramDiscovery({
        workspaceId, projectId, collectionSpecId: loaded.id, sourceConnectionId: loaded.source_connection_id,
        program: loaded, item
      });
      if (!artifact) continue;
      createdCount += 1;
      await publishEvent({
        topic: "research.artifact.ingested.v1",
        eventType: "research.artifact.ingested",
        workspaceId,
        projectId,
        actorPrincipalId,
        correlationId: event.correlation_id,
        causationId: event.event_id,
        idempotencyKey: `artifact:${artifact.id}`,
        payload: { artifact_id: artifact.id, collection_run_id: runId, source_type_key: loaded.source_type_key }
      });
    }
    await withWorkspace(workspaceId, (client) => client.query(
      `UPDATE research.collection_runs SET status = 'succeeded', finished_at = now(),
       records_seen = $2, artifacts_created = $3 WHERE id = $1`, [runId, items.length, createdCount]));
    await updateInvestigationStep(workspaceId, loaded.investigation_step_id, "succeeded", {
      records_seen: items.length,
      artifacts_created: createdCount,
      collection_run_id: runId
    });
    await recordAction({ workspaceId, projectId, actorPrincipalId, actionKey: "collection_run.execute",
      resourceType: "collection_run", resourceId: runId, correlationId: event.correlation_id, status: "succeeded",
      metadata: { records_seen: items.length, artifacts_created: createdCount } });
    await publishEvent({
      topic: "research.collection.events.v1",
      eventType: "research.collection.succeeded",
      workspaceId, projectId, actorPrincipalId, correlationId: event.correlation_id, causationId: event.event_id,
      idempotencyKey: `collection:${runId}:succeeded`, payload: { collection_run_id: runId, records_seen: items.length, artifacts_created: createdCount }
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : "collection failed";
    await withWorkspace(workspaceId, (client) => client.query(
      "UPDATE research.collection_runs SET status = 'failed', finished_at = now(), errors_count = 1, error_summary = $2 WHERE id = $1",
      [runId, message.slice(0, 4000)]));
    await updateInvestigationStep(workspaceId, loaded.investigation_step_id, "failed", {}, message.slice(0, 4000));
    await recordAction({ workspaceId, projectId, actorPrincipalId, actionKey: "collection_run.execute",
      resourceType: "collection_run", resourceId: runId, correlationId: event.correlation_id, status: "failed",
      metadata: { error: message.slice(0, 1000) } });
    await publishEvent({
      topic: "research.collection.events.v1", eventType: "research.collection.failed",
      workspaceId, projectId, actorPrincipalId, correlationId: event.correlation_id, causationId: event.event_id,
      idempotencyKey: `collection:${runId}:failed`, payload: { collection_run_id: runId, error: message.slice(0, 1000) }
    });
    throw error;
  }
}

async function scheduleWorkspace(workspaceId: string): Promise<void> {
  const due = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `SELECT cs.id, cs.project_id, cs.created_by, cs.schedule_type, cs.schedule_expression, cs.schedule_timezone
       FROM research.collection_specs cs
       WHERE cs.status = 'active' AND cs.schedule_type <> 'manual'
         AND (cs.next_run_at IS NULL OR cs.next_run_at <= now())
       ORDER BY cs.next_run_at NULLS FIRST LIMIT 50 FOR UPDATE SKIP LOCKED`);
    const claimed: typeof result.rows = [];
    for (const row of result.rows) {
      const next = nextRunAt(row.schedule_type, row.schedule_expression, row.schedule_timezone);
      await client.query("UPDATE research.collection_specs SET next_run_at = $2 WHERE id = $1", [row.id, next]);
      claimed.push(row);
    }
    return claimed;
  });
  for (const spec of due) {
    if (typeof spec.created_by !== "string" || !spec.created_by) {
      console.warn(`[research-collection-service] scheduled specification ${spec.id} has no creating principal`);
      continue;
    }
    const requestId = randomUUID();
    await publishEvent({
      topic: "research.collection.commands.v1", eventType: "research.collection.requested",
      workspaceId, projectId: spec.project_id, actorPrincipalId: spec.created_by,
      correlationId: requestId, causationId: requestId,
      idempotencyKey: `schedule:${spec.id}:${requestId}`, payload: { collection_spec_id: spec.id, scheduled: true }
    });
  }
}

type FrontierWork = {
  id: string;
  project_id: string;
  program_id: string;
  program_source_id: string | null;
  collection_spec_id: string;
  source_connection_id: string;
  canonical_url: string;
  depth: number;
  attempts: number;
  priority: number;
  discovery_policy: Record<string, unknown>;
  revisit_policy: Record<string, unknown>;
  budget: Record<string, unknown>;
  source_type_key: string;
  status: string;
  actor_principal_id: string;
};

async function claimFrontier(workspaceId: string): Promise<FrontierWork[]> {
  return withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `SELECT f.id, f.project_id, f.program_id, f.program_source_id,
              f.collection_spec_id, f.source_connection_id, f.canonical_url,
              f.depth, f.attempts, f.priority, f.status, p.discovery_policy, p.revisit_policy, p.budget,
              p.created_by AS actor_principal_id,
              coalesce(ps.source_type_key, 'public-web') AS source_type_key
       FROM research.discovery_frontier f
       JOIN research.research_programs p ON p.id = f.program_id
       LEFT JOIN research.research_program_sources ps ON ps.id = f.program_source_id
       WHERE p.status = 'active'
         AND f.collection_spec_id IS NOT NULL AND f.source_connection_id IS NOT NULL
         AND f.status IN ('discovered','retry','blocked') AND f.next_fetch_at <= now()
         AND (f.lease_expires_at IS NULL OR f.lease_expires_at < now())
       ORDER BY f.priority DESC, f.next_fetch_at, f.created_at
       LIMIT 1000 FOR UPDATE OF f SKIP LOCKED`);
    const due = result.rows as FrontierWork[];
    const claimed: FrontierWork[] = [];
    const claimedByProgram = new Map<string, number>();
    for (const item of due) {
      if (claimed.length >= 100) break;
      const pageBudget = Math.max(1, Math.min(1000, integer(item.budget?.max_pages_per_cycle, 100)));
      const programCount = claimedByProgram.get(item.program_id) ?? 0;
      if (programCount >= pageBudget) continue;
      claimed.push(item);
      claimedByProgram.set(item.program_id, programCount + 1);
    }
    for (const item of claimed) {
      await client.query(
        `UPDATE research.discovery_frontier SET status = 'leased', lease_owner = $2,
           lease_expires_at = now() + interval '5 minutes', attempts = attempts + 1,
           updated_at = now() WHERE id = $1`, [item.id, `collector-${process.pid}`]);
    }
    return claimed;
  });
}

async function processFrontierItem(workspaceId: string, item: FrontierWork): Promise<void> {
  if (!item.actor_principal_id) throw new Error(`research program ${item.program_id} has no creating principal`);
  const policyInput = {
    decisionPoint: "discovery-frontier",
    sourceType: item.source_type_key,
    currentStatus: item.status,
    depth: item.depth,
    attempts: item.attempts + 1,
    currentPriority: item.priority,
    aiAvailable: false,
    embeddingAvailable: false
  };
  const projectPolicyRules = await loadProjectPolicyRules(workspaceId, item.project_id);
  const policy = await evaluateResearchPolicy(policyInput, projectPolicyRules);
  await withWorkspace(workspaceId, (client) => client.query(
    `INSERT INTO research.decisions
      (workspace_id, project_id, decision_type, status, rationale, decided_by, metadata)
     VALUES ($1,$2,'discovery-policy',$3,$4,$5,$6)`,
    [workspaceId, item.project_id, policy.decision.outcome.toLowerCase(), policy.decision.reasons.join(", "),
     policy.provider === "drools" ? "kie:research-policy" : "builtin:research-policy",
     { frontier_id: item.id, program_id: item.program_id, input: policyInput,
       decision: policy.decision, provider: policy.provider, error: policy.error ?? null }]));
  if (policy.decision.outcome === "REVIEW") {
    await withWorkspace(workspaceId, (client) => client.query(
      `UPDATE research.discovery_frontier SET status = 'blocked', priority = $2,
         lease_owner = NULL, lease_expires_at = NULL, next_fetch_at = $3,
         error_summary = $4, updated_at = now() WHERE id = $1`,
      [item.id, policy.decision.priority,
       new Date(Date.now() + policy.decision.revisitHours * 3_600_000),
       `Policy review: ${policy.decision.reasons.join(", ")}`]));
    return;
  }
  const runId = randomUUID();
  const correlationId = randomUUID();
  const idempotencyKey = `frontier:${item.id}:${new Date().toISOString().slice(0, 13)}`;
  const inserted = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `INSERT INTO research.collection_runs
        (id, collection_spec_id, workspace_id, project_id, idempotency_key, status, started_at, correlation_id, requested_by)
       VALUES ($1,$2,$3,$4,$5,'running',now(),$6,$7)
       ON CONFLICT (collection_spec_id, idempotency_key) DO NOTHING RETURNING id`,
      [runId, item.collection_spec_id, workspaceId, item.project_id, idempotencyKey, correlationId, item.actor_principal_id]);
    return result.rowCount === 1;
  });
  if (!inserted) {
    await withWorkspace(workspaceId, (client) => client.query(
      `UPDATE research.discovery_frontier SET status = 'indexed', lease_owner = NULL,
       lease_expires_at = NULL, next_fetch_at = now() + interval '1 hour', updated_at = now()
       WHERE id = $1`, [item.id]));
    return;
  }
  await recordAction({ workspaceId, projectId: item.project_id, actorPrincipalId: item.actor_principal_id,
    actionKey: "discovery_frontier.collect", resourceType: "collection_run", resourceId: runId,
    correlationId, status: "running", metadata: { frontier_id: item.id, program_id: item.program_id } });
  try {
    const collected = await collect({
      sourceTypeKey: "public-web",
      connectionConfiguration: { url: item.canonical_url },
      queryText: item.canonical_url,
      queryDefinition: { urls: [item.canonical_url], continuous: true, frontier_id: item.id }
    });
    let createdCount = 0;
    for (const source of collected) {
      const artifact = await persistArtifact(workspaceId, item.project_id, runId, item.source_connection_id, item.actor_principal_id, source);
      await recordProgramDiscovery({
        workspaceId, projectId: item.project_id, collectionSpecId: item.collection_spec_id,
        sourceConnectionId: item.source_connection_id,
        program: { program_id: item.program_id, program_source_id: item.program_source_id,
          discovery_policy: item.discovery_policy, revisit_policy: item.revisit_policy },
        item: source, depth: item.depth, parentFrontierId: item.id,
        followLinks: policy.decision.followLinks
      });
      if (!artifact) continue;
      createdCount += 1;
      await publishEvent({
        topic: "research.artifact.ingested.v1", eventType: "research.artifact.ingested",
        workspaceId, projectId: item.project_id, actorPrincipalId: item.actor_principal_id,
        correlationId, causationId: correlationId,
        idempotencyKey: `artifact:${artifact.id}`,
        payload: { artifact_id: artifact.id, collection_run_id: runId, source_type_key: "public-web", frontier_id: item.id }
      });
    }
    const interval = typeof item.revisit_policy.broad_interval === "string" ? item.revisit_policy.broad_interval : "7d";
    const configuredHours = intervalMilliseconds(interval) / 3_600_000;
    const revisitHours = Math.min(configuredHours, policy.decision.revisitHours);
    const nextFetch = new Date(Date.now() + revisitHours * 3_600_000);
    await withWorkspace(workspaceId, async (client) => {
      await client.query(
        `UPDATE research.collection_runs SET status = 'succeeded', finished_at = now(),
           records_seen = $2, artifacts_created = $3 WHERE id = $1`,
        [runId, collected.length, createdCount]);
      await client.query(
        `UPDATE research.discovery_frontier SET status = 'indexed', priority = $3, last_fetched_at = now(),
           next_fetch_at = $2, lease_owner = NULL, lease_expires_at = NULL,
           error_summary = NULL, updated_at = now() WHERE id = $1`, [item.id, nextFetch, policy.decision.priority]);
    });
    await recordAction({ workspaceId, projectId: item.project_id, actorPrincipalId: item.actor_principal_id,
      actionKey: "discovery_frontier.collect", resourceType: "collection_run", resourceId: runId,
      correlationId, status: "succeeded", metadata: { frontier_id: item.id, artifacts_created: createdCount } });
  } catch (error) {
    const message = error instanceof Error ? error.message : "frontier fetch failed";
    const retryDelayMs = Math.min(86_400_000, 60_000 * (2 ** Math.min(item.attempts, 10)));
    await withWorkspace(workspaceId, async (client) => {
      await client.query(
        `UPDATE research.collection_runs SET status = 'failed', finished_at = now(),
           errors_count = 1, error_summary = $2 WHERE id = $1`, [runId, message.slice(0, 4000)]);
      await client.query(
        `UPDATE research.discovery_frontier SET status = CASE WHEN attempts >= 8 THEN 'failed' ELSE 'retry' END,
           next_fetch_at = $2, lease_owner = NULL, lease_expires_at = NULL,
           error_summary = $3, updated_at = now() WHERE id = $1`,
        [item.id, new Date(Date.now() + retryDelayMs), message.slice(0, 4000)]);
    });
    await recordAction({ workspaceId, projectId: item.project_id, actorPrincipalId: item.actor_principal_id,
      actionKey: "discovery_frontier.collect", resourceType: "collection_run", resourceId: runId,
      correlationId, status: "failed", metadata: { frontier_id: item.id, error: message.slice(0, 1000) } });
  }
}

async function processFrontierWorkspace(workspaceId: string): Promise<void> {
  const claimed = await claimFrontier(workspaceId);
  for (const item of claimed) await processFrontierItem(workspaceId, item);
}

async function schedulerLoop(): Promise<void> {
  while (!shuttingDown) {
    try {
      const workspaces = await pool.query("SELECT workspace_id FROM research.list_ingestion_workspaces()");
      for (const row of workspaces.rows) {
        await scheduleWorkspace(row.workspace_id);
        await processFrontierWorkspace(row.workspace_id);
      }
    } catch (error) {
      console.error("[research-collection-service] scheduler failed", error);
    }
    await new Promise((resolve) => setTimeout(resolve, config.SCHEDULER_POLL_MS));
  }
}

const healthServer = createServer(async (req, res) => {
  if (req.url === "/healthz") {
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ ok: true }));
    return;
  }
  if (req.url === "/readyz") {
    try {
      await pool.query("SELECT 1");
      res.writeHead(kafkaReady ? 200 : 503, { "content-type": "application/json" }).end(JSON.stringify({ ok: kafkaReady }));
    } catch {
      res.writeHead(503).end();
    }
    return;
  }
  res.writeHead(404).end();
}).listen(config.PORT);

const cleanupServer = startPreviewCleanupServer(
  (workspaceId) => purgeStagedWorkspace(config.ARTIFACT_STAGING_PATH, workspaceId),
);

async function main(): Promise<void> {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: "research.collection.commands.v1", fromBeginning: false });
  kafkaReady = true;
  void schedulerLoop();
  await consumer.run({
    eachMessage: async ({ message }) => processCollectionMessage(message.value, handleCollection)
  });
}

void main().catch((error) => {
  console.error("[research-collection-service] fatal", error);
  process.exitCode = 1;
});

async function shutdown(): Promise<void> {
  shuttingDown = true;
  cleanupServer.close();
  healthServer.close();
  await Promise.allSettled([consumer.disconnect(), producer.disconnect(), pool.end()]);
}
process.on("SIGTERM", () => void shutdown());
process.on("SIGINT", () => void shutdown());
