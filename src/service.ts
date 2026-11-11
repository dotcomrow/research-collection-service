import { createHash, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import path from "node:path";
import { collect, type CollectedItem } from "./connectors.js";
import { config } from "./config.js";
import { pool, withWorkspace } from "./db.js";
import { consumer, producer, publishEvent, type ResearchEvent } from "./kafka.js";
import { nextRunAt } from "./schedule.js";

let kafkaReady = false;
let shuttingDown = false;

function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function payloadText(item: CollectedItem): string {
  return item.bodyText ?? JSON.stringify(item.inlinePayload);
}

async function persistArtifact(workspaceId: string, projectId: string, runId: string, sourceConnectionId: string, item: CollectedItem) {
  const content = payloadText(item);
  const digest = sha256(content);
  const bytes = Buffer.byteLength(content);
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
  const externalId = item.externalId ? `${item.externalId}#sha256=${digest}` : digest;
  return withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `INSERT INTO research.artifacts
        (workspace_id, project_id, collection_run_id, source_connection_id, artifact_type,
         source_external_id, canonical_url, title, media_type, published_at, content_sha256,
         content_bytes, body_text, inline_payload, object_uri, storage_profile, source_metadata)
       VALUES ($1, $2, $3, $4, 'source-document', $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
       ON CONFLICT (source_connection_id, source_external_id) WHERE source_external_id IS NOT NULL
       DO NOTHING RETURNING id, captured_at`,
      [workspaceId, projectId, runId, sourceConnectionId, externalId, item.canonicalUrl, item.title,
       item.mediaType, item.publishedAt, digest, bytes, bodyText, inlinePayload, objectUri, storageProfile, item.sourceMetadata]);
    return result.rows[0] as { id: string; captured_at: string } | undefined;
  });
}

async function handleCollection(event: ResearchEvent): Promise<void> {
  const workspaceId = event.workspace_id;
  const projectId = event.project_id;
  const specId = event.payload.collection_spec_id;
  if (!workspaceId || !projectId || typeof specId !== "string") throw new Error("collection command lacks workspace, project, or collection_spec_id");

  const loaded = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `SELECT cs.id, cs.project_id, sc.id AS source_connection_id, sc.source_type_key,
              sc.configuration AS connection_configuration, sq.query_text, sq.query_definition
       FROM research.collection_specs cs
       JOIN research.source_connections sc ON sc.id = cs.source_connection_id
       LEFT JOIN research.search_queries sq ON sq.id = cs.search_query_id
       WHERE cs.id = $1 AND cs.project_id = $2 AND cs.status = 'active'`, [specId, projectId]);
    return result.rows[0] as {
      id: string; project_id: string; source_connection_id: string; source_type_key: string;
      connection_configuration: Record<string, unknown>; query_text: string | null; query_definition: Record<string, unknown>;
    } | undefined;
  });
  if (!loaded) throw new Error("collection specification is unavailable in this workspace");

  const runId = randomUUID();
  const created = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `INSERT INTO research.collection_runs
        (id, collection_spec_id, workspace_id, project_id, idempotency_key, status, started_at, correlation_id)
       VALUES ($1, $2, $3, $4, $5, 'running', now(), $6)
       ON CONFLICT (collection_spec_id, idempotency_key) DO NOTHING RETURNING id`,
      [runId, specId, workspaceId, projectId, event.idempotency_key, event.correlation_id]);
    return result.rowCount === 1;
  });
  if (!created) return;

  try {
    const items = await collect({
      sourceTypeKey: loaded.source_type_key,
      connectionConfiguration: loaded.connection_configuration ?? {},
      queryText: loaded.query_text,
      queryDefinition: loaded.query_definition ?? {}
    });
    let createdCount = 0;
    for (const item of items) {
      const artifact = await persistArtifact(workspaceId, projectId, runId, loaded.source_connection_id, item);
      if (!artifact) continue;
      createdCount += 1;
      await publishEvent({
        topic: "research.artifact.ingested.v1",
        eventType: "research.artifact.ingested",
        workspaceId,
        projectId,
        correlationId: event.correlation_id,
        causationId: event.event_id,
        idempotencyKey: `artifact:${artifact.id}`,
        payload: { artifact_id: artifact.id, collection_run_id: runId, source_type_key: loaded.source_type_key }
      });
    }
    await withWorkspace(workspaceId, (client) => client.query(
      `UPDATE research.collection_runs SET status = 'succeeded', finished_at = now(),
       records_seen = $2, artifacts_created = $3 WHERE id = $1`, [runId, items.length, createdCount]));
    await publishEvent({
      topic: "research.collection.events.v1",
      eventType: "research.collection.succeeded",
      workspaceId, projectId, correlationId: event.correlation_id, causationId: event.event_id,
      idempotencyKey: `collection:${runId}:succeeded`, payload: { collection_run_id: runId, records_seen: items.length, artifacts_created: createdCount }
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : "collection failed";
    await withWorkspace(workspaceId, (client) => client.query(
      "UPDATE research.collection_runs SET status = 'failed', finished_at = now(), errors_count = 1, error_summary = $2 WHERE id = $1",
      [runId, message.slice(0, 4000)]));
    await publishEvent({
      topic: "research.collection.events.v1", eventType: "research.collection.failed",
      workspaceId, projectId, correlationId: event.correlation_id, causationId: event.event_id,
      idempotencyKey: `collection:${runId}:failed`, payload: { collection_run_id: runId, error: message.slice(0, 1000) }
    });
    throw error;
  }
}

async function scheduleWorkspace(workspaceId: string): Promise<void> {
  const due = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `SELECT cs.id, cs.project_id, cs.schedule_type, cs.schedule_expression, cs.schedule_timezone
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
    const requestId = randomUUID();
    await publishEvent({
      topic: "research.collection.commands.v1", eventType: "research.collection.requested",
      workspaceId, projectId: spec.project_id, correlationId: requestId, causationId: requestId,
      idempotencyKey: `schedule:${spec.id}:${requestId}`, payload: { collection_spec_id: spec.id, scheduled: true }
    });
  }
}

async function schedulerLoop(): Promise<void> {
  while (!shuttingDown) {
    try {
      const workspaces = await pool.query("SELECT workspace_id FROM research.list_ingestion_workspaces()");
      for (const row of workspaces.rows) await scheduleWorkspace(row.workspace_id);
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

async function main(): Promise<void> {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: "research.collection.commands.v1", fromBeginning: false });
  kafkaReady = true;
  void schedulerLoop();
  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const event = JSON.parse(message.value.toString("utf8")) as ResearchEvent;
      await handleCollection(event);
    }
  });
}

void main().catch((error) => {
  console.error("[research-collection-service] fatal", error);
  process.exitCode = 1;
});

async function shutdown(): Promise<void> {
  shuttingDown = true;
  healthServer.close();
  await Promise.allSettled([consumer.disconnect(), producer.disconnect(), pool.end()]);
}
process.on("SIGTERM", () => void shutdown());
process.on("SIGINT", () => void shutdown());
