import assert from "node:assert/strict";
import { access, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { purgeStagedWorkspace } from "../src/staging-cleanup.js";

test("staging cleanup is scoped, tolerates retries, and leaves neighboring data intact", async () => {
  const root = await mkdtemp(join(tmpdir(), "signal-staging-cleanup-"));
  const workspaceId = "f484679a-75de-4d28-b71d-e6e4dd0a63cc";
  try {
    const target = join(root, workspaceId);
    const neighbor = join(root, "neighbor");
    await mkdir(join(target, "project"), { recursive: true });
    await mkdir(neighbor);
    await writeFile(join(neighbor, "keep"), "unrelated");
    await writeFile(join(target, "project", "artifact"), "disposable");
    await symlink(neighbor, join(target, "link"));
    await assert.rejects(purgeStagedWorkspace(root, "../neighbor"));
    await purgeStagedWorkspace(root, workspaceId);
    await purgeStagedWorkspace(root, workspaceId);
    await assert.rejects(access(target), { code: "ENOENT" });
    assert.equal(await readFile(join(neighbor, "keep"), "utf8"), "unrelated");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
