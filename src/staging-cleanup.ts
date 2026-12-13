import { rm } from "node:fs/promises";
import { join } from "node:path";
import { z } from "zod";

export async function purgeStagedWorkspace(root: string, workspaceId: string): Promise<void> {
  const id = z.uuid().parse(workspaceId);
  await rm(join(root, id), { recursive: true, force: true });
}
