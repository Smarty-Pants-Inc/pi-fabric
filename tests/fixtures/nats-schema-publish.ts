// Owned SIGKILL target. The parent holds either the workspace request or its projection.
import { createHash } from "node:crypto";
import { DEFAULT_FABRIC_CONFIG } from "../../src/config.js";
import { openNatsStateBackend } from "../../src/mesh/state-backend-nats.js";
import { MeshStore } from "../../src/mesh/store.js";
import type { FabricInvocationContext } from "../../src/protocol.js";
import { SchemaController } from "../../src/schema/controller.js";

// `extra` optionally names a previously absent file that the same transaction creates.
export async function publish(root: string, url: string, cwd: string, extra?: string): Promise<void> {
  await openNatsStateBackend({ root, servers: [url], monitoringUrl: process.env.NATS_MONITOR_URL!, lockTimeoutMs: 10_000 });
  const store = new MeshStore(root, 64 * 1024, 1000, { stateBackend: "nats" });
  const context: FabricInvocationContext = { cwd, signal: undefined, parentToolCallId: "call", nestedToolCallId: "nested", update() {},
    extensionContext: { cwd, hasUI: false } as FabricInvocationContext["extensionContext"] };
  const schema = new SchemaController(cwd, { ...DEFAULT_FABRIC_CONFIG.schema, mode: "enforce" }, store,
    { id: "writer", name: "writer", kind: "agent" });
  const file = "sentinel.txt";
  const evidence = [{ kind: "file_exists" as const, path: file }];
  const { hypothesisId } = await schema.hypothesize({ label: "kill", summary: "edit sentinel", evidence }, context);
  const { certificate } = await schema.verify(String(hypothesisId), context);
  await schema.commit({ certificate: String(certificate), hypothesisId: String(hypothesisId), operations: [{ kind: "edit", path: file,
    oldText: "before", newText: "after", expectedSha256: `sha256:${createHash("sha256").update("before").digest("hex")}` },
    ...(extra ? [{ kind: "write" as const, path: extra, content: "after", expected: { absent: true as const } }] : [])],
    postconditions: evidence }, context);
}
