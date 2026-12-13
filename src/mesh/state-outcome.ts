import type { MeshIdentity, MeshStore } from "./store.js";

/** Private journal evidence, bound to a stream incarnation and the whole encoded CAS operation. */
export interface MeshPublishReceipt {
  stream: string;
  created: string;
  epoch: number;
  seq: number;
  digest: string;
}

export type MeshPublishResolution = "applied" | "not-applied" | "unknown";

/** NOT a refusal. Callers must not retry, compensate, or report that this write did not happen. */
export const MESH_STATE_OUTCOME_UNKNOWN = "FABRIC_MESH_STATE_NATS_OUTCOME_UNKNOWN";
export const isMeshStateOutcomeUnknown = (error: unknown): boolean =>
  (error as { code?: unknown } | null)?.code === MESH_STATE_OUTCOME_UNKNOWN;

/** Background checkpoints express desired state, not a command. A later flush must not allocate a second
 * version for an already stored checkpoint. Compare inside prepare so even an in-flight first copy winning
 * the CAS before the flush forces a fresh comparison. Never treat a failed write itself as successful. */
export const saveMeshCheckpoint = async (mesh: MeshStore, key: string, value: unknown, identity: MeshIdentity): Promise<void> => {
  if (mesh.stateBackend !== "nats") {
    await mesh.put({ key, value, identity });
    return;
  }
  const text = JSON.stringify(value);
  await mesh.writeBatch({ identity, ops: [], prepare: view => {
    const current = view.get(key);
    if (current && current.updatedBy.id === identity.id && JSON.stringify(current.value) === text) return [];
    return [{ kind: "put", key, value }];
  } });
};
