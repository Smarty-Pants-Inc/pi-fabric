/**
 * VENDORED COPY of the deployed release's state.json decode rule, for the cutover moved-marker tests
 * (pi-fabric#627 review round 3). Source: pi-fabric 04930dfd8b13043e96774384bef4796d2a526eae,
 * src/mesh/store.ts lines 192-195 (errorCode) and 248-336 (isMeshStateFile, recoverConcatenatedState,
 * emptyState, readState). The logic is unchanged; local identifiers and comments are reworded, and only
 * the MeshStateFile type is reduced to the fields used.
 * Do NOT update this file to follow src/: it stands for an OLD binary that ignores backend fields.
 *
 * The deployed write rule (store.ts 1749-1756 #readStateForWrite, used by put 1951, delete 2020,
 * writeBatch 2065 and the tombstone compaction inside them) reads with recoverDamage=false and
 * commits only a decoded envelope; `legacyPut` below reproduces that under the mesh .lock.
 */
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { readFileRetrying } from "../../src/core/atomic-write.js";
import { MeshLock } from "../../src/mesh/mesh-lock.js";

interface MeshStateEntry { key: string; value: unknown; version: number; updatedAt: number; updatedBy: unknown }
interface MeshStateFile {
  format: 1 | 2;
  revisionFormat?: 2;
  entries: Record<string, MeshStateEntry>;
  versions?: Record<string, number>;
  tombstoneOrder?: string[];
  highWater?: number;
  readGeneration?: string;
}

// ---- logic of 04930dfd src/mesh/store.ts, identifiers reworded ----
const fsErrorCode = (error: unknown): string | undefined =>
  error instanceof Error && "code" in error && typeof error.code === "string"
    ? error.code
    : undefined;

const isStateEnvelope = (value: unknown): value is MeshStateFile => {
  if (
    typeof value !== "object" ||
    value === null ||
    Array.isArray(value) ||
    ((value as { format?: unknown }).format !== 1 && (value as { format?: unknown }).format !== 2)
  ) {
    return false;
  }
  const entryMap = (value as { entries?: unknown }).entries;
  return typeof entryMap === "object" && entryMap !== null && !Array.isArray(entryMap);
};

const recoverJoinedSnapshots = (rawText: string): MeshStateFile | undefined => {
  const found: MeshStateFile[] = [];
  let docCount = 0;
  let start = -1;
  let nesting = 0;
  let quoted = false;
  let skipNext = false;

  for (let pos = 0; pos < rawText.length; pos += 1) {
    const ch = rawText[pos]!;
    if (start < 0) {
      if (/\s/.test(ch)) continue;
      if (ch !== "{") return undefined;
      start = pos;
      nesting = 1;
      continue;
    }
    if (quoted) {
      if (skipNext) skipNext = false;
      else if (ch === "\\") skipNext = true;
      else if (ch === '"') quoted = false;
      continue;
    }
    if (ch === '"') quoted = true;
    else if (ch === "{") nesting += 1;
    else if (ch === "}") {
      nesting -= 1;
      if (nesting !== 0) continue;
      try {
        const decoded: unknown = JSON.parse(rawText.slice(start, pos + 1));
        docCount += 1;
        if (isStateEnvelope(decoded)) found.push(decoded);
      } catch {
        return undefined;
      }
      start = -1;
    }
  }

  return start < 0 && docCount > 1 ? found.at(-1) : undefined;
};

const blankState = (): MeshStateFile => ({ format: 1, revisionFormat: 2, entries: {}, highWater: 0 });

const decodeState = (
  file: string, maxBytes: number, recoverDamage = true, onDecoded?: (rawText: string) => void,
): MeshStateFile => {
  let rawText: string;
  try {
    const stat = fs.statSync(file);
    if (stat.size > maxBytes) throw new Error(`state exceeds ${maxBytes} bytes`);
    if (stat.size === 0 && recoverDamage) return blankState();
    rawText = readFileRetrying(file);            // lock-free reads can race a replace on Windows
  } catch (error) {
    if (fsErrorCode(error) === "ENOENT") return blankState();
    const reason = error instanceof Error ? error.message : String(error);
    throw new Error(`Failed to read Fabric mesh state: ${reason}`);
  }
  if (!rawText.trim() && recoverDamage) return blankState();
  try {
    const decoded: unknown = JSON.parse(rawText);
    if (isStateEnvelope(decoded)) {
      onDecoded?.(rawText);
      return decoded;
    }
    throw new Error("invalid state format");
  } catch (error) {
    // A failed parse must never reset the allocation clock: read-only startup
    // may tolerate damage, while a mutation needs a repaired snapshot first.
    const salvaged = recoverJoinedSnapshots(rawText);
    if (salvaged) return salvaged;
    if (recoverDamage === false) throw new Error("Failed to read Fabric mesh state: invalid state format");
    // Leave the damaged bytes in place so the clock cannot restart from zero.
    return blankState();
  }
};
// ---- end of the vendored decode rule ----

export { decodeState as legacyReadState };

/**
 * One legacy put: the deployed rule (strict read under .lock, then an atomic replace). Throws
 * exactly where the deployed write path throws, before anything is written.
 */
export const legacyPut = async (root: string, key: string, value: unknown, onAcquired?: () => void): Promise<void> => {
  const statePath = path.join(root, "state.json");
  const lock = new MeshLock(root, { lockTimeoutMs: 30_000 }, () => undefined);
  await lock.withLock(() => {
    onAcquired?.();
    const state = decodeState(statePath, 32 * 1024 * 1024, false);
    const version = (state.highWater ?? 0) + 1;
    state.entries[key] = { key, value, version, updatedAt: Date.now(), updatedBy: { id: "legacy", name: "legacy", kind: "agent" } };
    state.versions = { ...state.versions, [key]: version };
    state.highWater = version;
    state.format = 1;
    state.revisionFormat = 2;
    const temporary = `${statePath}.${process.pid}.${randomUUID()}.legacy.tmp`;
    fs.writeFileSync(temporary, JSON.stringify({ ...state, readGeneration: randomUUID() }));
    fs.renameSync(temporary, statePath);
  }, 30_000, "other");
};
