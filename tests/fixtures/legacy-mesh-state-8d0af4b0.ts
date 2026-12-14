/**
 * VENDORED COPY of an installed release's state.json read rule, for the NATS moved-marker fence (pi-fabric#917
 * security P1). Source: pi-fabric 8d0af4b07 (main, 2026-10-11): src/mesh/state-file.ts lines 135-229
 * (isMeshStateFile, recoverConcatenatedState, emptyState, readState) and src/mesh/backend-fence.ts lines 108-113
 * (isMeshStateMovedMarker), logic unchanged, local identifiers and comments reworded. Only the imports, the reduced types and `meshStateMovedError` (same
 * message, a plain Error) are local. Do NOT update this file to follow src/: it stands for an OLD binary.
 */
import fs from "node:fs";
import { readFileRetrying } from "../../src/core/atomic-write.js";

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
interface MeshStateMovedMarker { format: "sqlite"; movedTo: "state.db"; backend: "sqlite"; epoch: number; at: string }
const STATE_DB = "state.db";
const fsErrorCode = (error: unknown): string | undefined => (error as NodeJS.ErrnoException | undefined)?.code;
const meshStateMovedError = (file: string, marker: MeshStateMovedMarker): Error =>
  new Error(`Fabric mesh state.json was moved to state.db (backend=sqlite at epoch ${marker.epoch}, ${marker.at}): `
    + `${file} is not state; this release must run in sqlite mode`);

// ---- logic of 8d0af4b0 src/mesh/backend-fence.ts ----
const isMeshStateMovedMarker = (value: unknown): value is MeshStateMovedMarker => {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const fields = value as Record<string, unknown>;
  return fields.format === "sqlite" && fields.movedTo === STATE_DB && fields.backend === "sqlite"
    && typeof fields.epoch === "number" && Number.isSafeInteger(fields.epoch) && fields.epoch >= 1;
};

// ---- logic of 8d0af4b0 src/mesh/state-file.ts, identifiers reworded ----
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
  let moved: MeshStateMovedMarker | undefined;
  try {
    const decoded: unknown = JSON.parse(rawText);
    if (isStateEnvelope(decoded)) {
      onDecoded?.(rawText);
      return decoded;
    }
    if (!isMeshStateMovedMarker(decoded)) throw new Error("invalid state format");
    moved = decoded;
  } catch (error) {
    // A failed parse must never reset the allocation clock: read-only startup
    // may tolerate damage, while a mutation needs a repaired snapshot first.
    const salvaged = recoverJoinedSnapshots(rawText);
    if (salvaged) return salvaged;
    if (recoverDamage === false) throw new Error("Failed to read Fabric mesh state: invalid state format");
    // Leave the damaged bytes in place so the clock cannot restart from zero.
    return blankState();
  }
  // pi-fabric#627 review round 3: the cutover's moved marker (backend-fence.ts) is never state, damage
  // or an empty mesh, for strict and tolerant reads alike. This file-mode store fails closed: a write
  // is refused before anything is staged, and a reader never reports a false absence.
  throw meshStateMovedError(file, moved);
};

/** The old binary's read: `recoverDamage` true is its tolerant path (readers), false its strict path (writers). */
export { decodeState as legacyReadState8d0af4b0 };
