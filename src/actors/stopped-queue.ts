import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { syncDirectoryChain } from "../core/atomic-write.js";
import type { FabricActorQueueCounts, FabricActorStoppedQueue } from "./types.js";

export const STOP_ARCHIVE_NAME = /^[0-9TZ]+-[0-9a-f]{12}\.jsonl$/;
export const STOP_RECORDS_NAME = "moved-to.jsonl";
export type StoppedQueueItem = { kind: "in-flight" | "queued" | "overflow" | "parked" | "settled"; item: Record<string, unknown> };
export type StoppedQueueEntry<DeadLetter = unknown> = StoppedQueueItem | { kind: "dead-letter"; entry?: DeadLetter; raw?: string };
export type StoppedQueueLine<DeadLetter = unknown> = StoppedQueueEntry<DeadLetter> |
  { format: 1; kind: "header"; actorId: string; actorName: string; rootId: string; stoppedAt: number; counts: FabricActorQueueCounts };
export type StopRecord = { format: 1; kind: "MOVED-TO"; archive: string; sha256: string; actorId: string; actorName: string; rootId: string;
  project?: string; stoppedAt: number; counts: FabricActorQueueCounts };

/** Live and offline stop emit the same archive and replay authority record. */
export function prepareStoppedQueue(directory: string, actor: { id: string; name: string; rootId: string; project?: string },
  stoppedAt: number, entries: readonly StoppedQueueEntry[]) {
  const counts: FabricActorQueueCounts = { queued: 0, parked: 0, overflow: 0, deadLetter: 0, inFlight: 0, settled: 0 };
  for (const { kind } of entries) counts[kind === "dead-letter" ? "deadLetter" : kind === "in-flight" ? "inFlight" : kind]++;
  const header = { format: 1 as const, kind: "header" as const, actorId: actor.id, actorName: actor.name, rootId: actor.rootId, stoppedAt, counts };
  const text = [header, ...entries].map(line => `${JSON.stringify(line)}\n`).join("");
  const sha256 = createHash("sha256").update(text).digest("hex");
  const archive = path.join(directory, `${new Date(stoppedAt).toISOString().replace(/[-:.]/g, "")}-${sha256.slice(0, 12)}.jsonl`);
  const stoppedQueue: FabricActorStoppedQueue = { archive, sha256, counts };
  const record: StopRecord = { ...header, kind: "MOVED-TO", archive, sha256, ...(actor.project !== undefined ? { project: actor.project } : {}) };
  return { directory, stoppedQueue, record, text };
}

export function commitStoppedQueue({ directory, stoppedQueue, record, text }: ReturnType<typeof prepareStoppedQueue>): void {
  fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
  const fd = fs.openSync(stoppedQueue.archive, "wx", 0o600); // never overwrite an earlier archive
  try { fs.writeFileSync(fd, text); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  const records = fs.openSync(path.join(directory, STOP_RECORDS_NAME), fs.constants.O_APPEND | fs.constants.O_WRONLY |
    fs.constants.O_CREAT | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK, 0o600);
  try { fs.writeSync(records, `${JSON.stringify(record)}\n`); fs.fsyncSync(records); } finally { fs.closeSync(records); }
  syncDirectoryChain(directory);
}
