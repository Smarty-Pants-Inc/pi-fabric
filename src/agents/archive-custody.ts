import fs from "node:fs";
import path from "node:path";
import { readPhysicalHostIdentity, syncDirectoryChain, writeJsonAtomic } from "../core/atomic-write.js";
import { ownedStat } from "../storage/scratch.js";
import type { AgentRunResult, AgentRunStopCaller, AgentRunStopIntent } from "./types.js";
import type { CompletionRecipient } from "./completion-journal.js";

export const ARCHIVE_PENDING_FILE = "archive-pending.json";
export const ACTOR_RUN_ARCHIVE_PENDING_FILE = "actor-run-archive-pending.json";
export interface ActorWorkerStopProof {
  pid: number;
  startTime: string;
  status: "completed" | "failed" | "timed_out" | "stopped";
}
interface ActorRunArchiveCustody {
  format: 1;
  runId: string;
  actorId: string;
  sessionFile: string;
  nativeExit?: ActorWorkerStopProof & { scope: "execution"; machineId: string; bootId: string };
}

/** Existing actor-log custody, never a worker status/primary-exit receipt. */
export const readActorRunArchiveCustody = (directory: string, runId: string, actorId: string, sessionFile: string): ActorRunArchiveCustody | undefined => {
  try {
    const file = path.join(directory, ACTOR_RUN_ARCHIVE_PENDING_FILE);
    const stat = ownedStat(file);
    if (!ownedStat(directory)?.isDirectory() || !stat?.isFile() || stat.size > 4096) return undefined;
    const marker = JSON.parse(fs.readFileSync(file, "utf8"));
    if (marker?.format !== 1 || marker.runId !== runId || marker.actorId !== actorId || marker.sessionFile !== sessionFile) return undefined;
    return marker;
  } catch { return undefined; }
};

export const readActorWorkerStopProof = (directory: string, runId: string, actorId: string, sessionFile: string): ActorWorkerStopProof | undefined => {
  const exit = readActorRunArchiveCustody(directory, runId, actorId, sessionFile)?.nativeExit;
  const host = readPhysicalHostIdentity();
  if (!exit || !host || exit.scope !== "execution" || exit.machineId !== host.machineId || exit.bootId !== host.bootId ||
      !Number.isSafeInteger(exit.pid) || exit.pid <= 1 || exit.pid === process.pid ||
      typeof exit.startTime !== "string" || !/^\d+$/.test(exit.startTime) ||
      !["completed", "failed", "timed_out", "stopped"].includes(exit.status)) return undefined;
  return { pid: exit.pid, startTime: exit.startTime, status: exit.status };
};

/** Caller must own and have joined the exact whole execution; identity alone grants nothing. */
export const persistActorWorkerStopProof = (directory: string, runId: string, actorId: string, sessionFile: string, proof: ActorWorkerStopProof): boolean => {
  const marker = readActorRunArchiveCustody(directory, runId, actorId, sessionFile);
  const host = readPhysicalHostIdentity();
  if (!marker || !host || !Number.isSafeInteger(proof.pid) || proof.pid <= 1 || proof.pid === process.pid ||
      typeof proof.startTime !== "string" || !/^\d+$/.test(proof.startTime) || !["completed", "failed", "timed_out", "stopped"].includes(proof.status)) return false;
  writeJsonAtomic(path.join(directory, ACTOR_RUN_ARCHIVE_PENDING_FILE), {
    format: 1, runId, actorId, sessionFile, nativeExit: { ...proof, scope: "execution", ...host },
  }, { durable: true });
  return true;
};
export interface PendingRunArchive {
  format: 1;
  kind: "settlement" | "shutdown";
  result: AgentRunResult;
  actorSessionFile?: string;
  notify?: boolean;
  recipient?: CompletionRecipient;
  actorOnly?: boolean;
  routePending?: boolean;
}
type ArchiveCustodyRecord = { format: number; awaitingResult?: boolean; ownerPid?: number; stopIntent?: AgentRunStopIntent; pending?: Partial<Record<PendingRunArchive["kind"], PendingRunArchive>> } & Partial<PendingRunArchive>;
const read = (directory: string): ArchiveCustodyRecord => {
  try { return JSON.parse(fs.readFileSync(path.join(directory, ARCHIVE_PENDING_FILE), "utf8")); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return { format: 1 }; throw error; }
};
const isRunStopReason = (reason: unknown): reason is AgentRunStopIntent["reason"] =>
  reason === "explicit" || reason === "deadline" || reason === "teardown";

/** Persist manager stop intent in the existing durable archive-custody receipt. */
export const persistRunStopIntent = (directory: string, reason: AgentRunStopIntent["reason"], recoveryRecord?: Record<string, unknown>, caller?: AgentRunStopCaller): void => {
  const record = read(directory);
  const previous = record.stopIntent;
  if (reason === "teardown" && (previous?.reason === "explicit" || previous?.reason === "deadline")) return;
  const promotesTeardown = previous?.reason === "teardown" && reason !== "teardown";
  const prior = promotesTeardown ? undefined : previous;
  const by = prior?.by ?? caller?.by;
  const stopPath = prior?.path ?? caller?.path;
  // Promotion changes attribution, not the captured execution identity.
  const recovery = promotesTeardown
    ? previous.recoveryRecord ?? recoveryRecord
    : recoveryRecord ?? previous?.recoveryRecord;
  writeJsonAtomic(path.join(directory, ARCHIVE_PENDING_FILE), { ...record, stopIntent: {
    reason: prior?.reason ?? reason,
    requestedAt: prior?.requestedAt ?? Date.now(),
    ...(by ? { by } : {}),
    ...(stopPath ? { path: stopPath } : {}),
    ...(recovery ? { recoveryRecord: recovery } : {}),
  } }, { durable: true });
};

/** Direct durable custody only; malformed receipts refuse, never fall back to worker status. */
export const readDurableRunStopIntent = (directory: string): ArchiveCustodyRecord["stopIntent"] => {
  const record = read(directory);
  if (!record || typeof record !== "object" || Array.isArray(record) || record.format !== 1) throw new Error("Unknown archive custody format");
  const intent = record.stopIntent;
  if (intent !== undefined && (!intent || typeof intent !== "object" || Array.isArray(intent) ||
      !isRunStopReason(intent.reason) ||
      typeof intent.requestedAt !== "number" || !Number.isFinite(intent.requestedAt))) throw new Error("Malformed durable run stop intent");
  return intent;
};

export const readRunStopIntent = (directory: string, statusRecord?: Record<string, unknown>): ArchiveCustodyRecord["stopIntent"] => {
  const fromReceipt = read(directory).stopIntent;
  if (fromReceipt) return fromReceipt;
  const record = statusRecord ?? (() => {
    try { return JSON.parse(fs.readFileSync(path.join(directory, "status.json"), "utf8")) as Record<string, unknown>; }
    catch { return undefined; }
  })();
  const intent = record?.stopIntent;
  if (!intent || typeof intent !== "object" || Array.isArray(intent)) return undefined;
  const value = intent as Record<string, unknown>;
  if (!isRunStopReason(value.reason) || typeof value.requestedAt !== "number") return undefined;
  const by = value.by && typeof value.by === "object" && !Array.isArray(value.by)
    ? value.by as Record<string, unknown> : undefined;
  const caller = by && typeof by.id === "string" && by.id.length > 0 &&
    (by.kind === "main" || by.kind === "agent" || by.kind === "actor")
    ? { kind: by.kind, id: by.id } as AgentRunStopIntent["by"] : undefined;
  const stopPath = typeof value.path === "string" && ["agents.stop", "actors.stop", "actors.remove", "session-reset", "residency-teardown", "deadline"].includes(value.path)
    ? value.path as NonNullable<AgentRunStopIntent["path"]> : undefined;
  return { reason: value.reason, requestedAt: value.requestedAt,
    ...(caller ? { by: caller } : {}), ...(stopPath ? { path: stopPath } : {}),
    ...(value.recoveryRecord && typeof value.recoveryRecord === "object" && !Array.isArray(value.recoveryRecord)
      ? { recoveryRecord: value.recoveryRecord as Record<string, unknown> } : {}),
  };
};

/** Clear only after a terminal status has been durably published. */
export const clearRunStopIntent = (directory: string): void => {
  const record = read(directory);
  if (!record.stopIntent) return;
  const rest = { ...record };
  delete rest.stopIntent;
  if (rest.pending || rest.result || rest.awaitingResult) writeJsonAtomic(path.join(directory, ARCHIVE_PENDING_FILE), rest, { durable: true });
  else { fs.rmSync(path.join(directory, ARCHIVE_PENDING_FILE), { force: true }); syncDirectoryChain(directory); }
};
export const parsePendingRunArchives = (text: string): PendingRunArchive[] => archives(JSON.parse(text));
export const readPendingRunArchives = (directory: string): PendingRunArchive[] => archives(read(directory));
const archives = (record: ReturnType<typeof read>): PendingRunArchive[] => {
  if (record.format !== 1) throw new Error("Unknown archive custody format");
  return record.pending ? Object.values(record.pending) : record.result ? [record as PendingRunArchive] : [];
};
/** Independent sinks cannot discharge each other's full-source obligations. */
export const stageRunArchive = (directory: string, archive: PendingRunArchive): void => {
  const record = read(directory);
  const pending = Object.fromEntries(readPendingRunArchives(directory).map(value => [value.kind, value]));
  pending[archive.kind] = archive;
  writeJsonAtomic(path.join(directory, ARCHIVE_PENDING_FILE), { format: 1, pending, ...(record.stopIntent ? { stopIntent: record.stopIntent } : {}) }, { durable: true });
};
/** Only a successful exact-result archive discharges that sink's source obligation. */
export const commitRunArchive = (directory: string, kind: PendingRunArchive["kind"] = "settlement"): void => {
  const pending = Object.fromEntries(readPendingRunArchives(directory).filter(value => value.kind !== kind).map(value => [value.kind, value]));
  const stopIntent = read(directory).stopIntent;
  if (Object.keys(pending).length || stopIntent) writeJsonAtomic(path.join(directory, ARCHIVE_PENDING_FILE), { format: 1, ...(Object.keys(pending).length ? { pending } : {}), ...(stopIntent ? { stopIntent } : {}) }, { durable: true });
  else { fs.rmSync(path.join(directory, ARCHIVE_PENDING_FILE), { force: true }); syncDirectoryChain(directory); }
};
