import fs from "node:fs";
import { detachedPreview } from "../core/preview.js";
import path from "node:path";
import { mkdirPrivate } from "../storage/private-dir.js";
import type {
  AgentRunRecord,
  AgentRunRouteMetadata,
  AgentUsage,
  AgentWorkerOptions,
} from "../agents/types.js";
import { actorNameClass } from "../guards/sender-headers.js";
import { lineageAttribution, readAgentLineage } from "../agents/child-env.js";
import { shortTmpdirName } from "../agents/short-tmpdir.js";

const MAX_RUN_ERROR_CHARS = 20_000;
const MAX_RUN_TEXT_CHARS = 100_000;

export const emptyUsage = (): AgentUsage => ({
  input: 0,
  output: 0,
  cacheRead: 0,
  cacheWrite: 0,
  cost: 0,
});

/** Shared by host receipts and worker status writes. No task or instruction text is accepted. */
export const createRunRouteMetadata = (
  facts: Pick<AgentWorkerOptions, "runner" | "transport" | "actorId" | "actorName" | "routeClass" | "routeClassSource" | "protected"> & { handoff?: boolean },
): AgentRunRouteMetadata => {
  const protection = typeof facts.protected === "boolean" ? { protected: facts.protected } : {};
  if (typeof facts.routeClass === "string") {
    return { routeClass: facts.routeClass, routeClassSource: facts.routeClassSource ?? "explicit", ...protection };
  }
  let routeClass: string;
  if (facts.actorId || facts.actorName) {
    routeClass = `actor:${actorNameClass(facts.actorName ?? "")}`;
  } else {
    routeClass = facts.handoff ? "handoff" : `task:${facts.runner}:${facts.transport}`;
  }
  return { routeClass, routeClassSource: "derived", ...protection };
};

// Keep the plain-Node worker boundary self-contained (see renameWithRetry).
const workerProcessIdentity = (): Pick<AgentRunRecord, "sessionId" | "processStartTime"> => {
  const identity: Pick<AgentRunRecord, "sessionId" | "processStartTime"> = { sessionId: String(process.pid) };
  if (process.platform === "linux") {
    try {
      const stat = fs.readFileSync(`/proc/${process.pid}/stat`, "utf8");
      const started = stat.slice(stat.lastIndexOf(")") + 2).trim().split(/\s+/)[19];
      if (started) identity.processStartTime = started;
    } catch { /* Missing birth identity is not proof of absence; retain the PID. */ }
  }
  return identity;
};

export const createRunningRecord = (
  options: AgentWorkerOptions,
  task: string,
  thinking: AgentRunRecord["thinking"],
  startedAt: number,
): AgentRunRecord => ({
  ...createRunRouteMetadata(options),
  ...lineageAttribution(readAgentLineage(options.lineage ?? "")),
  id: options.id,
  name: options.name,
  ...(options.spawner ? { spawner: options.spawner } : {}),
  task,
  ...(options.promptSha256 ? { promptSha256: options.promptSha256 } : {}),
  ...(options.promptBytes !== undefined ? { promptBytes: options.promptBytes } : {}),
  ...(options.promptPath ? { promptPath: options.promptPath } : {}),
  ...(options.inputSha256 ? { inputSha256: options.inputSha256 } : {}),
  ...(options.inputBytes !== undefined ? { inputBytes: options.inputBytes } : {}),
  status: "running",
  runner: options.runner,
  ...(options.mainAgentId ? { mainAgentId: options.mainAgentId } : {}),
  ...(options.fabricSessionId ? { fabricSessionId: options.fabricSessionId } : {}),
  ...(options.kernel ? { kernel: options.kernel } : {}),
  transport: options.transport,
  ...(options.fabricRelease ? { fabricRelease: options.fabricRelease } : {}),
  // The publisher must save its own identity before any terminal publication;
  // the manager's enriched in-memory result is not a persistent exit receipt.
  ...(options.transport === "process" ? workerProcessIdentity() : {}),
  cwd: options.cwd,
  ...(options.model ? { model: options.model, requestedModel: options.model } : {}),
  ...(options.modelReason !== undefined ? { modelReason: options.modelReason } : {}),
  ...(options.modelPolicyWarnings?.length ? { warnings: [...options.modelPolicyWarnings] } : {}),
  ...(options.modelPolicy ? { modelPolicy: options.modelPolicy } : {}),
  ...(thinking ? { thinking } : {}),
  ...(options.actorId ? { actorId: options.actorId } : {}),
  ...(options.actorName ? { actorName: options.actorName } : {}),
  ...(options.capabilityRequirements
    ? { capabilityRequirements: [...options.capabilityRequirements] }
    : {}),
  ...(options.capabilityDigest ? { capabilityDigest: options.capabilityDigest } : {}),
  // smarty-dev#15878: this run's own short TMPDIR outside the run directory is recorded so cleanup can find it; no
  // other --tmpdir (pi-fabric#1554 P3-8).
  ...(options.tmpdir && path.basename(options.tmpdir) === shortTmpdirName(options.id) &&
    path.relative(path.dirname(options.statusFile), options.tmpdir).startsWith("..")
    ? { temporaryDirectory: options.tmpdir } : {}),
  startedAt,
  updatedAt: startedAt,
  turns: options.carryOver?.turns ?? 0,
  ...(options.runner === "pi" ? { inferenceStarted: false } : {}),
  toolCalls: options.carryOver?.toolCalls ?? 0,
  text: "",
  usage: options.carryOver?.usage ?? emptyUsage(),
  logFile: options.logFile,
  ...(options.branch ? { branch: options.branch } : {}),
  ...(options.worktree ? { worktree: options.worktree } : {}),
});

export const writeRunRecord = (filePath: string, record: AgentRunRecord): void => {
  // smarty-dev#9016: 0700 under any umask; the run root (the record's run directory's parent) is the Fabric anchor.
  mkdirPrivate(path.dirname(filePath), path.dirname(path.dirname(filePath)));
  const temporaryPath = `${filePath}.${process.pid}.tmp`;
  fs.writeFileSync(temporaryPath, JSON.stringify(record, null, 2), {
    encoding: "utf8",
    mode: 0o600,
  });
  renameWithRetry(temporaryPath, filePath);
};

// Windows transiently rejects rename() with EPERM/EACCES/EEXIST/EBUSY while
// an antivirus scan or sibling reader probes the destination file —
// milliseconds of contention, not policy. Retry a bounded linear backoff
// before surfacing.
//
// Self-contained on purpose: this module is dynamically imported by the
// spawned worker through plain Node with worker.ts switching the import
// extension, so it must not depend on ../core/atomic-write.js. Keep the shared
// implementation for the host side and this copy for the worker boundary.
const RETRYABLE_RENAME_CODES = new Set(["EPERM", "EACCES", "EEXIST", "EBUSY"]);

const syncSleep = (ms: number): void => {
  try {
    const buffer = new Int32Array(new SharedArrayBuffer(4));
    Atomics.wait(buffer, 0, 0, ms);
  } catch {
    // Atomics.wait unavailable: retry immediately — correct, just busier.
  }
};

const renameWithRetry = (source: string, target: string): void => {
  for (let attempt = 1; ; attempt++) {
    try {
      fs.renameSync(source, target);
      return;
    } catch (error) {
      const code =
        typeof error === "object" && error !== null && "code" in error
          ? String((error as { code?: unknown }).code)
          : undefined;
      if (attempt >= 8 || code === undefined || !RETRYABLE_RENAME_CODES.has(code)) {
        throw error;
      }
      syncSleep(25 * attempt);
    }
  }
};

export const updateRunRecord = (filePath: string, record: AgentRunRecord): void => {
  record.updatedAt = Date.now();
  writeRunRecord(filePath, record);
};

export const writeCrashRunRecord = (
  filePath: string,
  record: AgentRunRecord,
  error: unknown,
  // pi-fabric#1034 round 7: the worker's live receipt, so a crash keeps pending calls marked truncated.
  writeReceipt?: AgentRunRecord["writeReceipt"],
): void => {
  const reason = error instanceof Error ? error.message : String(error);
  const crashed: AgentRunRecord = {
    ...record,
    ...(writeReceipt ? { writeReceipt } : {}),
    status: "failed",
    error: detachedPreview(`Worker crashed before reporting a result: ${reason}`, MAX_RUN_ERROR_CHARS),
    finishedAt: Date.now(),
    updatedAt: Date.now(),
  };
  delete crashed.currentTool;
  writeRunRecord(filePath, crashed);
};

const numberField = (value: unknown): number => (typeof value === "number" ? value : 0);

export const applyUsage = (
  record: AgentRunRecord,
  message: Record<string, unknown>,
): void => {
  const usage = message.usage;
  if (typeof usage !== "object" || usage === null) return;
  const values = usage as Record<string, unknown>;
  record.usage.input += numberField(values.input);
  record.usage.output += numberField(values.output);
  record.usage.cacheRead += numberField(values.cacheRead);
  record.usage.cacheWrite += numberField(values.cacheWrite);
  const cost = values.cost;
  if (typeof cost === "number") record.usage.cost += cost;
  if (typeof cost === "object" && cost !== null) {
    record.usage.cost += numberField((cost as Record<string, unknown>).total);
  }
};

// ponytail: Pi 0.87 raises its own window refusal as a plain Error with no code: compaction
// assertContextFitsWindow ("Context exceeds window: estimated N input tokens, window W. Compact or
// reduce input before retrying.") and AgentSession's compaction stop ("Context exceeds window:
// Compaction failed|aborted before the next assistant turn"). pi-agent-core handleRunFailure turns it
// into an assistant message with stopReason error/aborted and EMPTY_USAGE. Only that whole message,
// on that structured shape, is Pi's refusal; provider text quoting the phrase never matches.
const PI_WINDOW_REFUSAL = /^Context exceeds window: (?:estimated \d+ input tokens, window \d+(?:\. Compact or reduce input before retrying\.)?|Compaction (?:failed|aborted) before the next assistant turn)$/;

/** smarty-dev#3238: whether an assistant message is Pi's own context-window refusal (see above). */
export const piWindowRefusal = (message: Record<string, unknown>): boolean => {
  if (message.role !== "assistant" || (message.stopReason !== "error" && message.stopReason !== "aborted")) return false;
  if (typeof message.errorMessage !== "string" || !PI_WINDOW_REFUSAL.test(message.errorMessage)) return false;
  const usage = message.usage;
  if (usage === undefined) return true;
  if (typeof usage !== "object" || usage === null || Array.isArray(usage)) return false;
  const values = usage as Record<string, unknown>;
  // No request was sent: a provider reply that quotes the phrase carries its own usage.
  return numberField(values.input) === 0 && numberField(values.output) === 0 &&
    numberField(values.cacheRead) === 0 && numberField(values.cacheWrite) === 0;
};

/** Pi's calculateContextTokens: the context one assistant turn occupied (smarty-dev#3238). */
export const assistantContextTokens = (message: Record<string, unknown>): number => {
  const usage = message.usage;
  if (typeof usage !== "object" || usage === null || Array.isArray(usage)) return 0;
  const values = usage as Record<string, unknown>;
  const total = numberField(values.totalTokens);
  return total > 0 ? total
    : numberField(values.input) + numberField(values.output) + numberField(values.cacheRead) + numberField(values.cacheWrite);
};

/**
 * Extract the per-message token delta a Pi assistant `message_end` contributed.
 * Unlike `applyUsage`, which mutates the run record, this returns the delta so
 * the worker can attribute a single event without re-deriving it from a
 * post-hoc cumulative diff. Cost is reported in the runner's own total units.
 */
export const extractUsageDelta = (
  message: Record<string, unknown>,
): { input: number; output: number; cacheRead: number; cacheWrite: number; cost: number } | undefined => {
  const usage = message.usage;
  if (typeof usage !== "object" || usage === null || Array.isArray(usage)) return undefined;
  const values = usage as Record<string, unknown>;
  const cost = values.cost;
  return {
    input: numberField(values.input),
    output: numberField(values.output),
    cacheRead: numberField(values.cacheRead),
    cacheWrite: numberField(values.cacheWrite),
    cost:
      typeof cost === "number"
        ? cost
        : typeof cost === "object" && cost !== null
          ? numberField((cost as Record<string, unknown>).total)
          : 0,
  };
};

export const latestRunText = (text: string): string =>
  Array.from(text).slice(-MAX_RUN_TEXT_CHARS).join("");
