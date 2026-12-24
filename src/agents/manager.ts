import { childProcessEnvironment } from "../core/atomic-write.js";
import { diagnostics } from "../core/diagnostics.js";
import { alphaModeEnabled } from "../guards/alpha-mode.js";
import { detachedPreview } from "../core/preview.js";
import { copyFabricPrincipal, copyFabricProvenance, type FabricPrincipal, type FabricTurnProvenance } from "../fabric-provenance.js";
import { createHash, randomUUID } from "node:crypto";
import { taskReturnAddressArguments, type TaskReturnAddress } from "./task-return-address.js";
import type { SpawnRouterAdmission } from "./spawn-router.js";
import { AgentWaitBoundError, describeWaitBound } from "./wait-bound.js";
import { admitModelException, appendOpusPolicyLog, FabricModelExceptionDeniedError, isClaudeModel, type ModelExceptionEntry } from "./model-policy-log.js";
import type { ModelClassAdmission } from "./model-class-policy.js";
import { normalizeAgentRequires } from "./input-validation.js";
import { AgentInputError, normalizeAgentCapabilityTokens } from "../host-compatibility.js";
import {
  childThinkingBounds,
  clampThinkingToBounds,
  serializeThinkingBounds,
  type FabricThinkingBounds,
  type FabricThinking,
  isFabricThinking,
} from "../thinking.js";
import type { FabricKernel } from "../runtime/kernel.js";
import fs from "node:fs";
import { spawn } from "node:child_process";
import os from "node:os";
import { fabricDataRoot } from "../storage/temp-root.js";
import path from "node:path";
import { allocateShortTmpdir, BASH_GUARD_TMPDIR_BYTES, ownedShortTmpdir, recordedShortTmpdir, shortTmpdirCandidates, type ShortTmpdirSource } from "./short-tmpdir.js";
import { mkdirPrivate } from "../storage/private-dir.js";
import { fileURLToPath } from "node:url";
import { assertFabricModelAllowed, FabricModelDeniedError } from "../core/model-policy.js";
import { readChildToolAllowlist } from "../core/child-tool-allowlist.js";
import { readFileRetrying, renameAtomic, syncDirectoryChain, trackTemporary, writeJsonAtomic } from "../core/atomic-write.js";
import { discardWorkerCompletion, type CompletionRecipient } from "./completion-journal.js";
import { processStartTime } from "../residency/process-identity.js";
import { FABRIC_ACTOR_SELF_ENV, normalizeFabricActorActivationIdentity, type FabricActorActivationIdentity } from "../actors/activation-identity.js";
import { countUnknownEnodevStarts, enodevDelivered, enodevUnresolvedRuns, noteEnodevDelivered, peekEnodevRun, settleEnodevRun,
  settleGoneEnodevLaunch, settleLostEnodevRun, ownedProcess, provenGoneEnodevLaunch, goneEnodevOutcome, savedEnodevAnswer, recoverDurableActorStop, type OwnedProcess } from "./enodev-recovery.js";
import {
  DEFAULT_FABRIC_CONFIG,
  MAX_AGENT_TIMEOUT_MS,
  MIN_AGENT_TIMEOUT_MS,
  MIN_AGENT_SHORTENING_TIMEOUT_MS,
  type FabricAgentRunner,
  type FabricAgentConfig,
  type FabricAgentTransport,
  type FabricMeshConfig,
  type FabricRetentionConfig,
  type FabricPythonRuntime,
} from "../config.js";
import {
  discoverClaudeModels,
  mapClaudeTools,
  normalizeClaudeModel,
  type ClaudeModelInfo,
} from "./claude-cli.js";
import { mapVedaTools, normalizeVedaModel } from "./veda-cli.js";
import {
  BUILT_IN_RUNNER_IDS,
  isFabricRunnerId,
  requireAgentRunner,
  getAgentRunner,
  type FabricHostedRunner,
  type FabricRunnerAdapter,
  type FabricRunnerLaunchContext,
} from "./runner-registry.js";
import {
  HOSTED_STATE_FILE,
  HostedRun,
  readHostedRunState,
  type HostedRunHooks,
} from "./hosted-run.js";
import { resolvePiBinary } from "./pi-binary.js";
import {
  inheritedSessionPinsFromEnv,
  serializeInheritedSessionPins,
  type InheritedSessionPin,
} from "./session-pins.js";
import { tokenUsagePayloadFromValue } from "../lifecycle/types.js";
import type { FabricTokenUsagePayload } from "../lifecycle/types.js";
import { AgentAdmission, assertAgentTask, beginAgentSettlement, createAgentLifecycle, finishAgentSettlement, terminalAgentStatuses, type AgentLifecycleState } from "./lifecycle.js";
import { removeTree } from "./rm.js";
import { ARCHIVE_PENDING_FILE, ACTOR_RUN_ARCHIVE_PENDING_FILE, stageRunArchive, commitRunArchive, readPendingRunArchives, parsePendingRunArchives, persistRunStopIntent, readRunStopIntent, readDurableRunStopIntent, clearRunStopIntent, readActorRunArchiveCustody, readActorWorkerStopProof, persistActorWorkerStopProof, type ActorWorkerStopProof, type PendingRunArchive } from "./archive-custody.js";
import { ActorChildCompletionStore } from "../actors/child-completions.js";
import { HerdrTransport } from "./transports/herdr-transport.js";
import { LocaltermTransport } from "./transports/localterm-transport.js";
import { ProcessTransport, fabricWorkerProvenance } from "./transports/process-transport.js";
import { scriptSpawnArgs } from "./transports/process-utils.js";
import { ScreenTransport } from "./transports/screen-transport.js";
import { TmuxTransport } from "./transports/tmux-transport.js";
import type { SandboxTransportDependencies } from "../transport/sandbox/types.js";
import type { FabricParticipantSource } from "../topology/types.js";
import { resolveAgentSpawner } from "./spawner.js";
import { writeRunIdentity } from "./run-identity.js";
import { senderAgent, senderHeaderValue } from "../guards/sender-headers.js";
import { PlacementAdmissionError, makePlacementIntent, awaitPlacementAdmission, placementBindingMatches } from "../placement/spawn.js";
import type { PlacementOutcome } from "../placement/client.js";
import type { PlacementTerminalRecord, PlacementTerminalState } from "../placement/terminal.js";
import type {
  AgentSpawner,
  AgentRunStopCaller,
  AgentRunStopIntent,
  AgentRunStopPath,
  AgentChildQuestionRequest,
  AgentChildQuestionResponse,
  FabricBudgetSummary,
  FabricSteeringMode,
  FabricAgentLog,
  AgentHandleInfo,
  AgentPresenceInfo,
  AgentRunCarryOver,
  AgentRunRecord,
  AgentRunRequest,
  AgentRunResult,
  AgentSteerEntry,
  AgentSteerResult,
  AgentTransportAdapter,
  AgentTransportHandle,
  AgentTransportLaunch,
  FabricWorkerProvenance,
  AgentPlacementAdmission,
  AgentUsage,
} from "./types.js";
import { FOLLOW_UP_RUNNING_TASK_MESSAGE, type AgentAdmissionAlarm, type AgentFollowUpAlarm, type AgentFollowUpDelivery } from "./types.js";
import { followUpFile, followUpState, settleFollowUp, releaseFollowUpPayload } from "./follow-up-delivery.js";
import { createRunRouteMetadata } from "../worker/run-record.js";
import { readFinalAnswerReceipt, type FinalAnswerReceipt } from "../worker/terminal-answer.js";
import { FabricTargetTerminalError, type AgentTerminalNotice, type AgentUndeliveredMessage } from "./terminal-target.js";
import { TerminalNoticeOutbox, readTerminalAdmission, terminalControlRefusalProven, terminalSenderMatches } from "./terminal-notices.js";
import type { AgentRunRouteMetadata } from "./types.js";
import { WorktreeManager, retainCleanupRoot, prepareCleanupContainers, type PreparedCleanupContainers, type AgentWorktreeResult, type CleanupRootCustody, type CleanupCustodyDeferredStatus } from "./worktree-manager.js";
import { writeForkSession, writeHandoffSession } from "./handoff.js";
import {
  AgentWriteRootOverlapError,
  assertDefaultTaskWriteRoots,
  checkWritableRootDirectories,
  checkWritePolicyRequest,
  childMeshTransportEnvironment,
  readAgentLineage,
  readCallerWorkItem,
  lineageAttribution,
  readWritePolicy,
  requestsWritePolicy,
  resolveChildWritePolicy,
  type FabricAgentLineage,
  type FabricWritePolicy,
} from "./child-env.js";
import { parseWorkItem, runAttribution, type RunAttribution } from "./work-item.js";
import { launchScope, normalizeScope } from "../scope.js";
import type { FabricCompactionBudget } from "../compaction/hook.js";
import {
  activeBudgetState,
  appendBudgetLedger,
  clearOwnedBudgetEnv,
  initBudgetLedger,
  readBudgetLedger,
  readBudgetLedgerDetailed,
} from "./budget-ledger.js";
import type { BudgetLedgerDetail } from "./budget-ledger.js";
import type { BudgetLedgerState } from "./budget-ledger.js";
import { readJsonlPage } from "../log-tail.js";
import { ownedStat, processAlive } from "../storage/scratch.js";
import {
  canRemoveManagedRunRoot,
  canRemoveTerminalRun,
  isSettledTerminalRun,
  hasUnresolvedWorker,
  runTreeExitVeto,
  runTreeRemovalVeto,
  runTreeResourceVeto,
  markUnresolvedWorker,
  heartbeatRunRoot,
  markRunRootActive,
  markRunRootClosed,
  claimTempRunSweep,
  removeEmptyRunRoot,
  type TempRunSweepRequest,
} from "../storage/retention.js";
import { retentionV2Enabled } from "../storage/retention-platform.js";
import { boundedRunTree, RetentionReferenceScan } from "../storage/reference-scan.js";
import { resolveSessionExportDir, sessionExportFileFor } from "./session-export.js";

const removeManagedRunRoot = async (root: string, managed: boolean): Promise<void> => {
  const deadline = Date.now() + (managed || process.platform === "win32" ? 2_000 : 250);
  let emptyChecked = false;
  while (true) {
    try {
      if (!emptyChecked) {
        const entries = fs.readdirSync(root);
        if (!entries.every((name) => name === ".fabric-owner.json")) return;
        if (entries.includes(".fabric-owner.json")) fs.unlinkSync(path.join(root, ".fabric-owner.json"));
        emptyChecked = true;
      }
      // rmdir itself protects contents appearing after the initial empty check.
      fs.rmdirSync(root);
      return;
    } catch (error) {
      const code = (error as NodeJS.ErrnoException | undefined)?.code;
      if ((code !== "EBUSY" && code !== "EPERM" && (managed || code !== "ENOTEMPTY")) || Date.now() >= deadline) return;
      await new Promise((resolve) => setTimeout(resolve, Math.min(managed ? 50 : 25, deadline - Date.now())));
    }
  }
};
import { effectiveAgentNice, parseAgentNice } from "./priority.js";
import { assertMainInboxOpen } from "../main-drain/gate.js";
import {
  isFabricLifecycleEventType,
  type FabricLifecycleEventType,
  type FabricLifecyclePublishRequest,
} from "../lifecycle/types.js";
import {
  AGENT_RESUME_MAX_ATTEMPTS,
  AGENT_RESUME_RETRY_BASE_DELAY_MS,
  AGENT_STARTUP_MAX_ATTEMPTS,
  AGENT_STARTUP_RETRY_BASE_DELAY_MS,
  AGENT_STATUS_POLL_INTERVAL_MS,
} from "./constants.js";
const NESTED_SNAPSHOT_POLL_MS = 500;
const TRANSPORT_EXIT_GRACE_MS = 1_000;
const STOP_REASON_BY_PATH: Record<AgentRunStopPath, AgentRunStopIntent["reason"]> = {
  "agents.stop": "explicit",
  "actors.stop": "explicit",
  "actors.remove": "explicit",
  "session-reset": "teardown",
  "residency-teardown": "teardown",
  deadline: "deadline",
};
/** smarty-dev#9855: a standing held-permit alarm repeats this often. */
const ADMISSION_REALARM_MS = 6 * 60 * 60 * 1_000;
/** pi-fabric#939 round 4: a failed recovered-answer save retries after 1, 2, 4, 8 and 16 s (5 tries). */
const RECOVERY_RETRY_MAX = 5;
const RECOVERY_RETRY_BASE_MS = 1_000;
/** The first call runs `release`; later calls do nothing (a permit is released at most once). */
const once = (release: () => void): (() => void) => {
  let done = false;
  return () => { if (!done) { done = true; release(); } };
};
// The transport launch keeps this callback for the worker's lifetime. Build it at
// module scope so it captures only these audit fields, never run()'s lexical
// Context (request.task and every other launch-time value).
const writePolicyDispositionAudit = (
  logFile: string, id: string, runner: string, writePolicy: FabricWritePolicy | undefined,
): ((disposition: "local" | "remote") => void) => {
  let logged = false;
  return (disposition) => {
    if (logged) return;
    logged = true;
    const local = disposition === "local";
    const policy = local ? writePolicy : undefined;
    const warning = local
      ? "Shell writes are unconfined by the task write policy (native bash/powershell and nested pi.bash); any Fabric Landlock settings are independent and may grant wider roots."
      : "Remote one-shot placement cannot forward task write roots or scratch yet; remote task remains unrestricted.";
    fs.appendFileSync(logFile, JSON.stringify({ type: local ? "write_policy.default" : "write_policy.remote_unconfined",
      ts: Date.now(), id, runner, ...(policy ? { policy } : {}), warning,
    }) + "\n", { mode: 0o600 });
  };
};
// These adapters conflate CLI/socket errors with absent sessions and have no
// checked exit receipt. Scope-cut release/collection rather than trust false.
const uncheckedExternalExit = (transport: Pick<AgentTransportHandle, "kind">): boolean =>
  transport.kind === "tmux" || transport.kind === "screen";
// agents.childQuestionTimeoutMs default: routed child dialogs cancel after 10 minutes.
const DEFAULT_CHILD_QUESTION_TIMEOUT_MS = 600_000;
const MAX_NAME_LENGTH = 60;
const MAX_UI_TEXT_CHARS = 16_000;
const MAX_UI_ERROR_CHARS = 8_000;
const MAX_UI_VALUE_CHARS = 64_000;
const MAX_RETAINED_UI_RUNS = 240;
// Split the payload budget between internal snapshots and the public UI-list cache.
const MAX_RETAINED_UI_BYTES = 2 * 1024 * 1024;
const MAX_RETAINED_UI_SNAPSHOT_BYTES = MAX_RETAINED_UI_BYTES / 2;
const MAX_RETAINED_RUN_HANDLES = 1_000;
const MAX_PREVIOUS_RUN_BYTES = 2 * 1024 * 1024;
const PRIVATE_FILE_FINGERPRINT_BYTES = 256;
// Manager-owned immutable terminal outcome; worker status can still be rewritten
// during native close, after host schema validation has already settled the task.
const MANAGER_RESULT_FILE = "manager-result.json";
const MANAGER_NESTED_FILE = "manager-nested.json";
const MAX_LOG_SUMMARY_CHARS = 7_000;
const MAX_LOG_DETAIL_CHARS = 900;
const RETENTION_SWEEP_INTERVAL_MS = 15 * 60 * 1_000;
const clearChildActorSelfEnvironment = (environment: NodeJS.ProcessEnv): NodeJS.ProcessEnv => {
  const child = { ...environment };
  delete child[FABRIC_ACTOR_SELF_ENV];
  return child;
};

const childEnvironmentForLaunch = (
  meshEnvironment: ((environment: NodeJS.ProcessEnv) => NodeJS.ProcessEnv) | undefined,
  actorSelf: FabricActorActivationIdentity | undefined,
): ((environment: NodeJS.ProcessEnv) => NodeJS.ProcessEnv) => {
  if (!meshEnvironment && !actorSelf) return clearChildActorSelfEnvironment;
  // Keep this callback out of the launch frame: transports may retain it while
  // owning the worker, so it must not close over the full AgentRunRequest/task.
  return (environment) => {
    const child = { ...(meshEnvironment?.(environment) ?? environment) };
    delete child[FABRIC_ACTOR_SELF_ENV];
    if (actorSelf) child[FABRIC_ACTOR_SELF_ENV] = JSON.stringify(actorSelf);
    return child;
  };
};

type AgentPromptMetadata = {
  promptSha256: string;
  promptBytes: number;
  promptPath: string;
  inputSha256: string;
  inputBytes: number;
};

const promptMetadata = (task: string, promptPath: string): AgentPromptMetadata => {
  const bytes = Buffer.from(task, "utf8");
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  return {
    promptSha256: sha256,
    promptBytes: bytes.byteLength,
    promptPath,
    inputSha256: sha256,
    inputBytes: bytes.byteLength,
  };
};

/** The physical filesystem host, captured once at import: production never changes
 * process.platform, while tests may mock it after load. Windows has no POSIX mode bits
 * and no directory fsync. */
const NATIVE_WINDOWS_FILESYSTEM = process.platform === "win32";

/** Constant-sized proof of one manager-origin private publication. */
interface PrivateFileFingerprint {
  dev: number;
  ino: number;
  size: number;
  mtimeMs: number;
  ctimeMs: number;
  sha256: string;
}

const fingerprintFromStat = (stat: fs.Stats, sha256: string): PrivateFileFingerprint => ({
  dev: stat.dev,
  ino: stat.ino,
  size: stat.size,
  mtimeMs: stat.mtimeMs,
  ctimeMs: stat.ctimeMs,
  sha256,
});

/** Write private task/provenance bytes without ever following a planted link. */
const writePrivateFileAtomic = (filePath: string, bytes: Uint8Array): PrivateFileFingerprint => {
  const temporary = `${filePath}.${process.pid}.${randomUUID()}.tmp`;
  const releaseTemporary = trackTemporary(temporary);
  const noFollow = fs.constants.O_NOFOLLOW ?? 0;
  let fd: number | undefined;
  try {
    fd = fs.openSync(temporary, fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_EXCL | noFollow, 0o600);
    for (let offset = 0; offset < bytes.byteLength;) {
      const written = fs.writeSync(fd, bytes, offset, bytes.byteLength - offset);
      if (written <= 0) throw new Error(`Could not write ${filePath}`);
      offset += written;
    }
    fs.fsyncSync(fd);
    // The digest is fixed from manager-origin bytes BEFORE rename. Keep the
    // descriptor through rename so ctime is pinned from the original inode even
    // on filesystems where rename changes it; a worker replacement cannot alter
    // this descriptor's identity or stats.
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    renameAtomic(temporary, filePath);
    const fingerprint = fingerprintFromStat(fs.fstatSync(fd), sha256);
    if (!NATIVE_WINDOWS_FILESYSTEM) syncDirectoryChain(path.dirname(filePath));
    fs.closeSync(fd);
    fd = undefined;
    return fingerprint;
  } finally {
    if (fd !== undefined) fs.closeSync(fd);
    try { fs.rmSync(temporary, { force: true }); } catch { /* The committed file is already authoritative. */ }
    releaseTemporary();
  }
};

const writePrivateJsonAtomic = (filePath: string, value: unknown): PrivateFileFingerprint => {
  const serialized = JSON.stringify(value, null, 2);
  if (serialized === undefined) throw new Error(`Could not serialize ${filePath}`);
  return writePrivateFileAtomic(filePath, Buffer.from(serialized, "utf8"));
};

/** Host-only provenance: public model fields never confer an implicit/default exemption. */
export interface AgentModelSelection {
  modelSource?: "explicit" | "default" | "inherited" | "route";
  /**
   * Host-only (#16357): the exception lane this host captured from the SAME bound root at actor
   * creation. Used only when that root's fresh record is unavailable; never a caller value.
   */
  persistedLane?: AgentExceptionLane | undefined;
}

/** basename(root Main cwd) as read from the bound ROOT record, with the root it was read from. */
export interface AgentExceptionLane {
  rootId: string;
  lane: string;
}

/** A persisted lane is exactly one non-empty path segment captured from one named root. */
export function validAgentExceptionLane(value: unknown): value is AgentExceptionLane {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const { rootId, lane } = value as Record<string, unknown>;
  return typeof rootId === "string" && rootId.length > 0 && rootId.length <= 512 &&
    typeof lane === "string" && lane.length > 0 && lane.length <= 255 && lane !== "." && lane !== ".." &&
    !lane.includes("/") && !lane.includes("\\") && !lane.includes("\0");
}

/** #16357: an admitted lane, the root it belongs to, and where it came from (audit lane_source). */
export interface AgentAdmittedExceptionLane extends AgentExceptionLane {
  /** `root`: the bound root's fresh record; `persisted`: the actor's stored copy, while that root's record was not fresh. */
  source: "root" | "persisted";
}

/**
 * #16357: the longest the bound ROOT may go unseen while an actor's stored lane still stands in for
 * its record. Beyond it (or once the root is proven ended) an exception admission that would otherwise
 * pass refuses terminally with `root-ended`; an explicit actor reset is the way back.
 */
export const EXCEPTION_LANE_FALLBACK_MAX_AGE_MS = 30 * 60_000;

/**
 * #16357: the bound ROOT record's last-seen age from the host's participant directory, for the
 * stored-lane fallback only. 0: a live record. A finite age: the record is present and its owner
 * host's lease lapsed that long ago. Infinity: positive proof the root ended (a clean lineage close).
 * undefined: unknown (no record visible without proof of closure, a write-stalled directory, a
 * directory that reports no lapse age, or a lookup error); unknown never stands in and never parks.
 */
export function rootRecordLastSeenMs(
  participants: Pick<FabricParticipantSource, "get"> & Partial<Pick<FabricParticipantSource, "lastKnown" | "lineageAlive" | "writeStalled">>,
  rootId: string,
  now = Date.now(),
): number | undefined {
  const live = participants.get(rootId, now, { fresh: true });
  if (live?.kind === "root" && live.id === rootId) return 0;
  // A clean, root-owned lineage close proves the end whatever a mirror or stale record still says.
  if (participants.lineageAlive?.(rootId, now) === false) return Number.POSITIVE_INFINITY;
  // A stalled mesh writer stops every lease renewing: a lapse then proves nothing about the root.
  if (participants.writeStalled?.(now)) return undefined;
  const known = participants.lastKnown?.(rootId, now);
  if (!known || known.participant.kind !== "root" || known.participant.id !== rootId) return undefined;
  // Infinity here means "owner host gone or replaced" (and NATS reports no age at all): not measurable.
  return Number.isFinite(known.lapsedMs) && known.lapsedMs >= 0 ? known.lapsedMs : undefined;
}

/** An error's class for a lane-unresolved denial: never its message, paths or secrets (#16331). */
const laneLookupErrorClass = (error: unknown): string => {
  const name = error instanceof Error ? error.name : typeof error;
  const code = (error as { code?: unknown } | null | undefined)?.code;
  const safeName = /^[A-Za-z_$][\w$]{0,63}$/.test(name) ? name : "Error";
  return typeof code === "string" && /^[A-Z][A-Z0-9_]{0,31}$/.test(code) ? `${safeName} ${code}` : safeName;
};
export interface AgentModelAdmission {
  model?: string | undefined;
  thinking?: FabricThinking | undefined;
  fallback: boolean;
  originalModel?: string | undefined;
  /** Canonical exception ref approved by this admission, never reparsed for audit. */
  approvedRef?: string | undefined;
  /** Immutable complete grant approved for this launch, never reread for audit. */
  approvedGrant?: Readonly<ModelExceptionEntry> | undefined;
  /** #16357: the lane that admitted approvedGrant and its source (audit lane_source, actor backfill). */
  approvedLane?: Readonly<AgentAdmittedExceptionLane> | undefined;
}

export const effectiveAgentTimeoutMs = (
  configuredTimeoutMs: number,
  requestedTimeoutMs?: number,
  actorBound = false,
): number => {
  const configured = Math.max(
    MIN_AGENT_TIMEOUT_MS,
    Math.min(Math.floor(configuredTimeoutMs), MAX_AGENT_TIMEOUT_MS),
  );
  if (requestedTimeoutMs === undefined || !Number.isFinite(requestedTimeoutMs)) {
    return configured;
  }
  // ponytail: preserve b4408352's protection from model-chosen tiny budgets,
  // while allowing deliberate lane/audit timeboxes of at least five minutes.
  // Persisted actor overrides remain extension-only, even if the default rises.
  if (requestedTimeoutMs < configured && (actorBound || requestedTimeoutMs < MIN_AGENT_SHORTENING_TIMEOUT_MS)) return configured;
  return Math.max(
    MIN_AGENT_TIMEOUT_MS,
    Math.min(Math.floor(requestedTimeoutMs), MAX_AGENT_TIMEOUT_MS),
  );
};

const ignoredTimeoutNote = (configured: number, requested?: number): AgentRunRecord["timeoutNote"] => {
  if (requested === undefined || !Number.isFinite(requested) || requested >= MIN_AGENT_SHORTENING_TIMEOUT_MS) return undefined;
  const effective = effectiveAgentTimeoutMs(configured, requested);
  return requested < effective ? { code: "AGENT_TIMEOUT_BELOW_SHORTENING_FLOOR", requestedTimeoutMs: requested,
    effectiveTimeoutMs: effective, minimumTimeoutMs: MIN_AGENT_SHORTENING_TIMEOUT_MS } : undefined;
};

/** Host-only native custody identity. NATS control handlers pass their commandId here;
 * retries must keep the same key and immutable input. File mode ignores it. */
export interface AgentTaskControlAdmission {
  idempotencyKey: string;
}

/** Presence owns KV create/get reconciliation and deferred, once-only CAS cleanup. */
export interface AgentTaskPresence {
  publishBeforeLaunch(record: AgentRunRecord): Promise<void>;
  withdraw(id: string): Promise<void>;
}

/** A presence failure is always pre-worker, even if the KV write was uncertain. */
class AgentTaskPresenceError extends Error {
  readonly launchOutcome = "unlaunched";
  readonly code = "FABRIC_AGENT_TASK_PRESENCE_FAILED";
  constructor(cause: unknown) {
    super(`Task presence admission failed: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
  }
}

/** Host-only actor setup budget. Starts after admission and ends before transport launch. */
export interface AgentLaunchPreparationOptions {
  timeoutMs: number;
  onPreparing?: () => void;
  /** The actor's lane persisted at creation (#16357); admission falls back to it only for its own root. */
  exceptionLane?: AgentExceptionLane | undefined;
}

export class AgentLaunchPreparationTimeoutError extends Error {
  /** This deadline races model/auth only, never transport launch or worker execution. */
  readonly launchOutcome = "unlaunched";
  readonly code = "FABRIC_AGENT_LAUNCH_PREPARATION_TIMEOUT";
  constructor(readonly timeoutMs: number) {
    super(`Agent launch preparation (model/auth) timed out after ${timeoutMs} ms`);
    this.name = "AgentLaunchPreparationTimeoutError";
  }
}

/** Creation-time refusal; frozen actor launches retain their admitted backend. */
export class FabricPythonRuntimePolicyError extends Error {
  readonly code = "FABRIC_PYTHON_RUNTIME_POLICY";
  constructor() {
    super('Actor pythonRuntime: "cpython" requests native execution, which configured executor.pythonRuntime: "monty" does not allow. Choose "monty" or explicitly configure executor.pythonRuntime: "cpython".');
    this.name = "FabricPythonRuntimePolicyError";
  }
}

interface AgentParticipantGuidanceRequest {
  model?: string;
  runner: FabricAgentRunner;
}

type AgentParticipantGuidanceResolver = (
  request: AgentParticipantGuidanceRequest,
) => string | undefined;

/** Resolve and validate a one-shot agent's filesystem execution directory. */
export const resolveAgentCwd = (parentCwd: string, requestedCwd?: string): string => {
  if (requestedCwd === undefined) return parentCwd;
  const requested = requestedCwd;
  if (typeof requested !== "string" || requested.trim().length === 0) {
    throw new Error(`Invalid Fabric agent cwd ${JSON.stringify(requested)}: path must not be empty`);
  }
  const candidate = path.isAbsolute(requested)
    ? requested
    : path.resolve(parentCwd, requested);
  try {
    const canonical = fs.realpathSync(candidate);
    fs.accessSync(canonical, fs.constants.R_OK | fs.constants.X_OK);
    if (!fs.statSync(canonical).isDirectory()) {
      throw new Error("path is not a directory");
    }
    return canonical;
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    const missing = (error as NodeJS.ErrnoException).code === "ENOENT";
    throw new Error(
      `Invalid Fabric agent cwd ${JSON.stringify(requested)}: ${reason}` +
        (missing ? ". The cwd does not exist; if another tool call in the same message creates it, call spawn in the next message" : ""),
      { cause: error },
    );
  }
};

const AGENT_CWD_SETTLE_MS = 3_000;
const AGENT_WORKTREE_SETTLE_MS = 30_000;

interface TaskCustodyIndex {
  dev?: number;
  ino?: number;
  offset: number;
  /** Only ids/digests, never message payloads. Dropped at run settlement. */
  entries: Map<string, string>;
}
const taskCustodyDigest = (entry: AgentSteerEntry): string => {
  const { ts: _time, ...body } = entry;
  return createHash("sha256").update(JSON.stringify(body)).digest("hex");
};

/** NATS B2 custody: finish the bytes AND fdatasync before reporting admission.
 * Never truncate on failure: a worker may already have observed a complete line.
 * A keyed retry re-syncs the same line instead of appending a second delivery. */
const writeTaskCustody = (file: string, content: string, append: boolean, messageId: string,
  index?: TaskCustodyIndex): void => {
  const fd = fs.openSync(file, fs.constants.O_RDWR | fs.constants.O_CREAT |
    (append ? fs.constants.O_APPEND : 0) | (fs.constants.O_NOFOLLOW ?? 0), 0o600);
  try {
    let present = false;
    let expectedDigest: string | undefined;
    if (append) {
      const stat = fs.fstatSync(fd);
      index ??= { offset: 0, entries: new Map() };
      if (index.dev !== stat.dev || index.ino !== stat.ino || stat.size < index.offset) {
        index.dev = stat.dev; index.ino = stat.ino; index.offset = 0; index.entries.clear();
      }
      // All native writers append. Read only the new suffix, including bytes
      // from a failed sync or a UI response, rather than rescan a growing journal
      // on every admission. A new owner/index reconstructs from the actual file.
      const bytes = Buffer.alloc(stat.size - index.offset);
      for (let offset = 0; offset < bytes.length;) {
        const read = fs.readSync(fd, bytes, offset, bytes.length - offset, index.offset + offset);
        if (read <= 0) throw new Error("Task custody journal changed during admission");
        offset += read;
      }
      const suffix = bytes.toString("utf8");
      // An incomplete write is uncertain, not permission to append/replay it.
      // Refuse all subsequent admissions until the native journal is reconciled.
      if (suffix && !suffix.endsWith("\n")) throw new Error("Task custody journal has an incomplete admission");
      for (const line of suffix.split("\n")) {
        if (!line) continue;
        const item = JSON.parse(line) as AgentSteerEntry;
        const digest = taskCustodyDigest(item);
        const previous = index.entries.get(item.id);
        if (previous !== undefined && previous !== digest) throw new Error("Task custody journal contains conflicting identities");
        index.entries.set(item.id, digest);
      }
      index.offset = stat.size;
      expectedDigest = taskCustodyDigest(JSON.parse(content) as AgentSteerEntry);
      const previous = index.entries.get(messageId);
      if (previous !== undefined) {
        if (previous !== expectedDigest) {
          throw Object.assign(new Error("Task custody identity reused with different input"), { code: "FABRIC_CONTROL_ID_CONFLICT" });
        }
        present = true;
      }
    } else {
      const existing = fs.readFileSync(fd, "utf8");
      if (existing) {
        if (existing !== content) throw new Error("Task follow-up admission already has different bytes");
        present = true;
      }
    }
    if (!present) {
      const bytes = Buffer.from(content, "utf8");
      for (let offset = 0; offset < bytes.length;) {
        const written = fs.writeSync(fd, bytes, offset, bytes.length - offset);
        if (written <= 0) throw new Error("Task custody write made no progress");
        offset += written;
      }
      // Remember complete bytes even when the following sync fails: retry must
      // sync those same bytes, never append another delivery with the same id.
      if (append && index && expectedDigest !== undefined) {
        index.entries.set(messageId, expectedDigest);
        index.offset += bytes.length;
      }
    }
    fs.fdatasyncSync(fd);
    // fdatasync protects the inode; first creation also needs its name durable.
    if (!NATIVE_WINDOWS_FILESYSTEM) syncDirectoryChain(path.dirname(file));
  } catch (cause) {
    throw Object.assign(new Error(`Task custody not confirmed for ${messageId}: ${cause instanceof Error ? cause.message : String(cause)}`, { cause }), {
      code: (cause as { code?: string } | undefined)?.code === "FABRIC_CONTROL_ID_CONFLICT"
        ? "FABRIC_CONTROL_ID_CONFLICT" : "FABRIC_TASK_CUSTODY_UNCERTAIN",
      messageId,
    });
  } finally { fs.closeSync(fd); }
};

const readText = (file: string): string | undefined => {
  try {
    return fs.readFileSync(file, "utf8");
  } catch {
    return undefined;
  }
};

/**
 * True while `git worktree add` is still creating the linked worktree `dir`. Git writes
 * `<gitdir>/locked` ("initializing") before it creates `dir`, holds `<gitdir>/index.lock`
 * during the checkout, and removes the lock when it finishes; a failed add removes `dir`.
 * Only git's own add-time reason counts: a `git worktree lock` with no reason (an empty file)
 * or another reason is a finished worktree. git writes "initializing" before W exists, so a
 * half-written lock is never seen beside W/.git.
 * ponytail: a localized git writes a translated reason; index.lock still covers its checkout.
 */
const gitWorktreeInitializing = (dir: string): boolean => {
  const dotGit = readText(path.join(dir, ".git"));
  const match = dotGit?.match(/^gitdir:\s*(.+?)\s*$/m);
  if (!match) return false;
  const gitdir = path.resolve(dir, match[1]!);
  if (fs.existsSync(path.join(gitdir, "index.lock"))) return true;
  return readText(path.join(gitdir, "locked"))?.trim() === "initializing";
};

const isEmptyDirectory = (dir: string): boolean => {
  try {
    return fs.readdirSync(dir).length === 0;
  } catch {
    return false;
  }
};

/**
 * resolveAgentCwd, but it waits for a sibling tool call that is still creating the cwd.
 * ponytail: Pi runs the tool calls of one message in parallel, so `git worktree add W` and a
 * spawn with cwd W race (smarty-dev#1668). A missing cwd is re-checked for up to
 * AGENT_CWD_SETTLE_MS. A linked worktree whose checkout is still running is awaited for up to
 * AGENT_WORKTREE_SETTLE_MS, so the agent never starts on a partial tree; a failed add removes
 * the directory and the spawn fails. A plain directory spawns as soon as it exists.
 */
export const awaitAgentCwd = async (
  parentCwd: string,
  requestedCwd?: string,
  signal?: AbortSignal,
): Promise<string> => {
  const started = Date.now();
  let appeared = false;
  for (let wait = 50; ; wait = Math.min(wait * 2, 500)) {
    let resolved: string | undefined;
    try {
      resolved = resolveAgentCwd(parentCwd, requestedCwd);
    } catch (error) {
      const cause = (error as Error).cause as NodeJS.ErrnoException | undefined;
      if (cause?.code !== "ENOENT" || signal?.aborted || Date.now() + wait > started + AGENT_CWD_SETTLE_MS) {
        throw error;
      }
      appeared = true;
    }
    if (resolved !== undefined) {
      // Git creates W and writes W/.git a moment apart: an empty directory that just appeared
      // gets one more look before it counts as a plain directory.
      const pending = gitWorktreeInitializing(resolved) || (appeared && isEmptyDirectory(resolved));
      if (!pending) return resolved;
      appeared = false;
      if (signal?.aborted || Date.now() + wait > started + AGENT_WORKTREE_SETTLE_MS) {
        throw new Error(
          `Invalid Fabric agent cwd ${JSON.stringify(requestedCwd)}: a git worktree is still being created there` +
            "; call spawn after the git worktree add finishes",
        );
      }
    }
    await new Promise((resolve) => setTimeout(resolve, wait));
  }
};
/** pi-fabric#939 rounds 4-5: a held run's bounded save retry and its one owner alarm (managed or queued). */
interface RecoveryRetry {
  recoveryTimer?: NodeJS.Timeout;
  recoveryRetries?: number;
  recoveryAlarmed?: boolean;
}

/** Public observation failure is not a terminal result or execution-exit proof. */
interface AgentResultObservation {
  failure?: Error;
  listeners: Set<{ resolve(result: AgentRunResult): void; reject(error: unknown): void }>;
}

interface ManagedAgent extends AgentLifecycleState<AgentRunResult> {
  observation?: AgentResultObservation;
  timeoutNote?: AgentRunRecord["timeoutNote"];
  runRoute: AgentRunRouteMetadata;
  /** smarty-dev#9855: the admission permit a lost-contact process run holds until it is proven gone (once-only). */
  heldPermit?: () => void;
  /** Actual once-only RUN admission, independent of result and execution/tree custody. */
  admissionRelease?: () => void;
  /** pi-fabric#939: the worker pid and birth this manager recorded at launch; the only proof source for release. */
  ownProcess?: OwnedProcess;
  /** Monotonic host proof bound to this exact actor transport, never a status-file identity. */
  workerGone?: AgentTransportHandle;
  /** Whole-execution close/tree join, separate from primary-gone recovery's executionExited. */
  actorExecutionExit?: AgentTransportHandle;
  /** Exact host request binding for the existing actor-log custody marker. */
  actorSessionFile?: string;
  /** pi-fabric#939 round 2: its saved answer was delivered to the spawner after an unconfirmed exit (once). */
  recoveredAnswer?: boolean;
  /** Round 3: that delivery's save succeeded; only its completed mark is left. */
  recoveredSaved?: boolean;
  /** Round 4: the bounded save retry (one one-shot timer) and its one owner alarm. */
  recoveryTimer?: NodeJS.Timeout;
  recoveryRetries?: number;
  recoveryAlarmed?: boolean;
  id: string;
  name: string;
  task: string;
  promptSha256?: string;
  promptBytes?: number;
  promptPath?: string;
  inputSha256?: string;
  inputBytes?: number;
  promptRetentionDropped?: boolean;
  promptRetentionMismatch?: boolean;
  /** Conservative activation lineage: foreign/UNKNOWN admitted input clears it forever. */
  outputPrincipal: FabricPrincipal | undefined;
  /** Host-only activation persistence fence, invoked before conflicting input is admitted. */
  onOutputPrincipalDowngrade: (() => void) | undefined;
  runner: FabricAgentRunner;
  /** Capability facts frozen at launch; a later unregister does not change them. */
  runnerAdapter: FabricRunnerAdapter;
  /** Adapter-owned run: never relaunched or re-prompted by Fabric. */
  hosted?: HostedRun;
  kernel?: FabricKernel;
  recursive: boolean;
  residency: "session" | "durable";
  cwd: string;
  statusFile: string;
  lifecycleFile: string;
  lifecycleOffset: number;
  lifecycleRemainder: Buffer;
  runDirectory: string;
  /** smarty-dev#15878: the short private TMPDIR outside runDirectory; removed after the run tree. */
  temporaryDirectory?: string;
  transport: AgentTransportHandle;
  adapter: AgentTransportAdapter;
  launch: AgentTransportLaunch;
  startupAttempts: number;
  /** Mid-run resumes already spent on this run (see AGENT_RESUME_MAX_ATTEMPTS). */
  resumeAttempts: number;
  /** Set by an explicit stop — tool, dashboard, or session shutdown. A requested
   *  stop is terminal and must never be resumed behind the operator's back. */
  stopRequested: boolean;
  /** Set only by explicit `#stop()` calls, not by lifecycle teardown or a monitor deadline. */
  explicitStopRequested?: boolean;
  finalAnswer?: FinalAnswerReceipt;
  /** Full immutable validated answer/outcome, demand-loaded during finishing and after settlement. */
  settledResultFile?: string;
  /** Constant-sized proof of the manager-origin result publication. */
  resultFingerprint?: PrivateFileFingerprint;
  /** Status of the associated validated final-answer outcome after its full copy is evicted. */
  finalAnswerStatus?: AgentRunResult["status"];
  /** Bounded scalar facts of the published outcome, read only after close collected its file. */
  settledSummary?: SettledSummary;
  /** Set only after a manager-owned close collection removed the validated result file (no-follow absence). */
  resultCollected?: boolean;
  finalAnswerCompletion?: Promise<void>;
  terminalNoticeSeen?: Set<string>;
  taskCustodyIndex?: TaskCustodyIndex;
  /** Process teardown is an ownership obligation, even after logical settlement. */
  processStop?: Promise<void>;
  processStopPending?: boolean;
  /** Primary loss captured before the first stop, never populated by stop's own teardown. */
  workerGoneBeforeStop?: AgentTransportHandle;
  /** Host-proven actor loss is terminal input custody, even before its drain resumes. */
  actorRunLost?: true;
  /** Actor queue custody must commit before a synthetic loss becomes observable. */
  onActorRunLost?: (() => boolean) | undefined;
  /** One fallback join of the exact current actor execution; never a replacement launch. */
  actorReconcile?: Promise<AgentRunResult | undefined>;
  /** Windows settlement retains native admission until captured close and any stop join. */
  nativeReleasePending?: Promise<void>;
  /** Native-close settlement owns RUN release until joined or host-reconciled. */
  nativeAdmissionFenced?: boolean;
  /** Exact captured join rejected or exhausted its close/stop bound; fresh host proof may release RUN only. */
  nativeAdmissionReconcile?: AgentTransportHandle;
  /**
   * Its owner gave it up (a stopped or removed actor): nobody wants its result, so a worker that
   * dies is not relaunched and the run ends failed (smarty-dev#2184 item 8b). A caller that only
   * stopped waiting does not set this: its detached run is still resumed (review on pi-fabric#160).
   */
  abandoned?: boolean;
  /** Monotonic progress maxima seen for this run across attempts. The worker's
   *  own terminal record keeps its counters, but a host-synthesized stop or
   *  transport-death record resets them to zero, so recovery reads this. */
  observedProgress: { turns: number; toolCalls: number; usage: AgentUsage };
  // The dead-transport failure we are retrying past; preferred over a bare
  // timed_out verdict if the run deadline lands mid-retry.
  lastRetriedTransportFailure?: AgentRunResult;
  /** Set when a relaunch failed; the run settles with it, not the attempt it replaced. */
  relaunchFailure?: AgentRunRecord;
  /** A failed status-trace rename must not let terminal publication overwrite its still-live raw file. */
  statusTraceRenameFailed?: boolean;
  /** A retry launch owns custody until its exact replacement handle is installed. */
  relaunchPending?: Promise<boolean>;
  /** Terminal results do not discharge execution custody or admission permits. */
  executionExited?: boolean;
  /** Placement terminal receipt is best-effort and scheduled at most once after proven exit. */
  placementTerminalScheduled?: boolean;
  launchCancelled?: boolean;
  /** The monitor returned so the explicit stop owns terminal publication. */
  monitorYieldedToStop?: boolean;
  /** An explicit stop drain failed while the monitor still owned publication. */
  stopDrainFailure?: string;
  executionRelease?: () => void;
  executionDrain?: Promise<void>;
  /** Set when the run failed because its transport lost contact: its worker may still run. */
  lostContact?: string;
  model?: string;
  modelReason?: string;
  modelPolicyWarnings?: string[];
  /** Original request class and the host receipt for the current attempt. */
  policyClass?: string;
  modelPolicy?: ModelClassAdmission;
  thinking?: AgentRunRequest["thinking"];
  routeOutcome?: (result: AgentRunResult) => void;
  /** Original authority for every attempt, never a prepared/observed replacement label. */
  routePin?: Readonly<NonNullable<AgentRunRequest["routeDecision"]>["pin"]>;
  requestedThinking?: AgentRunRequest["thinking"];
  actorId?: string;
  actorName?: string;
  /** #16357: the actor's creation-time lane, re-offered to a relaunch's admission. In memory only. */
  exceptionLane?: AgentExceptionLane;
  spawner?: AgentSpawner;
  capabilityRequirements?: string[];
  capabilityDigest?: string;
  runnerSessionId?: string;
  mainAgentId?: string;
  fabricSessionId?: string;
  branch?: string;
  worktree?: string;
  worktreeResult?: AgentWorktreeResult;
  nestedSnapshot?: AgentRunRecord[];
  nestedSnapshotAt?: number;
  /** A UI eviction preserved legacy descendants outside their removed source tree. */
  nestedSnapshotSaved?: true;
  /** Routed child dialogs in flight; aborted at settlement. */
  questions?: AbortController;
  questionDecisionId?: string;
  /** Fixed-size lifecycle facts survive preview eviction, independently of result authentication. */
  presence: Pick<AgentPresenceInfo, "status" | "startedAt" | "updatedAt" | "finishedAt" | "finishingAt" |
    "model" | "thinking" | "runnerSessionId" | "currentTool">;
  latestRecord?: AgentRunRecord;
  latestUiRecord?: AgentRunRecord;
  /** Keep the full completion only while its terminal-result save needs retrying. */
  settlementSaveFailure?: { result: AgentRunResult; warning: string };
  background: boolean;
  completionNotified?: boolean;
  lastLivenessCheckAt: number;
  /** Sum of tokens.usage deltas drained from the worker so far. Settle closes
   *  the gap against the status file's cumulative snapshot so the ledger total
   *  is identical whether the stream arrived live or only at settle. */
  usageEmitted: { input: number; output: number; cacheRead: number; cacheWrite: number; cost: number };
}

// Construct outside spawn/preparation: deferred native custody must not keep
// the request-bearing launch context alive through a shared lexical context.
const createAdmissionRelease = (managed: ManagedAgent, release: () => void): (() => void) =>
  once(() => {
    delete managed.admissionRelease;
    release();
  });

const executionFencedRelease = (managed: ManagedAgent, release: () => void): (() => void) =>
  () => {
    if (managed.executionExited) release();
    else managed.executionRelease = release;
  };

interface QueuedAgent {
  /** Shared with the managed attempt on promotion, independently of its lifecycle result. */
  observation?: AgentResultObservation;
  /** Host-owned admission address, including terminal outcomes with no launch manifest. */
  completionRecipient?: CompletionRecipient;
  routeSaveFailure?: string;
  outcomeSaved?: boolean;
  routeOutcome?: (result: AgentRunResult) => void;
  /** Also guard cleanup if writing the persistent unresolved marker failed. */
  cleanupPending?: string;
  /** A typed unlaunched input refusal: waiters get the error an immediate spawn throws. */
  inputRefusal?: AgentInputError;
  /** smarty-dev#9855: the admission permit an unknown-outcome launch holds until it is proven gone (once-only). */
  heldPermit?: () => void;
  /** pi-fabric#939: the pid the launch obligation reported to this manager, with its birth when readable. */
  ownProcess?: OwnedProcess;
  /** Round 5: its recovered outcome was handed to the waiter (once). */
  resolvedRecovered?: boolean;
  recoveryTimer?: NodeJS.Timeout;
  recoveryRetries?: number;
  recoveryAlarmed?: boolean;
  info: AgentHandleInfo;
  task: string;
  enqueuedAt: number;
  abort: AbortController;
  result: Promise<AgentRunResult>;
  resolve(result: AgentRunResult): void;
  pending?: Promise<void>;
  preparing?: boolean;
  terminal?: AgentRunResult;
  background: boolean;
  completionNotified?: boolean;
}

const terminalStatuses = terminalAgentStatuses;

// Hosted runs have no Fabric transport to relaunch through.
const HOSTED_TRANSPORT: AgentTransportAdapter = {
  kind: "process",
  available: async () => false,
  launch: () => Promise.reject(new Error("Fabric never relaunches a hosted run")),
};

const delay = (milliseconds: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, milliseconds));

const TRANSPORT_EXITED_WITHOUT_RESULT_PREFIX = "Agent transport exited without a result";

const transportExitedWithoutResult = (error: string | undefined): boolean =>
  typeof error === "string" && error.startsWith(TRANSPORT_EXITED_WITHOUT_RESULT_PREFIX);

/**
 * A stop worth resuming: the worker caught a signal mid-run, or its transport
 * died while the run still had work in flight. Timeouts and token-limit kills are
 * policy verdicts, and an explicit stop is operator intent — none of them resume.
 */
const recoverableStop = (record: AgentRunRecord): boolean =>
  record.status === "stopped" ||
  (record.status === "failed" && transportExitedWithoutResult(record.error));

/** A genuine terminal verdict, not a transport outcome eligible for recovery. */
const terminalWorkerResult = (candidate: AgentRunRecord | undefined): boolean =>
  candidate !== undefined && terminalStatuses.has(candidate.status) &&
    (candidate.status === "completed" || candidate.errorCode === "CONTEXT_OVERFLOW" ||
      /Context exceeds window:/i.test(candidate.error ?? "") ||
      (!recoverableStop(candidate) && !transportExitedWithoutResult(candidate.error) && !retryablePiStartupError(candidate.error)));

const MAX_RESUME_NOTE_CHARS = 2_000;

/** Host-owned receipt accompanies the exact launch, including worker replacements. */
const modelPolicyReceiptPath = (directory: string): string => path.join(directory, "model-policy-admission.json");
const policyRecordFields = (modelPolicy: ModelClassAdmission | undefined) => modelPolicy ? { modelPolicy } : {};

const setWorkerArgument = (args: string[], name: string, value: string): void => {
  const index = args.indexOf(`--${name}`);
  if (index >= 0) args[index + 1] = value;
  else args.push(`--${name}`, value);
};

/**
 * Task text a resumed attempt receives: the original task plus a bounded note
 * naming the interruption, so a Pi child without a session file picks up where
 * the stopped attempt left off instead of restarting blind.
 */
const resumeTask = (
  task: string,
  record: AgentRunRecord,
  progress: { turns: number; toolCalls: number },
  runDirectory: string,
): string => {
  const summary = summarizeRunLog(runDirectory, 6);
  const turns = Math.max(record.turns, progress.turns);
  const toolCalls = Math.max(record.toolCalls, progress.toolCalls);
  const note = [
    "[Fabric continuation] A previous attempt at this exact task was interrupted before it finished.",
    `It ended with status "${record.status}"${record.error ? ` (${record.error})` : ""} after ${turns} turns and ${toolCalls} tool calls, so the working tree already contains what that attempt completed.`,
    "Inspect the current state first, do not redo work that is already done, and carry the task through to completion.",
    ...(summary ? [`Last observed run activity: ${summary}`] : []),
  ].join(" ");
  return `${detachedPreview(note, MAX_RESUME_NOTE_CHARS)}\n\n${task}`;
};

const retryablePiStartupError = (error: string | undefined): boolean =>
  typeof error === "string" &&
  /\b(?:no|missing)\s+(?:api key|credentials?)\b|\b(?:api key|credentials?)\s+(?:was\s+)?not found\b/i.test(
    error,
  );

const safeName = (value: string): string =>
  detachedPreview(value.replace(/[\r\n\t]+/g, " ").trim(), MAX_NAME_LENGTH) || "Fabric agent";

// Retained disk records omit task fields; public/UI readers still receive strings.
// Never reconstruct a prompt from provenance or another retained field.
const normalizeRecordTasks = (record: AgentRunRecord): AgentRunRecord => ({
  ...record,
  task: record.task ?? "",
  ...(record.nestedAgents ? { nestedAgents: record.nestedAgents.map(normalizeRecordTasks) } : {}),
});


const readRecord = (filePath: string): AgentRunRecord | undefined => {
  try {
    const parsed: unknown = JSON.parse(readFileRetrying(filePath));
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return undefined;
    const record = parsed as AgentRunRecord;
    return { ...normalizeRecordTasks(record), runner: isFabricRunnerId(record.runner) ? record.runner : "pi" };
  } catch {
    return undefined;
  }
};

/** Read only the exact manager publication proved by its original descriptor. */
const readPrivateFileBytes = (
  filePath: string,
  expectedPath: string,
  expected: PrivateFileFingerprint | undefined,
): Buffer | undefined => {
  if (!expected || path.resolve(filePath) !== path.resolve(expectedPath)) return undefined;
  const noFollow = fs.constants.O_NOFOLLOW ?? 0;
  const nonBlocking = fs.constants.O_NONBLOCK ?? 0;
  let fd: number | undefined;
  try {
    // Reject a known non-regular/link entry before opening; O_NONBLOCK also
    // closes the replacement-to-FIFO race before fstat can establish its type.
    const candidate = ownedStat(filePath);
    if (!candidate?.isFile()) return undefined;
    fd = fs.openSync(filePath, fs.constants.O_RDONLY | noFollow | nonBlocking);
    const before = fs.fstatSync(fd);
    if (!before.isFile() || before.nlink !== 1 ||
        (!NATIVE_WINDOWS_FILESYSTEM && (before.mode & 0o777) !== 0o600) ||
        before.dev !== expected.dev || before.ino !== expected.ino || before.size !== expected.size ||
        before.mtimeMs !== expected.mtimeMs || before.ctimeMs !== expected.ctimeMs) return undefined;
    const bytes = Buffer.allocUnsafe(before.size);
    for (let offset = 0; offset < bytes.byteLength;) {
      const read = fs.readSync(fd, bytes, offset, bytes.byteLength - offset, offset);
      if (read <= 0) return undefined;
      offset += read;
    }
    const after = fs.fstatSync(fd);
    const current = ownedStat(filePath);
    if (!current || !after.isFile() || after.nlink !== 1 ||
        before.dev !== after.dev || before.ino !== after.ino || before.uid !== after.uid ||
        before.mode !== after.mode || before.nlink !== after.nlink || before.size !== after.size ||
        before.mtimeMs !== after.mtimeMs || before.ctimeMs !== after.ctimeMs ||
        current.dev !== after.dev || current.ino !== after.ino || current.uid !== after.uid ||
        current.mode !== after.mode || current.nlink !== after.nlink || current.size !== after.size ||
        current.mtimeMs !== after.mtimeMs || current.ctimeMs !== after.ctimeMs ||
        createHash("sha256").update(bytes).digest("hex") !== expected.sha256) return undefined;
    return bytes;
  } catch {
    return undefined;
  } finally {
    if (fd !== undefined) fs.closeSync(fd);
  }
};

const readAuthenticatedRecord = (
  filePath: string,
  expectedPath: string,
  expected: PrivateFileFingerprint | undefined,
): AgentRunRecord | undefined => {
  const bytes = readPrivateFileBytes(filePath, expectedPath, expected);
  if (!bytes) return undefined;
  try {
    const parsed: unknown = JSON.parse(bytes.toString("utf8"));
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return undefined;
    const record = parsed as AgentRunRecord;
    return { ...normalizeRecordTasks(record), runner: isFabricRunnerId(record.runner) ? record.runner : "pi" };
  } catch {
    return undefined;
  }
};

const uiText = (text: string, max: number): string =>
  detachedPreview(text, max) + (text.length > max ? "…" : "");

const boundedUiValue = (value: unknown): unknown => {
  if (value === undefined) return undefined;
  try {
    const serialized = JSON.stringify(value);
    if (serialized.length <= MAX_UI_VALUE_CHARS) {
      return JSON.parse(detachedPreview(serialized, MAX_UI_VALUE_CHARS)) as unknown;
    }
    return {
      fabricTruncated: true,
      originalChars: serialized.length,
      preview: detachedPreview(serialized, MAX_UI_VALUE_CHARS - 100),
    };
  } catch {
    return uiText(String(value), MAX_UI_VALUE_CHARS);
  }
};

// Copy metadata too: even a short path/label may itself be a slice of a large
// worker buffer. Keep object/array shapes for dashboard consumers; full API
// results always come from the disk record, never this projection.
const detachedUiMetadata = (value: unknown, depth = 0): unknown => {
  if (typeof value === "string") return uiText(value, MAX_UI_TEXT_CHARS);
  if (value === null || typeof value !== "object") return value;
  if (depth >= 8) return undefined;
  if (Array.isArray(value)) return value.slice(0, 256).map(item => detachedUiMetadata(item, depth + 1));
  return Object.fromEntries(Object.entries(value).slice(0, 64)
    .map(([key, item]) => [detachedPreview(key, MAX_UI_TEXT_CHARS), detachedUiMetadata(item, depth + 1)]));
};

const compactUiRecord = (record: AgentRunRecord, depth = 0): AgentRunRecord => {
  const { task, text, error, value, nestedAgents, ...rest } = record;
  return {
    ...Object.fromEntries(Object.entries(rest).map(([key, item]) =>
      [detachedPreview(key, MAX_UI_TEXT_CHARS), detachedUiMetadata(item)])) as typeof rest,
    task: uiText(task, MAX_UI_TEXT_CHARS),
    text: uiText(text, MAX_UI_TEXT_CHARS),
    ...(error !== undefined ? { error: uiText(error, MAX_UI_ERROR_CHARS) } : {}),
    ...(value !== undefined ? { value: boundedUiValue(value) } : {}),
    ...(depth < 8 && nestedAgents && nestedAgents.length > 0
      ? { nestedAgents: nestedAgents.slice(0, 200).map((nested) => compactUiRecord(nested, depth + 1)) }
      : {}),
  };
};

// Conservative UTF-16 payload accounting (including JSON keys/escapes). The
// weak memo is safe for immutable projections and does not own their lifetime.
const uiPayloadSizes = new WeakMap<object, number>();
const uiPayloadBytes = (value: object): number => {
  const known = uiPayloadSizes.get(value);
  if (known !== undefined) return known;
  const bytes = JSON.stringify(value).length * 2;
  uiPayloadSizes.set(value, bytes);
  return bytes;
};

interface PreviousRunSummary {
  id: string;
  name: string;
  status: AgentRunResult["status"];
  runner: AgentRunResult["runner"];
  actorId?: string;
  finalAnswerReceipt?: AgentRunResult["finalAnswerReceipt"];
  error?: string;
}

/** Scalar manager-validated terminal facts. Never a substitute for the disk result while it exists. */
interface SettledSummary {
  status: AgentRunResult["status"];
  startedAt: number;
  updatedAt: number;
  finishedAt?: number;
  exitCode?: number | null;
  error?: string;
  turns: number;
  toolCalls: number;
  usage: AgentRunResult["usage"];
}

const SETTLED_SUMMARY_ERROR_CHARS = 1_000;

interface PreviousRun {
  summary: PreviousRunSummary;
  resultFile: string;
  fingerprint: PrivateFileFingerprint;
  bytes: number;
}

type RetainedPromptRecord = Omit<AgentRunRecord, "task" | "nestedAgents"> & {
  nestedAgents?: RetainedPromptRecord[];
};

// Disk-only task omission, including copied nested snapshots. Live names,
// diagnostic output and UI compaction keep their existing policy (#11712).
const omitRetainedTasks = (record: AgentRunRecord): RetainedPromptRecord => {
  const { task: _task, nestedAgents, ...rest } = record;
  return { ...rest, ...(nestedAgents ? { nestedAgents: nestedAgents.map(omitRetainedTasks) } : {}) };
};

// A terminal owner no longer hosts its session children. Preserve genuine final
// results, but do not present its last running snapshot as live execution. Durable
// descendants have independent owners and must not inherit this terminal state.
const reconcileNestedAgents = (records: AgentRunRecord[], owner: AgentRunRecord): AgentRunRecord[] =>
  records.map((record) => {
    let next = record;
    if (terminalStatuses.has(owner.status) && !terminalStatuses.has(record.status) && record.residency !== "durable") {
      const { currentTool: _currentTool, blockedOn: _blockedOn, ...rest } = record;
      const finishedAt = owner.finishedAt ?? owner.updatedAt;
      next = {
        ...rest,
        status: "failed",
        error: `Nested agent owner ${owner.id} finished (${owner.status}) before a terminal result was retained`,
        // pi-fabric#1034 round 7: a running checkpoint made terminal here; later effects are unknown.
        ...carriedWriteReceipt(record.runner, record),
        finishedAt,
        updatedAt: Math.max(record.updatedAt, finishedAt),
      };
    }
    return next.nestedAgents
      ? { ...next, nestedAgents: reconcileNestedAgents(next.nestedAgents, next) }
      : next;
  });

const readNestedAgents = (runDirectory: string, depth = 0): AgentRunRecord[] => {
  if (depth >= 8) return [];
  const nestedRoot = path.join(runDirectory, "nested");
  let entries: string[];
  try {
    entries = fs.readdirSync(nestedRoot);
  } catch {
    return [];
  }
  const agents: AgentRunRecord[] = [];
  for (const entry of entries.slice(0, 200)) {
    const runDirectory = path.join(nestedRoot, entry);
    const record = readRecord(path.join(runDirectory, "status.json"));
    if (!record) continue;
    const nestedAgents = readNestedAgents(runDirectory, depth + 1);
    const { logFile: _logFile, nestedAgents: _nestedAgents, ...safeRecord } = record;
    agents.push(
      compactUiRecord({
        ...safeRecord,
        logFile: path.join(runDirectory, "events.jsonl"),
        ...(nestedAgents.length > 0 ? { nestedAgents } : {}),
      }),
    );
  }
  return agents;
};

const summarizeRunLog = (runDirectory: string, lines: number): string => {
  // Read the byte-bounded tail, then count useful activity, not host diagnostics.
  // A diagnostic-only tail must not displace the worker's last useful events.
  const page = readJsonlPage(path.join(runDirectory, "events.jsonl"), Number.MAX_SAFE_INTEGER);
  const summary: string[] = [];
  for (const entry of page.lines) {
    const parsed = entry.parsed as Record<string, unknown> | undefined;
    if (!parsed || typeof parsed.type !== "string" || parsed.type === "run.native_exit") continue;
    const rawDetail =
      typeof parsed.error === "string"
        ? parsed.error
        : typeof parsed.message === "string"
          ? parsed.message
          : typeof parsed.toolName === "string"
            ? parsed.toolName
            : typeof parsed.text === "string"
              ? parsed.text
              : "";
    const type = parsed.type.replace(/\s+/g, " ").trim().slice(0, 80);
    const detail = rawDetail
      .replace(/\s+/g, " ")
      .trim()
      .slice(0, MAX_LOG_DETAIL_CHARS);
    summary.push(detail ? `${type}: ${detail}` : type);
  }
  return summary.slice(-lines).join(" | ").slice(-MAX_LOG_SUMMARY_CHARS);
};

const writeRecord = (filePath: string, record: AgentRunRecord): void => {
  writeJsonAtomic(filePath, record, { space: 2 });
};

/** The terminal monitor writers share the retry trace fence without changing their on-disk formats. */
export function writeTimedOutStatusTrace(
  target: { statusFile: string; statusTraceRenameFailed?: boolean },
  record: AgentRunRecord,
): boolean {
  if (target.statusTraceRenameFailed) return false;
  writeJsonAtomic(target.statusFile, record, { space: 2, durable: true });
  return true;
}

export function writeLostContactStatusTrace(
  target: { statusFile: string; statusTraceRenameFailed?: boolean },
  record: AgentRunRecord,
): boolean {
  if (target.statusTraceRenameFailed) return false;
  writeRecord(target.statusFile, record);
  return true;
}

// pi-fabric#1034 round 7: a manager-made result (timeout, stop, lost worker) keeps the child's last stored write
// receipt. Unless the worker itself wrote a terminal record, what ran after that checkpoint is unknown, so the receipt
// is marked truncated; a Pi child with no stored receipt gets an empty truncated one, never none.
const carriedWriteReceipt = (
  runner: string,
  previous: AgentRunRecord | undefined,
): { writeReceipt?: NonNullable<AgentRunRecord["writeReceipt"]> } => {
  if (runner !== "pi" && runner !== "pi-durable") return {}; // only Pi children have a receipt
  const receipt = previous?.writeReceipt;
  const known = previous !== undefined && previous.status !== "queued" && previous.status !== "running";
  if (receipt) return { writeReceipt: known ? receipt : { ...receipt, truncated: true } };
  return { writeReceipt: { paths: [], commands: [], truncated: true } };
};

const failedRecord = (
  managed: Omit<
    ManagedAgent,
    "result" | "resolve" | "release" | "abortSignal" | "abortHandler" | "settled"
  >,
  status: "failed" | "stopped" | "timed_out",
  error: string,
): AgentRunResult => {
  const now = Date.now();
  const previous = readRecord(managed.statusFile) ?? managed.latestRecord;
  const progress = managed.observedProgress;
  const usage = { ...progress.usage };
  for (const key of ["input", "output", "cacheRead", "cacheWrite", "cost"] as const) {
    usage[key] = Math.max(usage[key], previous?.usage[key] ?? 0);
  }
  return {
    ...managed.runRoute,
    id: managed.id,
    name: managed.name,
    task: managed.task,
    ...(managed.promptSha256 ? { promptSha256: managed.promptSha256 } : {}),
    ...(managed.promptBytes !== undefined ? { promptBytes: managed.promptBytes } : {}),
    ...(managed.promptPath ? { promptPath: managed.promptPath } : {}),
    ...(managed.inputSha256 ? { inputSha256: managed.inputSha256 } : {}),
    ...(managed.inputBytes !== undefined ? { inputBytes: managed.inputBytes } : {}),
    ...(managed.promptRetentionDropped ? { promptRetentionDropped: true } : {}),
    ...(managed.promptRetentionMismatch ? { promptRetentionMismatch: true } : {}),
    status,
    runner: managed.runner,
    ...(managed.mainAgentId ? { mainAgentId: managed.mainAgentId } : {}),
    ...(managed.fabricSessionId ? { fabricSessionId: managed.fabricSessionId } : {}),
    ...(managed.latestRecord?.runnerSessionIds ? { runnerSessionIds: [...managed.latestRecord.runnerSessionIds] } : {}),
    ...(managed.kernel ? { kernel: managed.kernel } : {}),
    transport: managed.transport.kind,
    ...(managed.transport.fabricRelease ? { fabricRelease: managed.transport.fabricRelease } : {}),
    ...(managed.transport.cgroup ? { cgroup: managed.transport.cgroup } : {}),
    cwd: managed.cwd,
    ...(managed.residency === "durable" ? { residency: "durable" as const } : {}),
    startedAt: now,
    updatedAt: now,
    finishedAt: now,
    turns: Math.max(progress.turns, previous?.turns ?? 0),
    toolCalls: Math.max(progress.toolCalls, previous?.toolCalls ?? 0),
    // A forced termination (Windows stop or SIGKILL) cannot publish a worker
    // exit record. Its last atomic streaming checkpoint is still actual output;
    // retain only prose, never a structured reply or a success/error verdict.
    text: previous?.text ?? "",
    ...(previous?.partialText !== undefined ? { partialText: previous.partialText } : {}),
    ...(previous?.lastCompleteText !== undefined ? { lastCompleteText: previous.lastCompleteText } : {}),
    error,
    usage,
    ...carriedWriteReceipt(managed.runner, previous),
    ...(managed.model ? { model: managed.model } : {}),
    ...(managed.modelReason !== undefined ? { modelReason: managed.modelReason } : {}),
    ...policyRecordFields(managed.modelPolicy),
    ...(managed.thinking ? { thinking: managed.thinking } : {}),
    ...(managed.latestRecord?.admittedModel ? { admittedModel: managed.latestRecord.admittedModel } : {}),
    ...(managed.latestRecord?.admittedThinking ? { admittedThinking: managed.latestRecord.admittedThinking } : {}),
    ...(managed.actorId ? { actorId: managed.actorId } : {}),
    ...(managed.actorName ? { actorName: managed.actorName } : {}),
    ...(managed.spawner ? { spawner: managed.spawner } : {}),
    ...managed.launch.attribution,
    ...(managed.runnerSessionId ? { runnerSessionId: managed.runnerSessionId } : {}),
    ...(managed.transport.sessionId ? { sessionId: managed.transport.sessionId } : {}),
    ...(managed.transport.attachCommand ? { attachCommand: managed.transport.attachCommand } : {}),
    ...(managed.branch ? { branch: managed.branch } : {}),
    ...(managed.worktree ? { worktree: managed.worktree } : {}),
    ...(managed.worktreeResult ? { worktreeResult: managed.worktreeResult } : {}),
  };
};

export const HOST_STOP_REASON = "stopped by host reload/shutdown";

const lastEventTime = (managed: ManagedAgent): number | undefined => {
  try {
    return fs.statSync(path.join(managed.runDirectory, "events.jsonl")).mtimeMs;
  } catch {
    return managed.latestRecord?.updatedAt;
  }
};

/** The result a spawner gets for a run the host stopped at close: the reason, last error, last event. */
const hostStoppedResult = (result: AgentRunResult, lastEventAt: number | undefined): AgentRunResult => {
  if (result.status !== "stopped") return result;
  const { logFile: _logFile, nestedAgents: _nestedAgents, budget: _budget, ...rest } = result;
  const lastEvent = lastEventAt === undefined ? "none" : new Date(lastEventAt).toISOString();
  return { ...rest, error: `${HOST_STOP_REASON}; last error: ${result.error ?? "none"}; last event: ${lastEvent}` };
};

// Settled handles can be evicted while their descendants still use the shared
// budget. Inspect persisted trees too; marker absence is not checked child exit.
const runRootHasExitVeto = (root: string, prelaunchIds: ReadonlySet<string>): boolean => {
  try {
    return fs.readdirSync(root, { withFileTypes: true })
      .some((entry) => entry.isDirectory() && !!runTreeResourceVeto(path.join(root, entry.name), 0, undefined, true, !prelaunchIds.has(entry.name)));
  } catch (error) {
    return (error as NodeJS.ErrnoException).code !== "ENOENT";
  }
};

/** This module's own release worker, and its provenance recorded at module load while
 * that release is certainly on disk (a later manager may be built after it was removed). */
const LOADED_WORKER_PATH = fileURLToPath(new URL("../worker.js", import.meta.url));
const LOADED_WORKER_PROVENANCE = fabricWorkerProvenance(LOADED_WORKER_PATH);

export class AgentManager {
  readonly #runs = new Map<string, ManagedAgent>();
  readonly #queued = new Map<string, QueuedAgent>();
  readonly #queuedStarts = new Set<Promise<void>>();
  readonly #semaphore: AgentAdmission;
  readonly #admissionSnapshotPath: string | undefined;
  readonly #admissionOwners = new Map<string, {
    actorId: string | null; actorName: string | null; runId: string;
    acquiredAt: number; lastProgressAt: number; statusStamp?: string;
  }>();
  readonly #admissionWaiting = new Map<string, {
    actorId: string | null; actorName: string | null; runId: string; since: number;
  }>();
  #admissionSnapshotTimer: NodeJS.Timeout | undefined;
  #admissionSnapshotClosed = false;
  readonly #worktrees = new WorktreeManager();
  readonly #runRoot: string;
  readonly #managedTempRoot: boolean;
  readonly #parentOwnedRunRoot: boolean;
  readonly #retention: FabricRetentionConfig;
  readonly #workerPath: string;
  /** Recorded while the loaded release is on disk: is #workerPath its Fabric worker? */
  readonly #knownFabricWorker: FabricWorkerProvenance | undefined;
  readonly #sweepPath: string;
  readonly #fabricExtensionPath: string;
  readonly #piBinary: string;
  readonly #claudeBinary: string;
  readonly #vedaBinary: string;
  readonly #currentDepth: number;
  readonly #fullCodeMode: boolean;
  readonly #kernel: () => FabricKernel;
  readonly #pythonRuntime: () => FabricPythonRuntime;
  readonly #mainAgentId: string | undefined;
  readonly #spawner: AgentSpawner | undefined;
  readonly #spawnerName: () => string | undefined;
  readonly #fabricSessionId: string | undefined;
  readonly #meshRoot: string | undefined;
  readonly #meshTransport: Pick<FabricMeshConfig, "transport" | "hostTransport" | "nats"> | undefined;
  readonly #taskPresence: AgentTaskPresence | undefined;
  readonly #placementTerminalWriter: ((record: PlacementTerminalRecord) => Promise<void>) | undefined;
  /** Transport invokes this after assembling its worker env. Bind only config,
   * never a request-bearing launch closure; the worker's native child inherits it. */
  readonly #childMeshEnvironment: ((environment: NodeJS.ProcessEnv) => NodeJS.ProcessEnv) | undefined;
  /** The Fabric-owned root below which our own group/other-writable containers are tightened on first use
   * (pi-fabric#875 round 3): the mesh root when the run root lies in it (resident hosts), else the run root. */
  #trustRoot(): string {
    const runRoot = path.resolve(this.#runRoot);
    const mesh = this.#meshRoot === undefined ? undefined : path.resolve(this.#meshRoot);
    return mesh !== undefined && runRoot.startsWith(mesh + path.sep) ? mesh : runRoot;
  }
  readonly #projectRoot: string;
  readonly #completionRecipient: CompletionRecipient | (() => CompletionRecipient) | undefined;
  readonly #hostId: string | undefined;
  readonly #identityId: string | undefined;
  readonly #taskReturnAddressArguments: string[];
  readonly #spawnerSessionId: string | undefined;
  readonly #callerWorkItem: string | null;
  readonly #transports: Map<FabricAgentTransport, AgentTransportAdapter>;
  readonly #onBackgroundComplete: ((result: AgentRunResult, admittedRecipient?: CompletionRecipient) => void) | undefined;
  readonly #onResultConsumed: ((id: string) => void) | undefined;
  readonly #onBeforeResultReturned: ((id: string) => void) | undefined;
  readonly #onResultAbandoned: ((id: string) => void) | undefined;
  readonly #onStoppedAtClose: ((results: AgentRunResult[]) => void) | undefined;
  readonly #onSettled: ((result: AgentRunResult, admittedRecipient?: CompletionRecipient) => void) | undefined;
  /** Results of runs a previous runtime of this session stopped at reload/shutdown. */
  readonly #previousRuns = new Map<string, PreviousRun>();
  #previousRunBytes = 0;
  #enodevRuns: string[] | undefined;
  readonly #enodevCommits = new Map<string, { directory: string; actorId: string; activationId: string }>();
  /** pi-fabric#939 round 3: runs THIS manager settled through #912's recovery (it removed their markers itself). */
  readonly #enodevSettledHere = new Set<string>();
  readonly #foregroundPrepared = new Set<string>();
  readonly #pendingAbandonment = new Set<string>();
  readonly #foregroundDelivered = new Set<string>();
  readonly #onLifecycle: ((event: FabricLifecyclePublishRequest) => void) | undefined;
  readonly #onFollowUpAlarm: ((alarm: AgentFollowUpAlarm) => void) | undefined;
  readonly #onAdmissionAlarm: ((alarm: AgentAdmissionAlarm) => void) | undefined;
  #admissionAlarmAt: number | undefined;
  /** pi-fabric#1554 P2-4: the last short-TMPDIR alarm per caller TMPDIR (one per 6 h, like the held-permit alarm). */
  readonly #shortTmpdirAlarmAt = new Map<string, number>();
  readonly #terminalNoticeOutbox: TerminalNoticeOutbox;
  readonly #followUps = new Map<string, Map<string, AgentFollowUpDelivery>>();
  readonly #followUpTimers = new Map<string, NodeJS.Timeout>();
  readonly #onChildQuestion:
    | ((request: AgentChildQuestionRequest) => Promise<AgentChildQuestionResponse>)
    | undefined;
  readonly #preparePiModel:
    | ((model: string | undefined, requiredPin?: boolean) => Promise<string | void>)
    | undefined;
  readonly #resolveHandoffCompactionBudget:
    | ((model: string | undefined, cwd: string) => Promise<FabricCompactionBudget>)
    | undefined;
  readonly #resolveParticipantGuidance: AgentParticipantGuidanceResolver | undefined;
  readonly #resolveInheritedSessionPins: (() => InheritedSessionPin[] | undefined) | undefined;
  readonly #thinkingBounds: (() => FabricThinkingBounds) | undefined;
  readonly #rootSessionCwd: (() => string | undefined) | undefined;
  readonly #rootSessionLastSeenMs: (() => number | undefined) | undefined;
  /** #16357: the lane (and its source) behind each grant this manager admitted, keyed by the frozen grant. */
  readonly #admittedLanes = new WeakMap<object, Readonly<AgentAdmittedExceptionLane>>();
  readonly #sessionId: (() => string | undefined) | undefined;
  readonly #executorRuntime: (() => string | undefined) | undefined;
  readonly #shortTmpdirSource: () => ShortTmpdirSource;
  /** This process's own confinement; children may only narrow it. */
  readonly #parentWritePolicy: FabricWritePolicy | undefined = readWritePolicy();
  readonly #parentLineage: FabricAgentLineage | undefined = readAgentLineage();
  #childIndex = 0;
  readonly #piModelPreparations = new Map<string, Promise<string | undefined>>();
  readonly #budget: BudgetLedgerState | undefined;
  readonly #budgetOwned: boolean;
  readonly #uiListeners = new Set<() => void>();
  #retentionTimer: NodeJS.Timeout | undefined;
  #retentionSweep: Promise<void> | undefined;
  #budgetSummaryCache: { at: number; value: FabricBudgetSummary } | undefined;
  #claudeModelsCache: { at: number; value: ClaudeModelInfo[] } | undefined;
  readonly #referenceScan = new RetentionReferenceScan();
  readonly #archiveRecovery = new Map<string, Generator<number>>();
  readonly #retentionActors = new Map<string, Set<string>>();
  #retentionActorRuns = 0;
  #retentionIndexUnsafe = true;
  readonly #retentionWatermark = new Map<string, { identity: string; actorId: string | undefined; held: boolean }>();
  #retentionWatermarkRefresh = 0;
  #retentionRevision = 0;
  #retentionSliceHint: { id: string; actorId: string | undefined } | undefined;
  #uiListRevision = 0;
  #uiListCache:
    | { revision: number; value: Array<AgentRunRecord | AgentHandleInfo> }
    | undefined;
  #closing = false;
  #persistentSessionReload: boolean | undefined;
  #releasePaused = false;
  #releaseEpoch = 0;
  #releaseCheckpoint: { epoch: number; disk: string; workers: unknown } | undefined;
  readonly #releaseWaiters = new Set<() => void>();

  /** Admission hold only: existing workers and their finalizers retain custody. */
  pauseForRelease(_strict = false): void {
    if (!this.#releasePaused) this.#releaseEpoch++;
    this.#releasePaused = true;
  }

  resumeAfterRelease(): void {
    if (!this.#releasePaused) return;
    this.#releasePaused = false;
    this.#releaseEpoch++;
    for (const resume of [...this.#releaseWaiters]) resume();
  }

  /** Call in a while loop at the mutation boundary: a resolved wait is not authority. */
  #waitForRelease(signal?: AbortSignal): Promise<void> {
    if (this.#closing) return Promise.reject(new Error("Fabric agent manager is closing"));
    if (!this.#releasePaused) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      const signals = [this.#closeAbort.signal, ...(signal ? [signal] : [])];
      const finish = () => {
        this.#releaseWaiters.delete(resume);
        for (const signal of signals) signal.removeEventListener("abort", abort);
      };
      const resume = () => { finish(); resolve(); };
      const abort = () => { finish(); reject(new Error(this.#closing ? "Fabric agent manager is closing" : "Agent launch aborted")); };
      this.#releaseWaiters.add(resume);
      for (const signal of signals) signal.addEventListener("abort", abort, { once: true });
      if (signals.some(signal => signal.aborted)) abort();
    });
  }
  #closePromise: Promise<void> | undefined;
  readonly #closeAbort = new AbortController();
  readonly #spawns = new Set<Promise<AgentHandleInfo>>();
  readonly #unregisteredTransports = new Set<AgentTransportHandle>();
  readonly #launches = new Set<Promise<AgentTransportHandle>>();

  constructor(
    readonly cwd: string,
    readonly config: FabricAgentConfig,
    options: {
      workerPath?: string;
      /** Opt-in host-only live placement; managed hosts keep their sealed policy. */
      placementConfigPath?: string;
      /** The detached temp-root sweep entry (dist/storage/sweep-main.js). */
      sweepPath?: string;
      fabricExtensionPath?: string;
      piBinary?: string;
      claudeBinary?: string;
      vedaBinary?: string;
      runRoot?: string;
      /** Host-only, read-only projection of this manager's native admission pool. */
      admissionSnapshotPath?: string;
      fullCodeMode?: boolean;
      kernel?: () => FabricKernel;
      pythonRuntime?: () => FabricPythonRuntime;
      mainAgentId?: string;
      fabricSessionId?: string;
      meshRoot?: string;
      /** Resolved control carrier, independent of the keyed mesh state backend. */
      meshTransport?: Pick<FabricMeshConfig, "transport" | "hostTransport" | "nats">;
      /** Required for NATS spawn. The owning runtime must bind its inbox first. */
      taskPresence?: AgentTaskPresence;
      /** Island placement, presence, child-return, and terminal-KV seams. */
      sandbox?: SandboxTransportDependencies;
      /** Best-effort carrier-specific Placement terminal receipt writer. */
      placementTerminalWriter?: (record: PlacementTerminalRecord) => Promise<void>;
      projectRoot?: string;
      /** Root-owned return address; never inferred from a child request or inherited by nested agents. */
      completionRecipient?: CompletionRecipient | (() => CompletionRecipient);
      hostId?: string;
      identityId?: string;
      /** Immediate caller's Pi session, distinct from the inherited root Fabric session. */
      spawnerSessionId?: string;
      /** A resident executor has no caller-local launch item. */
      inheritCallerWorkItem?: false;
      /** This caller's sender name for its children's X-Smarty-Spawner (smarty-dev#6207). */
      spawnerName?: () => string | undefined;
      retention?: FabricRetentionConfig;
      onBackgroundComplete?: (result: AgentRunResult, admittedRecipient?: CompletionRecipient) => void;
      onResultConsumed?: (id: string) => void;
      /** Fail-closed durable fence before a foreground value reaches its caller. */
      onBeforeResultReturned?: (id: string) => void;
      /** A fenced host value was discarded before publication to the guest. */
      onResultAbandoned?: (id: string) => void;
      onStoppedAtClose?: (results: AgentRunResult[]) => void;
      /** Every terminal result, foreground or background, before its run directory can be removed. */
      onSettled?: (result: AgentRunResult, admittedRecipient?: CompletionRecipient) => void;
      onLifecycle?: (event: FabricLifecyclePublishRequest) => void;
      onFollowUpAlarm?: (alarm: AgentFollowUpAlarm) => void;
      /** smarty-dev#9855: held permits reached half of maxConcurrent (again every 6 h while they stay there). */
      onAdmissionAlarm?: (alarm: AgentAdmissionAlarm) => void;
      onTerminalNotice?: (notice: AgentTerminalNotice) => Promise<void> | void;
      preparePiModel?: (model: string | undefined, requiredPin?: boolean) => Promise<string | void>;
      /** agents.childQuestions "route": answer a child dialog via parent UI or a decision. */
      onChildQuestion?: (request: AgentChildQuestionRequest) => Promise<AgentChildQuestionResponse>;
      resolveHandoffCompactionBudget?: (model: string | undefined, cwd: string) => Promise<FabricCompactionBudget>;
      resolveParticipantGuidance?: AgentParticipantGuidanceResolver;
      resolveInheritedSessionPins?: () => InheritedSessionPin[] | undefined;
      /** Caller's effective thinking bounds (config narrowed by inherited env). */
      thinkingBounds?: () => FabricThinkingBounds;
      /** Trusted bound ROOT participant cwd only; no child/request/environment fallback. */
      rootSessionCwd?: () => string | undefined;
      /**
       * #16357: the bound ROOT record's last-seen age in ms (see rootRecordLastSeenMs), consulted only
       * when rootSessionCwd found no fresh record. Absent or undefined: unknown, so no stored lane stands in.
       */
      rootSessionLastSeenMs?: () => number | undefined;
      /** Caller Pi session id recorded as lineage parentSessionId. */
      sessionId?: () => string | undefined;
      /** Caller TypeScript executor runtime; native runtimes escape write confinement. */
      executorRuntime?: () => string | undefined;
      /** smarty-dev#15878: where a child's short private TMPDIR may go, read at each spawn. Default: Fabric's data
       * root (the caller's TMPDIR) and smarty-role's SMARTY_SESSION_STORE. */
      shortTmpdirSource?: () => ShortTmpdirSource;
    } = {},
  ) {
    this.#semaphore = new AgentAdmission(config.maxConcurrent, Infinity, config.maxDepth);
    this.#admissionSnapshotPath = options.admissionSnapshotPath;
    this.#managedTempRoot = options.runRoot === undefined && process.env.PI_FABRIC_RUN_ROOT === undefined;
    this.#runRoot =
      options.runRoot ?? process.env.PI_FABRIC_RUN_ROOT ?? fs.mkdtempSync(path.join(fabricDataRoot(), "pi-fabric-runs-"));
    // Nested run artifacts belong to the enclosing run, not the short-lived Pi
    // child. Its owner removes them on cleanup/retention/root shutdown.
    this.#parentOwnedRunRoot = options.runRoot === undefined &&
      this.#parentLineage?.worker === true && this.#parentLineage.depth > 0 &&
      path.basename(this.#runRoot) === "nested" &&
      path.basename(path.dirname(this.#runRoot)) === this.#parentLineage.runId;
    this.#retention = options.retention ?? DEFAULT_FABRIC_CONFIG.retention;
    this.#workerPath = options.workerPath ?? LOADED_WORKER_PATH;
    // This release's own worker keeps the provenance recorded at module load, so a manager
    // built after the release was removed still falls back instead of refusing it.
    this.#knownFabricWorker = path.resolve(this.#workerPath) === LOADED_WORKER_PATH
      ? LOADED_WORKER_PROVENANCE
      : fabricWorkerProvenance(this.#workerPath);
    this.#sweepPath =
      options.sweepPath ?? fileURLToPath(new URL("../storage/sweep-main.js", import.meta.url));
    this.#fabricExtensionPath =
      options.fabricExtensionPath ?? fileURLToPath(new URL(import.meta.url.endsWith(".ts") ? "../index.ts" : "../index.js", import.meta.url));
    this.#piBinary = resolvePiBinary(options.piBinary);
    this.#claudeBinary =
      options.claudeBinary ?? process.env.PI_FABRIC_CLAUDE_BINARY ?? config.claude.binary;
    this.#vedaBinary =
      options.vedaBinary ?? process.env.PI_FABRIC_VEDA_BINARY ?? config.veda.binary;
    this.#onBackgroundComplete = options.onBackgroundComplete;
    this.#onResultConsumed = options.onResultConsumed;
    this.#onBeforeResultReturned = options.onBeforeResultReturned;
    this.#onResultAbandoned = options.onResultAbandoned;
    this.#onStoppedAtClose = options.onStoppedAtClose;
    this.#onSettled = options.onSettled;
    this.#onLifecycle = options.onLifecycle;
    this.#onFollowUpAlarm = options.onFollowUpAlarm;
    this.#onAdmissionAlarm = options.onAdmissionAlarm;
    this.#terminalNoticeOutbox = new TerminalNoticeOutbox(options.onTerminalNotice);
    this.#onChildQuestion = options.onChildQuestion;
    this.#preparePiModel = options.preparePiModel;
    this.#resolveHandoffCompactionBudget = options.resolveHandoffCompactionBudget;
    this.#resolveParticipantGuidance = options.resolveParticipantGuidance;
    this.#resolveInheritedSessionPins = options.resolveInheritedSessionPins;
    this.#thinkingBounds = options.thinkingBounds;
    this.#rootSessionCwd = options.rootSessionCwd;
    this.#rootSessionLastSeenMs = options.rootSessionLastSeenMs;
    this.#sessionId = options.sessionId;
    this.#executorRuntime = options.executorRuntime;
    this.#shortTmpdirSource = options.shortTmpdirSource ??
      (() => {
        const sessionStore = process.env.SMARTY_SESSION_STORE;
        return { tmpdir: fabricDataRoot(), ...(sessionStore ? { sessionStore } : {}) };
      });
    this.#currentDepth = Math.max(0, Number(process.env.PI_FABRIC_DEPTH ?? "0") || 0);
    this.#fullCodeMode = options.fullCodeMode ?? true;
    this.#kernel = options.kernel ?? (() => "typescript");
    this.#pythonRuntime = options.pythonRuntime ?? (() => "monty");
    this.#mainAgentId =
      options.mainAgentId ?? process.env.PI_FABRIC_MAIN_AGENT_ID;
    this.#fabricSessionId = options.fabricSessionId ?? process.env.PI_FABRIC_SESSION_ID;
    this.#meshRoot = options.meshRoot ?? process.env.PI_FABRIC_MESH_ROOT;
    this.#meshTransport = options.meshTransport && structuredClone(options.meshTransport);
    this.#taskPresence = options.taskPresence;
    this.#placementTerminalWriter = options.placementTerminalWriter;
    this.#childMeshEnvironment = this.#meshTransport?.transport === "nats"
      ? childMeshTransportEnvironment.bind(undefined, this.#meshTransport) : undefined;
    this.#projectRoot =
      options.projectRoot ?? process.env.PI_FABRIC_PROJECT_ROOT ?? cwd;
    this.#completionRecipient = options.completionRecipient;
    this.#hostId = options.hostId ?? process.env.PI_FABRIC_HOST_ID;
    this.#identityId = options.identityId ?? process.env.PI_FABRIC_IDENTITY_ID;
    // Nested work returns to its immediate caller. This launch-only binding does
    // not change the owning Main that an actor discovers or steers during its turn.
    this.#spawner = resolveAgentSpawner(this.#identityId, this.#mainAgentId);
    this.#spawnerSessionId = options.spawnerSessionId ?? process.env.PI_SESSION_ID;
    this.#callerWorkItem = options.inheritCallerWorkItem === false ? null : readCallerWorkItem(this.#parentLineage);
    this.#taskReturnAddressArguments = taskReturnAddressArguments(
      this.#spawner?.id,
      this.#spawnerSessionId ?? this.#fabricSessionId,
      this.#mainAgentId,
    );
    this.#spawnerName = options.spawnerName ?? (() => senderAgent());
    const inheritedBudget = activeBudgetState();
    this.#budget =
      inheritedBudget ??
      (this.#currentDepth === 0 && config.budgetUsd > 0
        ? initBudgetLedger(config.budgetUsd)
        : undefined);
    this.#budgetOwned =
      !inheritedBudget && this.#currentDepth === 0 && config.budgetUsd > 0;
    const adapters: AgentTransportAdapter[] = [
      new ProcessTransport(config.processSlice, config.placement, options.placementConfigPath, config.processMemoryMaxBytes),
      {
        kind: "sandbox",
        available: async () => true,
        launch: async (launch) => {
          const { SandboxTransport } = await import("../transport/sandbox/transport.js");
          return new SandboxTransport(config.sandbox, {
            ...options.sandbox,
            ...(!options.sandbox?.terminal && this.#placementTerminalWriter ? {
              terminal: { put: async (_key, record) => {
                const { makePlacementTerminalRecord } = await import("../placement/terminal.js");
                await this.#placementTerminalWriter!(makePlacementTerminalRecord(record.placementRunId, record.state, {
                  at: Date.parse(record.at),
                  ...(record.exitCode !== undefined ? { exitCode: record.exitCode } : {}),
                  ...(record.reason ? { reason: record.reason } : {}),
                }));
              } },
            } : {}),
            ...(this.#meshTransport?.transport ? { meshTransport: this.#meshTransport.transport } : {}),
          }).launch(launch);
        },
      },
      new TmuxTransport(),
      new ScreenTransport(),
      new LocaltermTransport(),
      new HerdrTransport(),
    ];
    this.#transports = new Map(adapters.map((adapter) => [adapter.kind, adapter]));
    if (this.#managedTempRoot) {
      markRunRootActive(this.#runRoot);
      // Allocate ownership now; scan only on actual agent use or close.
    }
    // Replace a previous host's projection immediately, not behind a pending debounce.
    this.#flushAdmissionSnapshot();
  }

  #scheduleAdmissionSnapshot(): void {
    if (!this.#admissionSnapshotPath) return;
    // A late native exit can discharge custody after close returned/failed.
    if (this.#admissionSnapshotClosed) { this.#flushAdmissionSnapshot(); return; }
    if (this.#admissionSnapshotTimer) return;
    // One bounded, coalesced write; observations never create a progress timer.
    this.#admissionSnapshotTimer = setTimeout(() => this.#flushAdmissionSnapshot(), 25);
    this.#admissionSnapshotTimer.unref();
  }

  #flushAdmissionSnapshot(): void {
    if (this.#admissionSnapshotTimer) clearTimeout(this.#admissionSnapshotTimer);
    this.#admissionSnapshotTimer = undefined;
    if (!this.#admissionSnapshotPath) return;
    try {
      writeJsonAtomic(this.#admissionSnapshotPath, {
        format: 1, writtenAt: Date.now(), cap: this.#semaphore.concurrency,
        held: [...this.#admissionOwners.values()].map(({ statusStamp: _stamp, ...owner }) => owner),
        waiting: [...this.#admissionWaiting.values()],
      });
    } catch { /* Observability must never affect admission or native custody. */ }
  }

  #ownAdmission(
    info: { id: string; actorId?: string | undefined; actorName?: string | undefined },
    release: () => void,
  ): () => void {
    if (!this.#admissionSnapshotPath) return release;
    const now = Date.now();
    this.#admissionWaiting.delete(info.id);
    this.#admissionOwners.set(info.id, {
      actorId: info.actorId ?? null, actorName: info.actorName ?? null,
      runId: info.id, acquiredAt: now, lastProgressAt: now,
    });
    this.#scheduleAdmissionSnapshot();
    return once(() => {
      // Follow the actual permit, not logical settlement or actor running state.
      try { release(); }
      finally {
        this.#admissionOwners.delete(info.id);
        this.#scheduleAdmissionSnapshot();
      }
    });
  }

  #noteAdmissionProgress(id: string): void {
    const owner = this.#admissionOwners.get(id);
    if (!owner) return;
    owner.lastProgressAt = Math.max(owner.lastProgressAt, Date.now());
    this.#scheduleAdmissionSnapshot();
  }

  #observeAdmissionStatus(id: string, record: AgentRunRecord): void {
    const owner = this.#admissionOwners.get(id);
    if (!owner) return;
    // Bounded metadata only: no prompt/output retention, and no polling-time stamp.
    const stamp = JSON.stringify([record.updatedAt, record.status, record.turns, record.toolCalls,
      record.currentTool, record.currentToolStartedAt, record.runnerSessionId,
      record.usage.input, record.usage.output, record.usage.cacheRead, record.usage.cacheWrite, record.usage.cost]);
    if (owner.statusStamp === stamp) return;
    owner.statusStamp = stamp;
    this.#noteAdmissionProgress(id);
  }

  /** This runtime's creation host, not a child participant's upstream owner. */
  get runtimeHostId(): string | undefined { return this.#hostId; }

  defaultModel(runner: FabricAgentRunner = this.config.runner): string | undefined {
    return runner === "claude" ? this.config.claude.model
      : runner === "veda" ? this.config.veda.model : this.config.model;
  }

  #modelRequiresReason(model: string | undefined): boolean {
    const key = model?.trim().toLowerCase();
    if (!key) return false;
    return this.config.modelPolicy.requireReason.some(entry => {
      const prefix = entry.trim().toLowerCase();
      if (!prefix) return false;
      if (key.startsWith(prefix) || (!prefix.includes("/") && key.includes(`/${prefix}`))) return true;
      // Standard backend namespaces (bedrock/us.anthropic.claude-...) contain
      // identifier segments, not necessarily a /claude prefix. Keep custom
      // provider-qualified policies exact and never match octopus/claudette.
      return !prefix.includes("/") && (prefix === "claude" || prefix === "opus") &&
        new RegExp(`(?:^|[/:._-])${prefix}(?=$|[/:._-])`, "i").test(key);
    });
  }

  #claudeRequiresReason(): boolean {
    // A root [] (or a policy protecting only another family) is an explicit rollback.
    // Claude Code's unspecified/account-owned default cannot prove a non-Claude target.
    return this.config.modelPolicy.requireReason.some(entry => {
      const family = entry.trim().toLowerCase().split("/").at(-1)!;
      return family === "claude" || family.startsWith("claude-") || family === "opus";
    });
  }

  #nativeClaudeRequiresReason(runner: FabricAgentRunner): boolean {
    return isClaudeModel(undefined, runner, this.config.veda.backend) && this.#claudeRequiresReason();
  }

  #validModelReason(reason: unknown): reason is string {
    return typeof reason === "string" && Boolean(reason.trim()) && reason.length <= 200;
  }

  /** Classification only: a protected-looking alias must resolve before refusal. */
  modelReasonRequired(model: string | undefined, runner: FabricAgentRunner = this.config.runner): boolean {
    return this.#modelRequiresReason(model) || this.#nativeClaudeRequiresReason(runner);
  }

  /** Exactly one resolved selector; backend provenance never supplies an alternate match. */
  #exceptionModel(selector: string | undefined, runner: FabricAgentRunner): string {
    return selector?.trim() || `${runner}/<backend-default>`;
  }

  #effectiveThinking(thinking?: FabricThinking, bounds?: FabricThinkingBounds, requiredPin = false): FabricThinking {
    const requested = thinking ?? this.config.thinking;
    return requiredPin ? requested : clampThinkingToBounds(requested, this.childThinkingBounds(bounds));
  }

  /**
   * The bound ROOT lane, read fresh. Undefined only when no root binding exists at all
   * (unchanged lane-mismatch); a missing/stale record or a failed lookup is `unresolved`.
   * #16357: `record` says what the read proved about the root's record: `fresh` (present and
   * fresh, but its cwd is unusable), `not-fresh` (no fresh record) or `unknown` (lookup failed).
   */
  #rootLane(): { lane: string } | { unresolved: string; record: "fresh" | "not-fresh" | "unknown" } | undefined {
    if (!this.#rootSessionCwd) return undefined;
    let cwd: string | undefined;
    try { cwd = this.#rootSessionCwd(); }
    catch (error) { return { unresolved: `root session lookup failed (${laneLookupErrorClass(error)})`, record: "unknown" }; }
    if (typeof cwd !== "string") return { unresolved: "root session record is missing or not fresh", record: "not-fresh" };
    if (!path.isAbsolute(cwd)) return { unresolved: "root session cwd is not absolute", record: "fresh" };
    const lane = path.basename(cwd);
    return lane && lane !== "." && lane !== ".." ? { lane } : { unresolved: "root session cwd names no lane", record: "fresh" };
  }

  /** #16357: the host's last-seen age of the bound root's record; undefined when unknown or unreadable. */
  #rootLastSeenMs(): number | undefined {
    let age: unknown;
    try { age = this.#rootSessionLastSeenMs?.(); }
    catch { return undefined; }
    return typeof age === "number" && !Number.isNaN(age) && age >= 0 ? age : undefined;
  }

  /**
   * #16357: the lane to persist on an actor at creation, read from this host's bound root now.
   * Undefined when that root is unknown or its lane is unresolved: nothing is captured then.
   */
  exceptionLaneCapture(): AgentExceptionLane | undefined {
    const rootId = this.#mainAgentId;
    const root = this.#rootLane();
    if (!rootId || !root || !("lane" in root)) return undefined;
    const capture = { rootId, lane: root.lane };
    return validAgentExceptionLane(capture) ? capture : undefined;
  }

  /**
   * The fresh root lane always wins, so every resolvable case is unchanged. Only when the bound
   * root's record is unavailable may the lane persisted at creation stand in, and only when it was
   * captured from this same root: never a wider value. Otherwise the denial is lane-unresolved.
   * #16357: the stored lane stands in only while the root's record is present and was last seen
   * within EXCEPTION_LANE_FALLBACK_MAX_AGE_MS. A root proven ended, or unseen for longer, is
   * `root-ended` (terminal) whether or not a lane was stored; an unknown age (a lookup error, no
   * record without proof of closure) stays lane-unresolved and never uses the stored lane.
   */
  #exceptionLane(persisted?: AgentExceptionLane): { lane?: string; source?: "root" | "persisted"; unresolved?: string; rootEnded?: string } {
    const root = this.#rootLane();
    if (!root) return {};
    if ("lane" in root) return { lane: root.lane, source: "root" };
    const age = root.record === "fresh" ? 0 : root.record === "not-fresh" ? this.#rootLastSeenMs() : undefined;
    if (age !== undefined && age > EXCEPTION_LANE_FALLBACK_MAX_AGE_MS) {
      return { unresolved: root.unresolved, rootEnded: Number.isFinite(age)
        ? `root session last seen ${Math.floor(age / 60_000)} min ago (limit ${EXCEPTION_LANE_FALLBACK_MAX_AGE_MS / 60_000} min)`
        : "root session has ended" };
    }
    if (age !== undefined && validAgentExceptionLane(persisted) && this.#mainAgentId && persisted.rootId === this.#mainAgentId) {
      return { lane: persisted.lane, source: "persisted" };
    }
    return { unresolved: root.unresolved };
  }

  /**
   * Host-owned exception admission (fails closed). Reads the fixed root-owned
   * `/etc/smarty/model-exceptions.json` source now; direct embedders remain subject
   * to the reader's trusted-source checks. Fabric-created children are never `lead`.
   */
  admitModelException(model: string | undefined, modelReason: unknown, runner: FabricAgentRunner = this.config.runner, role = "task", thinking?: FabricThinking, persistedLane?: AgentExceptionLane): Readonly<ModelExceptionEntry> {
    const lane = this.#exceptionLane(persistedLane);
    const entry = admitModelException({
      path: this.config.modelExceptionsPath, reason: modelReason,
      model: this.#exceptionModel(model, runner), role, lane: lane.lane,
      ...(lane.unresolved ? { laneUnresolved: lane.unresolved } : {}),
      ...(lane.rootEnded ? { rootEnded: lane.rootEnded } : {}),
      host: os.hostname().split(".")[0]!, thinking: thinking ?? this.#effectiveThinking(),
    }).entry;
    // #16357: remember which lane admitted this (fresh, frozen) grant for its audit row and backfill.
    if (lane.lane && lane.source) {
      this.#admittedLanes.set(entry, Object.freeze({ rootId: this.#mainAgentId ?? "", lane: lane.lane, source: lane.source }));
    }
    return entry;
  }

  /** #16357: the lane and its source behind a grant this manager admitted (undefined for any other value). */
  admittedExceptionLane(grant: unknown): Readonly<AgentAdmittedExceptionLane> | undefined {
    return grant && typeof grant === "object" ? this.#admittedLanes.get(grant) : undefined;
  }

  /** Compatibility API. Call with the RESOLVED selector and actual effective effort. */
  assertExplicitModelReason(model: unknown, modelReason: unknown, runner: FabricAgentRunner = this.config.runner, inheritedDefault?: string, role = "task", thinking?: FabricThinking, persistedLane?: AgentExceptionLane): Readonly<ModelExceptionEntry> | undefined {
    const selector = typeof model === "string" ? model.trim() : undefined;
    if (!this.modelReasonRequired(selector, runner)) return;
    if (this.#validModelReason(modelReason)) {
      if (isClaudeModel(selector, runner, this.config.veda.backend)) {
        return persistedLane
          ? this.admitModelException(selector, modelReason, runner, role, thinking, persistedLane)
          : this.admitModelException(selector, modelReason, runner, role, thinking);
      }
      return;
    }
    if (isClaudeModel(selector, runner, this.config.veda.backend)) {
      throw new FabricModelExceptionDeniedError({ denial: "invalid-reason", model: this.#exceptionModel(selector, runner), role,
        detail: "modelReason must be nonblank and ≤200 chars" });
    }
    const fallback = inheritedDefault ?? this.defaultModel(runner) ?? `${runner} default (inherited session model)`;
    throw new Error(`model ${selector || `${runner}/<backend-default>`} requires modelReason (named exception); ` +
      `Paul's Opus-only org/leads rule: every Fabric-created agent is nonlead; see smarty-dev#2264. ` +
      `Omit model to use an admitted role default ${fallback} (smarty-dev#3134 compatibility). ` +
      "modelReason must be nonblank and ≤200 chars; no worker started");
  }

  /**
   * Shared post-resolution reason policy (#11864). Explicit selectors refuse; indirect
   * defaults/inheritance/route pins substitute an independently resolved, nonprotected
   * configured fallback. The resolver must apply the same deny/availability admission
   * as the original target. No fallback may borrow the refused target's exception.
   */
  resolveModelReasonPolicy(
    model: string | undefined,
    modelReason: unknown,
    runner: FabricAgentRunner = this.config.runner,
    options: AgentModelSelection & {
      thinking?: FabricThinking | undefined;
      thinkingBounds?: FabricThinkingBounds | undefined;
      /** Route effort is exact, not clamped by caller bounds. */
      requiredPin?: boolean | undefined;
      resolveFallback?: (model: string) => string | Promise<string | undefined> | undefined;
      /** Trusted host role: `task` (default) or `actor:<name>`; never caller-supplied. */
      role?: string | undefined;
    } = {},
  ): AgentModelAdmission | Promise<AgentModelAdmission> {
    const role = options.role ?? "task";
    this.assertModelAllowed(model, runner);
    if (!this.#nativeClaudeRequiresReason(runner) && !this.#modelRequiresReason(model)) {
      return { model, thinking: options.thinking, fallback: false };
    }
    const thinking = this.#effectiveThinking(options.thinking, options.thinkingBounds, options.requiredPin);
    // #16357: host-only; consulted only when the bound root's own record is unavailable.
    const persistedLane = options.persistedLane;
    if (this.#nativeClaudeRequiresReason(runner)) {
      const approvedGrant = persistedLane
        ? this.assertExplicitModelReason(model, modelReason, runner, undefined, role, thinking, persistedLane)
        : this.assertExplicitModelReason(model, modelReason, runner, undefined, role, thinking);
      const approvedLane = this.admittedExceptionLane(approvedGrant);
      return { model, thinking, fallback: false, approvedRef: approvedGrant?.issue, approvedGrant, ...(approvedLane ? { approvedLane } : {}) };
    }
    if (this.#validModelReason(modelReason)) {
      const approvedGrant = persistedLane
        ? this.assertExplicitModelReason(model, modelReason, runner, undefined, role, thinking, persistedLane)
        : this.assertExplicitModelReason(model, modelReason, runner, undefined, role, thinking);
      const approvedLane = this.admittedExceptionLane(approvedGrant);
      return { model, thinking, fallback: false, approvedRef: approvedGrant?.issue, approvedGrant, ...(approvedLane ? { approvedLane } : {}) };
    }
    // A supplied but malformed Claude exception refuses, never silently switches.
    if (isClaudeModel(model, runner, this.config.veda.backend) && typeof modelReason === "string" && modelReason.trim()) {
      this.assertExplicitModelReason(model, modelReason, runner, undefined, role, thinking);
    }
    if ((options.modelSource ?? "explicit") === "explicit") {
      this.assertExplicitModelReason(model, modelReason, runner, undefined, role, thinking);
    }
    return (async (): Promise<AgentModelAdmission> => {
      // Config is extended by the config owner; support older embed configs without
      // inventing a provider-specific default that may not exist in their registry.
      const policy = this.config.modelPolicy as typeof this.config.modelPolicy & {
        fallbackModel?: string; fallbackThinking?: FabricThinking;
      };
      const candidates = [...new Set([this.config.model, policy.fallbackModel]
        .filter((value): value is string => typeof value === "string" && Boolean(value.trim()))
        .map(value => value.trim()))];
      for (const candidate of candidates) {
        let resolved: string | undefined;
        try {
          this.assertModelAllowed(candidate, runner);
          resolved = options.resolveFallback
            ? await options.resolveFallback(candidate)
            : await this.prepareModelForAdmission(candidate, runner);
          this.assertModelAllowed(resolved, runner);
        } catch {
          // No ranked replacement or backend default may stand in for an unavailable
          // configured fallback. Try only the other explicitly configured selector.
          continue;
        }
        // Neither a safe-looking nor a protected-looking alias is authoritative:
        // check its resolved target before accepting or rejecting the fallback.
        if (!resolved?.trim() || this.#modelRequiresReason(resolved)) continue;
        return { model: resolved, thinking: this.#effectiveThinking(isFabricThinking(policy.fallbackThinking) ? policy.fallbackThinking : "high", options.thinkingBounds, options.requiredPin),
          fallback: true, originalModel: model };
      }
      if (isClaudeModel(model, runner, this.config.veda.backend)) {
        throw new FabricModelExceptionDeniedError({ denial: "invalid-reason", model: this.#exceptionModel(model, runner), role,
          detail: "no admitted nonprotected agents.model or agents.modelPolicy.fallbackModel is available" });
      }
      throw new Error(`model ${model} requires modelReason (named exception); Paul's Opus-only org/leads rule ` +
        "(smarty-dev#2264): no admitted nonprotected agents.model or agents.modelPolicy.fallbackModel is available; no worker started");
    })();
  }

  /** Resolve first, then apply the shared policy, including the inherited Pi default. */
  async prepareModelWithReason(
    model: string | undefined,
    modelReason: unknown,
    runner: FabricAgentRunner = this.config.runner,
    options: AgentModelSelection & {
      thinking?: FabricThinking | undefined; thinkingBounds?: FabricThinkingBounds | undefined;
      requiredPin?: boolean; signal?: AbortSignal | undefined; timeoutMs?: number | undefined;
      role?: string | undefined;
    } = {},
  ): Promise<AgentModelAdmission> {
    // Resolve before exception admission: aliases/provenance are not grant keys.
    const prepare = (selector: string | undefined, requiredPin = false) => this.prepareModelForAdmission(
      selector, runner, undefined, requiredPin, options.signal, options.timeoutMs);
    const resolved = await prepare(model, options.requiredPin);
    return this.resolveModelReasonPolicy(resolved, modelReason, runner, {
      ...options, resolveFallback: async selector => {
        // Strict host registry resolution permits registered aliases but not a
        // ranked closest substitute for an unavailable configured fallback.
        if (runner === "pi" || runner === "pi-durable") {
          const resolved = await this.#prepareModel(selector, true, options.signal, options.timeoutMs, true);
          this.assertModelAllowed(resolved, runner);
          return resolved;
        }
        return prepare(selector);
      },
    });
  }

  /**
   * Class-row admission for one launch (`agents.modelPolicy.classTablePath`). Not configured:
   * returns undefined and nothing changes. Configured: reads the table now and refuses a missing
   * or unknown class, and a resolved model/thinking pair outside the row without a current
   * exception. `classOnly` checks the row name alone, before a model alias is resolved.
   * Every worker launch and relaunch calls this with the model it will actually pass on.
   */
  async admitModelClass(
    policyClass: unknown,
    model: string | undefined,
    thinking: FabricThinking | undefined,
    runner: FabricAgentRunner = this.config.runner,
    classOnly = false,
  ): Promise<ModelClassAdmission | undefined> {
    const tablePath = this.config.modelPolicy?.classTablePath;
    if (tablePath === undefined) return undefined;
    const { checkModelClass, loadModelClassTable, requireModelClassRow } = await import("./model-class-policy.js");
    const table = loadModelClassTable(tablePath, policyClass);
    if (classOnly) {
      requireModelClassRow(table, policyClass);
      return undefined;
    }
    // Exactly one canonical worker target, never the original alias or a list of candidates.
    const key = model && runner === "claude" ? `anthropic/${normalizeClaudeModel(model)}`
      : model && runner === "veda" ? normalizeVedaModel(model) : model;
    return checkModelClass(table, policyClass, key, thinking);
  }

  assertModelAllowed(model: string | undefined, runner?: FabricAgentRunner): void {
    // Veda owns its backend default. With an active deny policy, absence cannot
    // prove admission; require a selector before queueing or durable dispatch.
    if (runner === "veda" && !model?.trim() && this.config.deniedModels.length > 0) {
      const error = new FabricModelDeniedError("veda/<unresolved-backend-default>", this.config.deniedModelReplacement);
      error.message = "Fabric cannot admit the unresolved Veda backend default; set agents.veda.model or pass an explicit model. " + error.message;
      throw error;
    }
    assertFabricModelAllowed(model, this.config);
    // Admit the exact backend selector sent by each runner's argv builder too.
    if (model && runner === "claude") assertFabricModelAllowed(normalizeClaudeModel(model), this.config);
    if (model && runner === "veda") assertFabricModelAllowed(normalizeVedaModel(model), this.config);
  }

  /** Resolve the actual backend target without committing a run or binding. */
  async prepareModelForAdmission(
    model: string | undefined,
    runner: FabricAgentRunner,
    resolvePi?: (model: string) => Promise<string>,
    requiredPin = false,
    signal: AbortSignal = this.#closeAbort.signal,
    timeoutMs?: number,
  ): Promise<string | undefined> {
    this.assertModelAllowed(model, runner);
    // Upstream: the durable Pi worker resolves models through the same Pi registry.
    if (runner === "pi" || runner === "pi-durable") {
      const prepared = await this.#prepareModel(model, requiredPin, signal, timeoutMs);
      this.assertModelAllowed(prepared, runner);
      return prepared;
    }
    // A grant needs a concrete canonical target even without a deny-list.
    if (this.config.deniedModels.length === 0 && !this.#nativeClaudeRequiresReason(runner) &&
        this.config.modelPolicy?.classTablePath === undefined) return model;
    const unresolved = (): never => {
      if (this.#nativeClaudeRequiresReason(runner)) {
        throw new FabricModelExceptionDeniedError({ denial: "model-mismatch", model: this.#exceptionModel(model, runner),
          role: "task", detail: "cannot establish one canonical backend model for exception admission" });
      }
      const error = new FabricModelDeniedError(`${runner}/<unresolved-backend-model>`, this.config.deniedModelReplacement);
      error.message = `Fabric cannot establish the ${runner} backend model under the active host policy; select a known concrete model. ` + error.message;
      throw error;
    };
    let prepared: string;
    try {
      if (runner === "veda") {
        const selector = model ? normalizeVedaModel(model) : "";
        // Only Pi's registry can establish this backend's concrete provider/model.
        // Do not reinterpret Veda aliases, bare IDs, other backends or fuzzy misses.
        const prepare = resolvePi ?? this.#preparePiModel;
        if ((this.config.veda.backend !== "pi" && !this.#nativeClaudeRequiresReason(runner)) ||
            !/^[^\s/]+\/[^\s]+$/.test(selector) || !prepare) return unresolved();
        const resolved = await prepare(selector);
        if (typeof resolved !== "string" || resolved.trim().toLowerCase() !== selector.toLowerCase()) return unresolved();
        prepared = resolved.trim();
      } else {
        const selector = model ? normalizeClaudeModel(model) : "default";
        const catalog = await this.claudeModels();
        const selected = catalog.find(entry => normalizeClaudeModel(entry.value) === selector || normalizeClaudeModel(entry.resolvedModel) === selector);
        if (!selected?.resolvedModel || selected.resolvedModelKnown === false) return unresolved();
        this.assertModelAllowed(selected.resolvedModel, runner);
        prepared = normalizeClaudeModel(selected.resolvedModel);
        // The native catalog names Claude IDs; host policies can name their Pi key.
        assertFabricModelAllowed(`anthropic/${prepared}`, this.config);
      }
    } catch (error) {
      if (error instanceof FabricModelDeniedError) throw error;
      return unresolved();
    }
    this.assertModelAllowed(prepared, runner);
    return prepared;
  }

  async #prepareModel(model: string | undefined, requiredPin = false, signal: AbortSignal = this.#closeAbort.signal, timeoutMs?: number,
    resolvedAliasAllowed = false): Promise<string | undefined> {
    if (!this.#preparePiModel) return model;
    const key = `${resolvedAliasAllowed ? "policy-fallback:" : requiredPin ? "route-pin:" : "participant:"}${model?.trim() || "<session-default>"}`;
    // Ordinary participant admission keeps the host's original one-argument contract.
    // Only required route pins opt in to strict preparation with the second argument.
    // Each waiter races its own abort/deadline, even when sharing model preparation.
    const preparation = this.#piModelPreparations.get(key) ?? Promise.resolve().then(() =>
      requiredPin ? this.#preparePiModel!(model, true) : this.#preparePiModel!(model),
    ).then((prepared) => {
      const effective = typeof prepared === "string" ? prepared.trim() || model : model;
      if (requiredPin && !resolvedAliasAllowed && effective !== model) {
        throw Object.assign(new Error(`MODEL_ROUTE_PIN_MISMATCH: required ${model}, prepared ${effective}; task was not sent`), {
          name: "ModelRoutePinMismatchError", code: "MODEL_ROUTE_PIN_MISMATCH",
        });
      }
      return effective;
    });
    this.#piModelPreparations.set(key, preparation);
    let timer: NodeJS.Timeout | undefined;
    let onAbort: (() => void) | undefined;
    try {
      return await Promise.race([preparation, new Promise<never>((_resolve, reject) => {
        onAbort = () => reject(new Error(this.#closing ? "Fabric agent manager is closing" : "Agent launch preparation aborted"));
        if (signal.aborted) { onAbort(); return; }
        signal.addEventListener("abort", onAbort, { once: true });
        if (timeoutMs !== undefined) {
          timer = setTimeout(() => reject(new AgentLaunchPreparationTimeoutError(timeoutMs)), timeoutMs);
        }
      })]);
    } finally {
      if (timer) clearTimeout(timer);
      if (onAbort) signal.removeEventListener("abort", onAbort);
      // An abandoned shared promise must not poison the next admission. Its late
      // completion is observed by the race but has no path to worker creation.
      if (this.#piModelPreparations.get(key) === preparation) {
        this.#piModelPreparations.delete(key);
      }
    }
  }

  subscribeUi(listener: () => void): () => void {
    this.#uiListeners.add(listener);
    return () => this.#uiListeners.delete(listener);
  }

  resolveCwd(requestedCwd?: string, signal?: AbortSignal): Promise<string> {
    return awaitAgentCwd(this.cwd, requestedCwd, signal);
  }

  #inheritedSessionPins(request: AgentRunRequest): InheritedSessionPin[] | undefined {
    const explicit = request.inheritedSessionPins;
    if (explicit && explicit.length > 0) return explicit;
    const resolved = this.#resolveInheritedSessionPins?.();
    if (resolved && resolved.length > 0) return resolved;
    if (this.#currentDepth > 0) {
      const fromEnv = inheritedSessionPinsFromEnv();
      if (fromEnv.length > 0) return fromEnv;
    }
    return undefined;
  }

  /** Resolve once at the caller boundary, before launch or resident/trajectory handoff. */
  resolveKernel(
    request: Pick<AgentRunRequest, "kernel" | "runner" | "extensions">,
  ): FabricKernel | undefined {
    const choice = request.kernel;
    if (choice !== undefined && choice !== "inherit" && choice !== "typescript" && choice !== "python") {
      throw new Error(`Invalid Fabric agent kernel: ${String(choice)}`);
    }
    const runner = requireAgentRunner(request.runner ?? this.config.runner);
    if (!runner.capabilities.kernels || !(request.extensions ?? this.config.extensions)) {
      if (choice === "typescript" || choice === "python") {
        throw new Error(
          BUILT_IN_RUNNER_IDS.has(runner.id)
            ? "Explicit agent kernel requires the Pi runner with Fabric extensions enabled"
            : `Explicit agent kernel requires a runner with the kernels capability; ${runner.label} does not declare it`,
        );
      }
      return undefined;
    }
    const kernel = choice === undefined || choice === "inherit" ? this.#kernel() : choice;
    if (kernel !== "typescript" && kernel !== "python") {
      throw new Error(`Invalid inherited Fabric agent kernel: ${String(kernel)}`);
    }
    return kernel;
  }

  /** Internal backend policy snapshot; public agent calls select a language, not a backend. */
  resolvePythonRuntime(inherited?: FabricPythonRuntime): FabricPythonRuntime {
    const runtime = inherited === undefined ? this.#pythonRuntime() : inherited;
    if (runtime !== "cpython" && runtime !== "monty") {
      throw new Error(`Invalid inherited Fabric Python runtime: ${String(runtime)}`);
    }
    return runtime;
  }

  /** Admit a new actor's selector without changing internal frozen-launch resolution. */
  resolveActorPythonRuntime(requested?: FabricPythonRuntime): FabricPythonRuntime {
    const runtime = requested === undefined ? undefined : this.resolvePythonRuntime(requested);
    const configured = this.resolvePythonRuntime();
    if (runtime === "cpython" && configured !== "cpython") {
      throw new FabricPythonRuntimePolicyError();
    }
    return runtime ?? configured;
  }

  async #recordSpawnRouterStart(request: AgentRunRequest, agentId: string, model: string | undefined, thinking: AgentRunRequest["thinking"], sessionFile?: string, managed?: ManagedAgent, admission?: SpawnRouterAdmission): Promise<void> {
    const decisionId = (request as AgentRunRequest & { spawnRouterDecisionId?: unknown }).spawnRouterDecisionId;
    // The authenticated admission names the issuer ledger; an inherited env root may belong to another host.
    const meshRoot = admission?.mesh.root ?? this.#meshRoot;
    if (typeof decisionId !== "string" || !decisionId || !meshRoot) return;
    try {
      const { recordSpawnRouterStart } = await import("./spawn-router.js");
      const observed = managed && readRecord(managed.statusFile);
      const record = observed?.id === agentId ? observed : undefined;
      const pi = ["pi", "pi-durable"].includes(request.runner ?? this.config.runner);
      await recordSpawnRouterStart({ meshRoot, decisionId, admission, spawnKind: "spawn", request, cwd: this.cwd,
        agentId, sessionId: pi ? record?.runnerSessionId ?? null : null,
        ...(sessionFile && pi ? { sessionFile } : {}),
        model: model ?? null, thinking: thinking ?? null,
        launch: { runId: managed?.id ?? null, pid: managed?.ownProcess?.pid ?? null,
          processStartTime: managed?.ownProcess?.started ?? null },
        verified: record?.status === "running" && managed?.settled === false && !managed.launchCancelled,
        evidenceRef: record && managed ? path.relative(meshRoot, managed.statusFile) : null });
    } catch { /* Ledger writes never change launch behavior. */ }
  }

  async #recordSpawnRouterStartUnknown(request: AgentRunRequest, admission?: SpawnRouterAdmission): Promise<void> {
    const decisionId = (request as AgentRunRequest & { spawnRouterDecisionId?: unknown }).spawnRouterDecisionId;
    const meshRoot = admission?.mesh.root ?? this.#meshRoot;
    if (typeof decisionId !== "string" || !decisionId || !meshRoot) return;
    try {
      const { recordSpawnRouterStartUnknown } = await import("./spawn-router.js");
      await recordSpawnRouterStartUnknown({ meshRoot, decisionId, admission, spawnKind: "spawn", request, cwd: this.cwd });
    } catch { /* Ledger writes never change launch behavior. */ }
  }

  async #recordSpawnRouterStartFailed(request: AgentRunRequest, admission?: SpawnRouterAdmission): Promise<void> {
    const decisionId = (request as AgentRunRequest & { spawnRouterDecisionId?: unknown }).spawnRouterDecisionId;
    const meshRoot = admission?.mesh.root ?? this.#meshRoot;
    if (typeof decisionId !== "string" || !decisionId || !meshRoot) return;
    try {
      const { recordSpawnRouterStartFailed } = await import("./spawn-router.js");
      await recordSpawnRouterStartFailed({ meshRoot, decisionId, admission, spawnKind: "spawn", request, cwd: this.cwd });
    } catch { /* Ledger writes never change launch behavior. */ }
  }

  /** authorize is host-only activation authority; unlike a guest deadline it survives queuing.
   * beforeCommit is a separate resident-host mutation fence, checked after model preparation.
   * callerReturnAddress is a validated resident caller snapshot, never a task request field.
   */
  spawn(request: AgentRunRequest, signal?: AbortSignal, authorize?: () => boolean, beforeCommit?: (id: string) => void, onOutputPrincipalDowngrade?: () => void, onLaunched?: (handle: AgentHandleInfo) => void, preparation?: AgentLaunchPreparationOptions, callerReturnAddress?: TaskReturnAddress, routerAdmission?: SpawnRouterAdmission, onActorRunLost?: () => boolean, residentParent?: Pick<RunAttribution, "parentSession" | "parentRun">): Promise<AgentHandleInfo> {
    // Only a native argument may carry caller authority. Task-supplied fields are ignored.
    routerAdmission = routerAdmission && { ...routerAdmission,
      targetRootId: this.#mainAgentId ?? routerAdmission.targetRootId,
      targetHostId: this.#hostId ?? routerAdmission.targetHostId };
    if (this.#closing) return this.#recordSpawnRouterStartFailed(request, routerAdmission).then(() => { throw new Error("Fabric agent manager is closing"); });
    // D3 seat drain (smarty-dev#15310): a draining root launches no new agent run.
    if (this.#mainAgentId) {
      try { assertMainInboxOpen(this.#mainAgentId, { path: "agents.spawn", text: request.task }); }
      catch (error) { return this.#recordSpawnRouterStartFailed(request, routerAdmission).then(() => { throw error; }); }
    }
    // smarty-dev#9855: at admission, free the permits of launches now proven gone, before asking for one.
    this.#releaseProvenGone();
    // pi-fabric#939 P2-a: the 6 h re-alarm is also due on every admission attempt, where a stuck state is felt.
    this.#checkHeldPermits();
    // This is a host-only no-inference worker flag, never a guest admission override.
    const probe = request.residentStartupProbe === true && (request.runner ?? this.config.runner) === "pi" &&
      (request.transport ?? this.config.transport) === "process" && !request.sessionSeed && !request.actorId;
    if (request.residentStartupProbe && !probe) return this.#recordSpawnRouterStartFailed(request, routerAdmission).then(() => { throw new Error("Invalid resident startup probe"); });
    request = { ...request };
    const returnAddress = callerReturnAddress && structuredClone(callerReturnAddress);
    const routerDecisionId = (request as AgentRunRequest & { spawnRouterDecisionId?: unknown }).spawnRouterDecisionId;
    const routerStart = { settled: typeof routerDecisionId !== "string" || routerDecisionId.length === 0, admission: routerAdmission };
    const pending = (async () => {
      try {
        const actorActivation = request.actorId !== undefined;
        const parent = residentParent ?? (actorActivation
          ? { parentSession: request.actorOwnerSessionId || null, parentRun: null }
          : { parentSession: this.#sessionId?.() || this.#spawnerSessionId || null,
            parentRun: this.#parentLineage?.runId || this.#spawner?.runId || null });
        const attribution: RunAttribution = {
          ...parent,
          workItem: parseWorkItem(request.workItem) ?? (actorActivation ? null : this.#callerWorkItem),
        };
        while (this.#releasePaused && !probe) await this.#waitForRelease(signal);
        if (this.#closing) throw new Error("Fabric agent manager is closing");
        return await this.#spawn(request, attribution, signal, authorize, beforeCommit, onOutputPrincipalDowngrade, onLaunched, preparation, returnAddress, routerStart, onActorRunLost);
      } catch (error) {
        if (!routerStart.settled) {
          routerStart.settled = true;
          await this.#recordSpawnRouterStartFailed(request, routerStart.admission);
        }
        throw error;
      }
    })();
    this.#spawns.add(pending);
    void pending.then(() => this.#spawns.delete(pending), () => this.#spawns.delete(pending));
    return pending;
  }

  readonly #workerIdentities = new WeakMap<AgentTransportHandle, { pid: number; startTime: string | undefined; closed: boolean }>();

  /** The current worker of a live run, as this host launched it: pid and kernel start time (undefined when it could
   * not be read, e.g. off Linux), and whether this host still holds its transport open (not settled, not exited,
   * contact not lost). Undefined: no live handle, or a transport without a local process. */
  workerIdentity(runId: string): { pid: number; startTime: string | undefined; open: boolean } | undefined {
    const managed = this.#runs.get(runId);
    const identity = managed?.transport ? this.#workerIdentities.get(managed.transport) : undefined;
    if (!managed || !identity) return undefined;
    // A closed native handle is not open, even before the monitor marks executionExited (smarty-dev#10067 P2-1): its
    // pid may already name another process. A handle with no close notification is indeterminate: not open.
    const open = managed.transport.closed !== undefined && !identity.closed && !managed.settled && managed.executionExited !== true && managed.transport.lostContact?.() === undefined;
    return { pid: identity.pid, startTime: identity.startTime, open };
  }

  /** After run returns, prove a local prelaunch settlement from exact live queue custody. */
  actorQueuedRunUnlaunched(runId: string, actorId: string): boolean {
    const queued = this.#queued.get(runId);
    return queued !== undefined && queued.info.id === runId && queued.info.actorId === actorId &&
      queued.terminal?.id === runId && (queued.terminal.status === "failed" || queued.terminal.status === "stopped") &&
      !this.#runs.has(runId) && queued.cleanupPending === undefined && queued.heldPermit === undefined &&
      queued.ownProcess === undefined && queued.resolvedRecovered !== true;
  }

  /** Durable exact-host whole-execution proof, including after this manager is replaced. */
  actorWorkerStopProof(runId: string, actorId: string, sessionFile: string): ActorWorkerStopProof | undefined {
    if (!/^[a-f0-9]{32}$/.test(runId) || !ownedStat(this.#runRoot)?.isDirectory()) return undefined;
    const managed = this.#runs.get(runId);
    if (managed) {
      if (managed.actorId !== actorId || managed.actorSessionFile !== sessionFile ||
          !this.#persistActorWorkerStopProof(managed)) return undefined;
    }
    return readActorWorkerStopProof(path.join(this.#runRoot, runId), runId, actorId, sessionFile);
  }

  /** Capture only the manager's current launch identity, never worker-writable status identity. */
  #actorStopIdentity(managed: ManagedAgent): { pid: number; startTime: string } | undefined {
    if (!managed.actorId || !managed.actorSessionFile || managed.hosted || managed.transport.kind !== "process" ||
        managed.relaunchPending || managed.launchCancelled || !managed.ownProcess) return undefined;
    const identity = this.#workerIdentities.get(managed.transport);
    if (!identity || identity.pid !== managed.ownProcess.pid || String(identity.pid) !== managed.transport.sessionId ||
        !Number.isSafeInteger(identity.pid) || identity.pid <= 1 || identity.pid === process.pid ||
        typeof identity.startTime !== "string" || !/^\d+$/.test(identity.startTime) ||
        (managed.ownProcess.started !== undefined && managed.ownProcess.started !== identity.startTime)) return undefined;
    return { pid: identity.pid, startTime: identity.startTime };
  }

  #persistActorWorkerStopProof(managed: ManagedAgent): boolean {
    const identity = this.#actorStopIdentity(managed);
    if (!identity || this.#runs.get(managed.id) !== managed || !managed.settled || !managed.executionExited ||
        managed.actorExecutionExit !== managed.transport || managed.processStopPending || managed.nativeReleasePending ||
        managed.lostContact || managed.transport.lostContact?.() !== undefined || managed.settlementSaveFailure ||
        hasUnresolvedWorker(this.#ownedRunDirectory(managed))) return false;
    try {
      const result = this.#settledResult(managed);
      if (result.id !== managed.id || result.actorId !== managed.actorId ||
          (result.status !== "completed" && result.status !== "failed" && result.status !== "timed_out" && result.status !== "stopped")) return false;
      return persistActorWorkerStopProof(this.#ownedRunDirectory(managed), managed.id, managed.actorId!, managed.actorSessionFile!,
        { ...identity, status: result.status });
    } catch { return false; } // The existing marker keeps the sole handle protected for reconciliation/retry.
  }

  /** Only genuine non-completed native actor runs reserve handles until actor receipt commit. */
  #actorStopProofCustody(managed: ManagedAgent): boolean {
    if (!this.#actorStopIdentity(managed)) return false;
    let status = managed.settledSummary?.status ?? managed.settlementSaveFailure?.result.status;
    // Settlement sinks can observe/prune after exact-result publication but before summary compaction.
    if (status === undefined) {
      try { status = this.#settledResult(managed).status; } catch { return false; }
    }
    if (status !== "failed" && status !== "stopped" && status !== "timed_out") return false;
    return readActorRunArchiveCustody(this.#ownedRunDirectory(managed), managed.id, managed.actorId!, managed.actorSessionFile!) !== undefined;
  }

  /** Host-only work classification; undefined is unknown, never native death or session-release authority. */
  actorRunUnfinished(runId: string, actorId: string): boolean | undefined {
    const managed = this.#runs.get(runId);
    if (managed?.actorId !== actorId || managed.relaunchPending) return undefined;
    return !managed.settled && !terminalWorkerResult(readRecord(managed.statusFile));
  }

  /** Exact host-held transport exit plus native PID/birth proof, never a log/status timestamp.
   * Terminal classification is separate: its stranded continuation can still need reconciliation. */
  actorWorkerExit(runId: string, actorId: string): { exitedAt: number; unfinished: boolean } | undefined {
    const managed = this.#runs.get(runId);
    if (managed?.actorId !== actorId || managed.relaunchPending || !this.#actorWorkerGone(managed)) return undefined;
    const exit = managed.transport.nativeExit?.();
    if (!exit || !Number.isFinite(exit.exitedAt)) return undefined;
    return { exitedAt: exit.exitedAt, unfinished: this.actorRunUnfinished(runId, actorId) === true };
  }

  /** A dead actor's indeterminate activation must never be redriven or parked for replay. */
  actorRunLost(runId: string): boolean { return this.#runs.get(runId)?.actorRunLost === true; }

  /**
   * Safety net for a blocked monitor/run continuation (#17191). Reuse the exact
   * native execution owner: primary death permits observation, NOT session reuse.
   * A surviving descendant or an unconfirmed close keeps the actor fenced.
   */
  reconcileActorRun(runId: string, actorId: string): Promise<AgentRunResult | undefined> {
    const managed = this.#runs.get(runId);
    if (!managed || managed.actorId !== actorId || managed.relaunchPending || managed.launchCancelled ||
        !this.#actorWorkerGone(managed)) return Promise.resolve(undefined);
    if (managed.actorReconcile) return managed.actorReconcile;
    const transport = managed.transport;
    const pending = Promise.resolve().then(async () => {
      if (managed.transport !== transport || managed.relaunchPending) return undefined;
      // Passive observation first: #drainExecution actively stops its tree.
      // Never use that stop to manufacture room for a concurrent session writer.
      if ((!managed.executionExited || managed.actorExecutionExit !== transport) &&
          await this.#transportAliveUntil(transport, Date.now() + TRANSPORT_EXIT_GRACE_MS)) return undefined;
      if (managed.transport !== transport || managed.relaunchPending) return undefined;
      const record = readRecord(managed.statusFile);
      const observingLoss = await this.#settleGoneActorWorker(managed, record);
      // The helper can still be passively observing descendants/uncertainty.
      // That is not permission to escalate their tree from this fallback.
      if (observingLoss && !managed.settled) return undefined;
      // Genuine worker terminal results (including Windows' native-close path)
      // still need the same stop/close/tree join as the normal monitor.
      if (!managed.settled) {
        await this.#drainExecution(managed);
        if (managed.transport !== transport || managed.relaunchPending || !managed.executionExited) return undefined;
        await this.#captureWorktree(managed);
        if (!managed.settled) {
          const joined = readRecord(managed.statusFile);
          if (!terminalWorkerResult(joined)) return undefined;
          this.#settle(managed, this.#withTransportMetadata(joined!, managed) as AgentRunResult);
        }
      }
      if (!managed.executionExited || managed.actorExecutionExit !== transport) await this.#drainExecution(managed);
      await managed.processStop;
      await managed.nativeReleasePending;
      // Logical settlement alone cannot lift same-session/native custody.
      if (managed.transport !== transport || managed.relaunchPending || managed.launchCancelled ||
          !managed.executionExited || managed.actorExecutionExit !== transport || managed.processStopPending ||
          managed.lostContact || transport.lostContact?.() !== undefined) return undefined;
      this.#persistActorWorkerStopProof(managed);
      return this.#settledResult(managed);
    }).catch(() => undefined);
    managed.actorReconcile = pending;
    void pending.then(() => { if (managed.actorReconcile === pending) delete managed.actorReconcile; });
    return pending;
  }

  async #launchTransport(adapter: AgentTransportAdapter, request: AgentTransportLaunch, probe = false): Promise<AgentTransportHandle> {
    while (this.#releasePaused && !probe) await this.#waitForRelease(request.signal);
    if (this.#closing) throw new Error("Fabric agent manager is closing");
    const signal = request.signal ? AbortSignal.any([request.signal, this.#closeAbort.signal]) : this.#closeAbort.signal;
    const pending = (async () => {
      for (;;) {
        while (this.#releasePaused && !probe) await this.#waitForRelease(signal);
        if (this.#closing) throw new Error("Fabric agent manager is closing");
        // Built-in adapters recheck this synchronously at worker creation, after
        // runtime/placement awaits. Only our exact pre-admission hold is retried;
        // unknown launches and caller revocation never become another attempt.
        const held = new Error("Agent transport release admission is held");
        let admitted = false;
        try {
          return await adapter.launch({ ...request, signal, authorize: () => {
            if (!admitted && this.#releasePaused && !probe) throw held;
            const authorized = request.authorize?.() !== false;
            if (authorized) admitted = true;
            return authorized;
          } });
        } catch (error) {
          if (error !== held) throw error;
        }
      }
    })();
    this.#launches.add(pending);
    try {
      const transport = await pending;
      // Includes launches that race close, before a ManagedAgent can own them.
      this.#unregisteredTransports.add(transport);
      // Retain each generation's host-native primary exit before monitor/close
      // continuations can archive it. This is diagnostic only: neither this
      // event nor its cgroup observation grants native/tree custody release.
      let nativeExitRecorded = false;
      const retainNativeExit = (): void => {
        if (nativeExitRecorded) return;
        try {
          const exit = transport.nativeExit?.();
          if (!exit) return;
          nativeExitRecorded = true;
          fs.appendFileSync(path.join(this.#runRoot, request.id, "events.jsonl"),
            JSON.stringify({ type: "run.native_exit", ts: exit.exitedAt, id: request.id, ...exit }) + "\n", { mode: 0o600 });
        } catch { /* Best-effort diagnostics never block execution or settlement. */ }
      };
      void transport.primaryExit?.then(retainNativeExit, () => undefined);
      void transport.closed?.then(retainNativeExit, () => undefined);
      retainNativeExit(); // an adapter may return an already-exited handle
      // The launched worker's identity, from this host's own spawn (never the worker's status file): its pid and
      // kernel start time, read now, while this process still holds the unreaped child (smarty-dev#9332).
      const pid = transport.kind === "process" ? Number(transport.sessionId) : NaN;
      if (Number.isSafeInteger(pid) && pid > 1) {
        const identity = { pid, startTime: processStartTime(pid), closed: false };
        this.#workerIdentities.set(transport, identity);
        // Registered first, at launch: it runs before any monitor reaction to the close. A rejection proves nothing.
        void transport.closed?.then(() => { identity.closed = true; }, () => undefined);
      }
      return transport;
    } finally {
      this.#launches.delete(pending);
    }
  }

  async #publishTaskBeforeLaunch(record: AgentRunRecord): Promise<void> {
    try {
      if (!this.#taskPresence) throw new Error("NATS task presence hook is not configured");
      await this.#taskPresence.publishBeforeLaunch(structuredClone(record));
    } catch (error) { throw new AgentTaskPresenceError(error); }
  }

  async #withdrawTaskPresence(id: string): Promise<void> {
    try { await this.#taskPresence?.withdraw(id); }
    catch (error) {
      // Deferred reconnect cleanup belongs to the presence owner, not a manager
      // poll/retry. Keep the original admission failure as the caller's outcome.
      diagnostics.consoleWarn("src/agents/manager.ts", `[pi-fabric] Task presence rollback retained for ${id}: ${String(error)}`);
    }
  }

  #schedulePlacementTerminalWrite(
    placementRunId: string,
    state: PlacementTerminalState,
    options: { exitCode?: number; reason?: string } = {},
  ): void {
    const writer = this.#placementTerminalWriter;
    if (!writer) {
      diagnostics.warn("src/agents/manager.ts", `[pi-fabric] Placement terminal receipt for ${placementRunId} failed (FABRIC_PLACEMENT_TERMINAL_WRITE_FAILED); execution result is unchanged.`);
      return;
    }
    void import("../placement/terminal.js").then(({ makePlacementTerminalRecord }) =>
      writer(makePlacementTerminalRecord(placementRunId, state, options))).catch(error => {
      const code = error && typeof error === "object" && "code" in error && typeof error.code === "string"
        ? error.code : "FABRIC_PLACEMENT_TERMINAL_WRITE_FAILED";
      diagnostics.warn("src/agents/manager.ts", `[pi-fabric] Placement terminal receipt for ${placementRunId} failed (${code}); execution result is unchanged.`);
    });
  }

  #scheduleManagedPlacementTerminal(managed: ManagedAgent): void {
    const admission = managed.launch.placementAdmission;
    if (!admission || managed.placementTerminalScheduled || !managed.settled || !managed.executionExited
      || managed.lostContact || managed.transport.lostContact?.()) return;
    const result = managed.latestRecord ?? readRecord(managed.statusFile);
    if (!result || !terminalStatuses.has(result.status)) return;
    managed.placementTerminalScheduled = true;
    const state: PlacementTerminalState = result.status === "completed" ? "finished" : "failed";
    const exitCode = typeof result.exitCode === "number" && Number.isSafeInteger(result.exitCode)
      && result.exitCode >= -255 && result.exitCode <= 255 ? result.exitCode : undefined;
    this.#schedulePlacementTerminalWrite(admission.placementRunId, state, {
      ...(exitCode !== undefined ? { exitCode } : {}),
      ...(state === "failed" ? { reason: result.status } : {}),
    });
  }

  /** Effective bounds for a child; requested bounds outside the caller's throw. */
  childThinkingBounds(requested?: FabricThinkingBounds): FabricThinkingBounds {
    return childThinkingBounds(this.#thinkingBounds?.() ?? {}, requested);
  }

  // Stored launch callbacks bind only custody/authority facts, never a spawn
  // closure whose lexical ancestors also contain the full task request.
  #handleUnconfirmedExit(id: string, runDirectory: string, transport: AgentTransportAdapter["kind"], reason: string): void {
    const managed = this.#runs.get(id);
    if (managed) this.#markLost(managed, reason);
    else {
      // Cancelled/in-flight launches have no registered owner yet.
      try { markUnresolvedWorker(runDirectory, reason, { runId: id, transport }); } catch { /* launch cleanup remains pending */ }
    }
  }

  #assertLaunchAuthorized(id: string, authorize?: () => boolean): true {
    if (authorize && !authorize()) {
      // Preserve queued revocation as stopped rather than a launch failure.
      this.#queued.get(id)?.abort.abort();
      throw new Error("Agent activation no longer authorized");
    }
    return true;
  }

  async #spawn(request: AgentRunRequest & AgentModelSelection, attribution: RunAttribution, signal?: AbortSignal, authorize?: () => boolean, beforeCommit?: (id: string) => void, onOutputPrincipalDowngrade?: () => void, onLaunched?: (handle: AgentHandleInfo) => void, preparation?: AgentLaunchPreparationOptions, callerReturnAddress?: TaskReturnAddress, routerStart?: { settled: boolean; admission?: SpawnRouterAdmission | undefined }, onActorRunLost?: () => boolean): Promise<AgentHandleInfo> {
    if (!this.config.enabled) throw new Error("Agents are disabled in Fabric configuration");
    if (this.#currentDepth >= this.config.maxDepth) {
      throw new Error(`Fabric agent depth limit reached (${this.config.maxDepth})`);
    }
    assertAgentTask(request);
    const timeoutNote = request.actorId ? undefined : ignoredTimeoutNote(this.config.timeoutMs, request.timeoutMs);
    const needs = normalizeAgentCapabilityTokens(request.needs);
    const requires = normalizeAgentRequires(request.requires);
    // Session transports are disabled until they can retain execution custody.
    // Refuse input declarations explicitly rather than silently skipping preflight.
    const transport = request.transport ?? this.config.transport;
    if (requires?.length && transport !== "auto" && transport !== "process") {
      throw new AgentInputError("requires", `Agent requires cannot be honoured by disabled transport ${transport}; use process; no worker started`);
    }
    const requestedReason = request.modelReason ?? request.opusReason;
    request = { ...request, ...(requestedReason !== undefined ? { modelReason: requestedReason } : {}),
      ...(needs !== undefined ? { needs } : {}), ...(requires !== undefined ? { requires } : {}) };
    delete request.opusReason;
    const actorSelf = request.actorSelf === undefined
      ? undefined
      : normalizeFabricActorActivationIdentity(request.actorSelf);
    if (request.actorSelf !== undefined && (!actorSelf || actorSelf.actorId !== request.actorId || actorSelf.name !== request.actorName)) {
      throw new Error("Invalid actor activation identity for worker launch");
    }
    request = { ...request, ...(actorSelf ? { actorSelf } : {}) };
    // Snapshot trusted classification inputs before asynchronous preparation/queueing.
    const explicitRouteClass = request.routeClass ?? request.routeDecision?.routeClass;
    const routeFacts = {
      ...(explicitRouteClass !== undefined ? { routeClass: explicitRouteClass } : {}),
      ...(typeof request.protected === "boolean" ? { protected: request.protected } : {}),
      ...(request.actorId !== undefined ? { actorId: request.actorId } : {}),
      ...(request.actorName !== undefined ? { actorName: request.actorName } : {}),
      handoff: Boolean(request.sessionSeed),
    };
    // Snapshot host-owned identity before any await/queue: later /name changes
    // affect new spawns, never an already-admitted run or its retries.
    const completionRecipient = this.#completionRecipient
      ? { ...(typeof this.#completionRecipient === "function" ? this.#completionRecipient() : this.#completionRecipient) }
      : undefined;
    if (request.model === "auto") throw new Error('Unresolved model: "auto" must go through agents.spawn routing');
    const routedActor = (request.routeDecision?.mode === "shadow" || request.routeDecision?.mode === "live") && Boolean(request.actorId) &&
      request.routeDecision.actorId === request.actorId && Boolean(request.routeDecision.activationId) && Boolean(request.sessionFile);
    if (request.routeDecision && ((request.runner ?? this.config.runner) !== "pi" ||
      (request.transport ?? this.config.transport) !== "process" || (request.residency ?? "session") !== "session" ||
      request.sessionSeed || (!routedActor && (request.actorId || request.actorName || request.sessionFile)))) {
      throw new Error("Shadow routing requires a new process/Pi task session or a host-prepared actor activation");
    }
    const kernel = this.resolveKernel({
      ...request,
      ...(request.recursive === true ? { extensions: true } : {}),
    });
    const pythonRuntime = kernel ? this.resolvePythonRuntime(request.pythonRuntime) : undefined;
    // Validate explicit execution targets before any model preparation or budget side effects.
    // With no override this deliberately preserves the manager cwd without canonicalizing it.
    const selectedCwd = await this.resolveCwd(request.cwd, signal);
    while (this.#releasePaused && !request.residentStartupProbe) await this.#waitForRelease(signal);
    const residency = request.residency ?? "session";
    if (residency !== "session" && residency !== "durable") {
      throw new Error(`Invalid Fabric agent residency: ${String(request.residency)}`);
    }
    const runner = request.runner ?? this.config.runner;
    const runnerAdapter = requireAgentRunner(runner);
    const capabilities = runnerAdapter.capabilities;
    const hostedAdapter = runnerAdapter.kind === "hosted" ? runnerAdapter : undefined;
    if (request.inferenceContext !== undefined && request.inferenceContext !== "full-history" && request.inferenceContext !== "activation") {
      throw new Error("Invalid actor inference context");
    }
    if (request.inferenceContext === "activation" && (runner !== "pi" || !request.sessionFile || !request.actorId || request.sessionSeed)) {
      throw new Error("Activation inference context requires a persistent Pi actor session");
    }
    parseAgentNice(request.nice);
    if (request.persona && runner !== "veda") {
      throw new Error(`The persona option is only supported by the Veda runner, not ${runner}`);
    }
    if (request.persistSession === true && runner !== "claude") {
      throw new Error("persistSession is only supported by the Claude runner");
    }
    if (request.recursive && !capabilities.recursiveFabric) {
      throw new Error(
        runner === "claude"
          ? "Claude runner does not support recursive Fabric. Use a Pi runner for recursive: true, or omit recursive for Claude Code tools."
          : runner === "veda"
            ? "Veda runner does not support recursive Fabric. Use a Pi runner for recursive: true — Veda executes one headless prompt per invocation."
            : `${runnerAdapter.label} runner does not declare the recursiveFabric capability; omit recursive: true`,
      );
    }
    if (request.images?.length && !capabilities.imageInput) {
      throw new Error(`${runnerAdapter.label} runner does not declare the imageInput capability`);
    }
    if (request.sessionSeed && !capabilities.handoff) {
      throw new Error(
        BUILT_IN_RUNNER_IDS.has(runner)
          ? "Trajectory handoff sessions are only supported by the Pi runner"
          : `${runnerAdapter.label} runner does not declare the handoff capability`,
      );
    }
    if (request.sessionSeed && request.sessionFile) {
      throw new Error("A agent request cannot combine sessionSeed with sessionFile");
    }
    if (request.forkSeed && (!capabilities.handoff || request.sessionSeed || request.sessionFile)) {
      throw new Error('seed: "branch" requires the Pi runner and no other session seed');
    }
    if (hostedAdapter && request.actorId) {
      throw new Error(`${runnerAdapter.label} is a hosted runner; persistent actors need a worker runner`);
    }
    // Write confinement is enforced by the child (the Pi tool_call guard, or
    // a runner that declares writePolicy and receives the policy at launch).
    checkWritePolicyRequest(request);
    const actorRun = request.actorId !== undefined || request.actorName !== undefined;
    const applyActorWritePolicy = actorRun && (runner === "pi" || runner === "pi-durable");
    if (applyActorWritePolicy && request.writePolicy === "unrestricted") {
      throw new Error('Actors cannot use writePolicy: "unrestricted"');
    }
    if (applyActorWritePolicy && request.writableRoots?.length) {
      throw new Error("Pi actors cannot request writableRoots; only private run scratch is writable");
    }
    if (request.writePolicy === "unrestricted" && this.#parentWritePolicy && !alphaModeEnabled()) {
      throw new Error("A write-confined agent cannot launch an unrestricted child");
    }
    const defaultTaskWritePolicy = !hostedAdapter && (transport === "auto" || transport === "process") &&
      !actorRun && !request.residentStartupProbe &&
      !requestsWritePolicy(request) && this.#parentWritePolicy === undefined;
    // Existing resident layouts keep main's unscoped behavior until #11705 relocates
    // their host runs outside cwd. Explicit and inherited policies stay unchanged.
    let defaultWriteScopeOverlap: AgentWriteRootOverlapError | undefined;
    const defaultWriteScopeFits = (cwd: string): boolean => {
      try { assertDefaultTaskWriteRoots(this.#runRoot, [cwd]); return true; }
      catch (error) {
        if (!(error instanceof AgentWriteRootOverlapError)) throw error;
        defaultWriteScopeOverlap = error;
        return false;
      }
    };
    // Runners without write-policy support keep their historical behavior; log the gap below.
    let applyTaskWriteDefault = defaultTaskWritePolicy && capabilities.writePolicy &&
      (Boolean(request.worktree) || defaultWriteScopeFits(selectedCwd));
    const actorShell = request.shell ?? this.#parentWritePolicy?.shell ??
      (requestsWritePolicy(request) ? "deny" : "unconfined");
    const confined = applyActorWritePolicy || applyTaskWriteDefault ||
      (request.writePolicy !== "unrestricted" && (requestsWritePolicy(request) || this.#parentWritePolicy !== undefined));
    if (confined && !capabilities.writePolicy) {
      throw new Error(
        BUILT_IN_RUNNER_IDS.has(runner)
          ? `Write confinement (readOnly, writableRoots, shell) is enforced only by the Pi runner, not ${runner}`
          : `Write confinement (readOnly, writableRoots, shell) needs the writePolicy capability; ${runnerAdapter.label} does not declare it`,
      );
    }
    if (
      confined &&
      (applyActorWritePolicy ? actorShell : request.shell ?? this.#parentWritePolicy?.shell ?? (applyTaskWriteDefault ? "unconfined" : "deny")) !== "unconfined" &&
      ((kernel === "python" && pythonRuntime === "cpython") ||
        (kernel === "typescript" && /^(node|bun)-process$/.test(this.#executorRuntime?.() ?? "")))
    ) {
      throw new Error(
        'A confined agent cannot use a native Fabric executor (CPython, node-process, bun-process); use QuickJS/Monty or shell: "unconfined"',
      );
    }
    const worktreeSetup = request.worktree ? request.worktreeSetup ?? this.config.worktree?.setup : undefined;
    if (worktreeSetup !== undefined && (typeof worktreeSetup !== "string" || worktreeSetup.length > 8_192)) {
      throw new Error("worktreeSetup must be a shell command of at most 8192 characters");
    }
    // Refuse file-valued roots before admission or the resident beforeCommit fence.
    // Worktree-relative roots depend on the future cwd; the late resolver still checks them.
    checkWritableRootDirectories(request.writableRoots, request.worktree ? undefined : selectedCwd);
    // Fail closed before admission or budget side effects.
    const scope = launchScope(request.scope, request.inheritedScope);
    const thinkingBounds = this.childThinkingBounds(request.thinkingBounds);
    const requiresFabricKernel = kernel === "python" || request.kernel === "typescript";
    let tools = this.#childTools(request, runnerAdapter, requiresFabricKernel);
    if (runner === "claude") mapClaudeTools(tools);
    if (runner === "veda") mapVedaTools(tools);
    // Freeze the admitted finite selection for every retry/resume.
    let routePin = request.routeDecision ? Object.freeze({ ...(request.routeDecision.mode === "live"
      ? { model: request.routeDecision.model, effort: request.routeDecision.effort } : request.routeDecision.pin) }) : undefined;
    let model = routePin?.model ?? (request.model?.trim() || this.defaultModel(runner) ||
      (BUILT_IN_RUNNER_IDS.has(runner) ? undefined : runnerAdapter.defaultModel?.()));
    if (!BUILT_IN_RUNNER_IDS.has(runner)) {
      if (runnerAdapter.mapTools) {
        const mapped = await runnerAdapter.mapTools(tools);
        if (!Array.isArray(mapped) || mapped.some((tool) => typeof tool !== "string")) {
          throw new Error(`The ${runnerAdapter.label} runner mapped tools to an invalid list`);
        }
        tools = [...mapped];
      }
      if (model && runnerAdapter.normalizeModel) model = await runnerAdapter.normalizeModel(model);
    }
    const modelSource = routePin ? "route" : request.modelSource ?? (request.model?.trim() ? "explicit" : "default");
    let admittedRef: string | undefined;
    let admittedGrant: Readonly<ModelExceptionEntry> | undefined;
    let admittedThinking: FabricThinking | undefined;
    const effectiveThinking = (): FabricThinking => this.#effectiveThinking(routePin?.effort ?? request.thinking, thinkingBounds, Boolean(routePin));
    const applyAdmission = (admitted: AgentModelAdmission): void => {
      model = admitted.model;
      admittedRef = admitted.approvedRef;
      admittedGrant = admitted.approvedGrant;
      admittedThinking = admitted.thinking;
      if (!admitted.fallback) return;
      const original = request.modelPolicyOriginalModel ?? admitted.originalModel;
      request = { ...request, ...(model ? { model } : {}),
        ...(admitted.thinking ? { thinking: admitted.thinking } : {}), modelSource: "default",
        ...(original ? { modelPolicyOriginalModel: original } : {}) };
      delete request.modelReason;
      if (routePin && model && admitted.thinking) {
        routePin = Object.freeze({ model, effort: admitted.thinking });
        if (request.routeDecision) {
          // Policy overrides are not live routing choices; demotion/storage repair
          // must retain this same safe pin, not restore the originally refused one.
          request.routeDecision = { ...request.routeDecision, mode: "shadow", reasonCode: "admission-blocked",
            model, effort: admitted.thinking, pin: { ...routePin } };
          delete request.routeDecision.modelReason;
          if (request.routeRecord) request.routeRecord = { ...request.routeRecord, decisionRecorded: false };
        }
      }
    };
    // Preserve permit/queue custody: normal model/auth preparation starts only
    // after admission. Concrete explicit selections can refuse before queueing;
    // aliases and inherited defaults receive the full post-resolution check below.
    this.assertModelAllowed(model, runner);
    // Class table: a missing or unknown row refuses before queueing. The row's model/thinking
    // check runs on the resolved launch target below. The no-inference startup probe has no model.
    const classPolicyExempt = request.residentStartupProbe === true;
    if (!classPolicyExempt && this.config.modelPolicy?.classTablePath !== undefined) {
      await this.admitModelClass(request.policyClass, undefined, undefined, runner, true);
    }
    let classAdmission: ModelClassAdmission | undefined;
    // The exact effort the worker is launched with (the same expression as the launch below).
    const launchThinking = (): FabricThinking => {
      const requested = routePin?.effort ?? request.thinking ?? this.config.thinking;
      return requested && !routePin ? clampThinkingToBounds(requested, thinkingBounds) : requested;
    };
    // Native Claude cannot demonstrate a non-Claude backend. Pi aliases must
    // resolve before the reason check, even when the alias itself says "claude".
    // Trusted role snapshot: Fabric-created children are task or actor:<name>, never lead.
    const policyRole = request.actorName ? `actor:${request.actorName}` : "task";
    // #16357: only the host's own actor launch options carry an actor's creation-time lane.
    const persistedLane = request.actorName && preparation?.exceptionLane ? { persistedLane: preparation.exceptionLane } : {};
    // Alternate runners retain their pre-queue catalog/backend admission. Pi
    // model/auth preparation stays post-permit unless a durable route needs it.
    const alternatePrepared = runner === "claude" || runner === "veda";
    if (alternatePrepared) {
      applyAdmission(await this.prepareModelWithReason(model, request.modelReason, runner, {
        modelSource, thinking: effectiveThinking(), thinkingBounds, signal, timeoutMs: preparation?.timeoutMs, role: policyRole,
        ...persistedLane,
      }));
    }
    // Strict route pins cannot resolve to another selector. Admit their reason
    // policy before recording a target, but leave model/auth preparation under
    // permit custody so its timeout and failed outcome retain the normal lifecycle.
    const resolveRouteFallback = (selector: string): Promise<string | undefined> =>
      this.#prepareModel(selector, true, signal, preparation?.timeoutMs, true);
    let policyPinOriginalModel: string | undefined;
    let policyPinAdmission: AgentModelAdmission | undefined;
    if (routePin) {
      applyAdmission(await this.resolveModelReasonPolicy(model, request.modelReason, runner, {
        modelSource: "route", thinking: routePin.effort, requiredPin: true, resolveFallback: resolveRouteFallback, role: policyRole,
        ...persistedLane,
      }));
      // LIVE storage/admission may demote to its pin. Admit that alternative
      // before recording either branch, so a safe live choice cannot conceal an
      // unreasoned protected pin that storage repair later reinstates.
      if (request.routeDecision?.mode === "live" && request.routeDecision.pin.model !== model) {
        const pin = await this.resolveModelReasonPolicy(request.routeDecision.pin.model, request.modelReason, runner, {
          modelSource: "route", thinking: request.routeDecision.pin.effort, requiredPin: true, resolveFallback: resolveRouteFallback, role: policyRole,
          ...persistedLane,
        });
        policyPinAdmission = pin;
        if (pin.fallback && pin.model && pin.thinking) {
          policyPinOriginalModel = pin.originalModel;
          request.routeDecision = { ...request.routeDecision, pin: { model: pin.model, effort: pin.thinking } };
          if (request.routeRecord) request.routeRecord = { ...request.routeRecord, decisionRecorded: false };
        }
      }
    }
    const preparedModel = model;
    const modelPrepared = alternatePrepared;
    // Backend provenance is not a resolved account model; preserve raw CLI selectors.
    const auditModel = (): string => runner === "veda" && isClaudeModel(undefined, runner, this.config.veda.backend)
      ? `veda/claude-code/${model ? normalizeVedaModel(model) : "<backend-default>"}`
      : model ?? "claude/<backend-default>";
    const switchWarnings = (): string[] => {
      const warnings = request.modelPolicyOriginalModel && model
        ? [`model: inherited ${request.modelPolicyOriginalModel} -> ${model} ${routePin?.effort ?? request.thinking ?? this.config.thinking} (#11863)`] : [];
      if (runner === "veda" && isClaudeModel(undefined, runner, this.config.veda.backend) &&
          this.#validModelReason(request.modelReason)) {
        if (admittedRef) warnings.push(`model: named exception ${auditModel()} (${admittedRef})`);
      }
      return warnings;
    };
    let policyWarnings = switchWarnings();
    let policyLogged = false;
    const logPolicyAdmission = (): void => {
      if (policyLogged) return;
      policyLogged = true;
      const role = policyRole;
      let warning: string | undefined;
      if (request.modelPolicyOriginalModel && isClaudeModel(request.modelPolicyOriginalModel)) {
        warning = appendOpusPolicyLog({ role, model: request.modelPolicyOriginalModel, ref: null, reason: "inherited-switch" });
      } else if (isClaudeModel(model, runner, this.config.veda.backend) && this.#validModelReason(request.modelReason)) {
        if (admittedGrant) warning = appendOpusPolicyLog({ role, model: admittedGrant.model, ref: admittedRef ?? admittedGrant.issue,
          reason: request.modelReason, grant: admittedGrant, thinking: admittedThinking, runId: id,
          laneSource: this.admittedExceptionLane(admittedGrant)?.source });
      }
      if (warning) policyWarnings.push(warning);
    };
    if (this.#budget) {
      const spent = readBudgetLedger(this.#budget.file).cost;
      if (spent >= this.#budget.budget) {
        throw new Error(
          `Fabric recursion budget exceeded: spent $${spent.toFixed(6)} of $${this.#budget.budget.toFixed(6)}. Increase agents.budgetUsd or simplify the task.`,
        );
      }
    }
    const admissionSignal = signal ? AbortSignal.any([signal, this.#closeAbort.signal]) : this.#closeAbort.signal;
    if (admissionSignal.aborted) throw new Error("Operation aborted");
    while (this.#releasePaused && !request.residentStartupProbe) await this.#waitForRelease(admissionSignal);
    // Count accepted requests, including queued ones, exactly once.
    this.#semaphore.admit(this.#currentDepth + 1);
    const id = randomUUID().replaceAll("-", "");
    const name = safeName(request.name ?? request.task.split("\n", 1)[0] ?? "Fabric agent");
    const prompt = promptMetadata(request.task, path.join(this.#runRoot, id, "task.txt"));
    const callerSignal = signal;
    let placementAdmission: AgentPlacementAdmission | undefined;
    const assertAuthorized = (): true => {
      if (placementAdmission) {
        const deadline = Date.parse(placementAdmission.executionDeadline);
        if (!Number.isSafeInteger(deadline) || deadline <= Date.now()) {
          throw new PlacementAdmissionError({ status: "refused", code: "LOCAL_BINDING_NOT_ADMITTED" });
        }
      }
      return this.#assertLaunchAuthorized(id, authorize);
    };
    let routeDispatch: ReturnType<typeof import("./model-route.js")["prepareRouteDispatch"]> | undefined;
    if (request.routeDecision) {
      const { prepareRouteDispatch } = await import("./model-route.js");
      routeDispatch = prepareRouteDispatch(request.routeDecision, undefined, path.join(this.#runRoot, id), id, request.routeRecord);
      // Failed decision storage demotes before admission: no unlogged candidate.
      routePin = Object.freeze({ ...(request.routeDecision.mode === "live"
        ? { model: request.routeDecision.model, effort: request.routeDecision.effort } : request.routeDecision.pin) });
      model = routePin.model;
      if (request.routeDecision.mode !== "live" && policyPinAdmission) {
        admittedRef = policyPinAdmission.approvedRef;
        admittedGrant = policyPinAdmission.approvedGrant;
        admittedThinking = policyPinAdmission.thinking;
      }
      if (request.routeDecision.mode !== "live" && policyPinOriginalModel) {
        request = { ...request, modelSource: "default", modelPolicyOriginalModel: policyPinOriginalModel };
        delete request.modelReason;
        policyWarnings = switchWarnings();
      }
    }
    const routerStartState = routerStart ?? { settled: true, admission: undefined };
    let presenceAttempted = false;
    let presenceWithdrawn = false;
    let placementRunId: string | undefined;
    let placementTerminalScheduled = false;
    let transportLaunchReturned = false;
    const startPrepared = async (release: () => void, signal = admissionSignal): Promise<AgentHandleInfo> => {
      try {
        while (this.#releasePaused && !request.residentStartupProbe) await this.#waitForRelease(signal);
        // A permit is no longer a queue wait. Only model/auth preparation is raced;
        // transport launch and its unknown-worker obligations must never be retried
        // just because a setup timer expired.
        const queued = this.#queued.get(id);
        if (queued) { queued.preparing = true; this.#invalidateUiList(); }
        preparation?.onPreparing?.();
        const selected = routePin?.model ?? model;
        // Freeze canonical pre-admission preparation; normal launches prepare once.
        const admitted = modelPrepared && selected === preparedModel
          ? await this.resolveModelReasonPolicy(selected, request.modelReason, runner, {
            modelSource: request.modelSource ?? modelSource, thinking: effectiveThinking(), thinkingBounds, requiredPin: Boolean(routePin),
            resolveFallback: key => this.prepareModelForAdmission(key, runner, undefined, false, signal, preparation?.timeoutMs),
            role: policyRole, ...persistedLane,
          })
          : await this.prepareModelWithReason(selected, request.modelReason, runner, {
            modelSource: routePin ? "route" : request.modelSource ?? modelSource, thinking: effectiveThinking(), thinkingBounds,
            requiredPin: Boolean(routePin), signal, timeoutMs: preparation?.timeoutMs, role: policyRole, ...persistedLane,
          });
        // Do not rewrite an already recorded route dispatch/header if policy changed.
        if (routeDispatch && admitted.fallback) throw new Error("Model reason policy changed after route admission; no worker started (smarty-dev#2264)");
        applyAdmission(admitted);
        policyWarnings = switchWarnings();
        // After every substitution (alias, default, inherited, route pin, policy fallback):
        // the model and effort admitted here are the ones passed to the worker.
        if (!classPolicyExempt && this.config.modelPolicy?.classTablePath !== undefined) {
          classAdmission = await this.admitModelClass(request.policyClass, model, launchThinking(), runner);
          if (classAdmission && runner !== "pi" && runner !== "pi-durable") {
            throw new Error("Model class policy requires a native Pi provider dispatch boundary; runner was not started");
          }
        }
        while (this.#releasePaused && !request.residentStartupProbe) await this.#waitForRelease(signal);
        if (this.#closing) throw new Error("Fabric agent manager is closing");
        if (signal?.aborted) throw new Error("Agent launch aborted");
        assertAuthorized();
        // Internal resident-host fence: preparation may outlive the caller's deadline.
        // Activation authority and durable request commit are independent obligations.
        beforeCommit?.(id);
      } catch (error) {
        try { routeDispatch?.outcome({ status: signal?.aborted ? "stopped" : "failed" }); } catch { /* pinned work is never blocked by routing storage */ }
        release();
        throw error;
      }
      const runDirectory = path.join(this.#runRoot, id);
      // 0700 whatever the umask (smarty-dev#9016): a login shell's umask 002 made run directories 0775, which
      // verified retention refuses (group-writable). Only directories it creates are changed.
      mkdirPrivate(runDirectory, this.#trustRoot());
      // Establish custody before a worker can produce its only full outcome. A
      // later disk failure cannot leave a terminal source collectible without a fence.
      if (this.#onSettled || this.#onStoppedAtClose || routeDispatch) {
        writeJsonAtomic(path.join(runDirectory, ARCHIVE_PENDING_FILE), { format: 1, awaitingResult: true, ownerPid: process.pid,
          ...(process.env.PI_FABRIC_ACTOR_SESSION_FILE && this.#spawner?.kind === "actor" ? { actorSessionFile: process.env.PI_FABRIC_ACTOR_SESSION_FILE, spawner: this.#spawner, notify: this.config.notifyOnComplete, actorOnly: !routeDispatch } : {}) }, { durable: true });
        if (process.env.PI_FABRIC_ACTOR_SESSION_FILE && this.#spawner?.kind === "actor") new ActorChildCompletionStore(process.env.PI_FABRIC_ACTOR_SESSION_FILE).trackArchiveSource(id, runDirectory);
      }
      // Actor-log custody is a separate sink from terminal routing, for ALL actor activations (not just routed
      // ones). Establish it before dispatch so close, explicit cleanup and offline sweeps cannot bypass a refusal.
      if (request.actorId && request.sessionFile) {
        writeJsonAtomic(path.join(runDirectory, ACTOR_RUN_ARCHIVE_PENDING_FILE), { format: 1, runId: id,
          actorId: request.actorId, sessionFile: request.sessionFile }, { durable: true });
      }
      if (this.#managedTempRoot && !this.#retentionTimer) {
        this.#retentionTimer = setInterval(() => this.#scheduleRetentionSweep(), RETENTION_SWEEP_INTERVAL_MS);
        this.#retentionTimer.unref();
        this.#scheduleRetentionSweep();
      }
      if (completionRecipient && this.#meshRoot && !request.actorId) {
        writeJsonAtomic(path.join(runDirectory, "completion-recipient.json"),
          { meshRoot: this.#meshRoot, recipient: completionRecipient,
            supervisor: { pid: process.pid, processStartedAt: processStartTime(process.pid) } }, { durable: true });
      }
      const taskFile = path.join(runDirectory, "task.txt");
      const statusFile = path.join(runDirectory, "status.json");
      const lifecycleFile = path.join(runDirectory, "lifecycle.jsonl");
      const logFile = path.join(runDirectory, "events.jsonl");
      const steerFile = path.join(runDirectory, "steer.jsonl");
      const schemaFile = request.schema ? path.join(runDirectory, "schema.json") : undefined;
      const imagesFile = request.images && request.images.length > 0
        ? path.join(runDirectory, "images.json")
        : undefined;
      writePrivateFileAtomic(taskFile, Buffer.from(request.task, "utf8"));
      if (request.provenance) writePrivateFileAtomic(taskFile + ".provenance.json", Buffer.from(JSON.stringify(request.provenance), "utf8"));
      if (imagesFile) {
        fs.writeFileSync(imagesFile, JSON.stringify(request.images), {
          encoding: "utf8",
          mode: 0o600,
        });
      }
      if (schemaFile) {
        fs.writeFileSync(schemaFile, JSON.stringify(request.schema, null, 2), {
          encoding: "utf8",
          mode: 0o600,
        });
      }

      let agentCwd = selectedCwd;
      let branch: string | undefined;
      let worktree: string | undefined;
      if (request.worktree) {
        try {
          const lease = await this.#worktrees.create(id, selectedCwd, name, request.cwd !== undefined);
          agentCwd = lease.cwd;
          branch = lease.branch;
          worktree = lease.path;
        } catch (error) {
          release();
          throw error;
        }
      }

      let shortTmpdir: string | undefined;
      try {
        if (worktree && worktreeSetup?.trim()) await this.#worktrees.setup(id, worktreeSetup);
        if (applyTaskWriteDefault && worktree) applyTaskWriteDefault = defaultWriteScopeFits(agentCwd);
        // smarty-dev#15878: a short private TMPDIR outside the (arbitrarily deep) run tree, so the fleet bash guard's
        // `<TMPDIR>/p.XXXXXX` fits its 60 bytes. A write-confined caller keeps the run tree (its grant must cover it).
        if ((applyActorWritePolicy || applyTaskWriteDefault) && !this.#parentWritePolicy) {
          let source: ShortTmpdirSource | undefined;
          let sourceError: unknown;
          try { source = this.#shortTmpdirSource(); shortTmpdir = allocateShortTmpdir(id, source); }
          catch (error) { shortTmpdir = undefined; if (!source) sourceError = error; }
          // Lockout-safe: nothing fits, so keep the old run-tree TMPDIR (today's behaviour, never a refusal), but loudly.
          if (!shortTmpdir && process.platform !== "win32") {
            policyWarnings.push(this.#shortTmpdirUnavailable(logFile, id, runner, source, sourceError));
          }
        }
        const tmpdir = shortTmpdir ?? (applyActorWritePolicy || applyTaskWriteDefault ? path.join(runDirectory, "tmp") : undefined);
        if (tmpdir && !shortTmpdir) mkdirPrivate(tmpdir, this.#trustRoot());
        const actorReadOnly = request.readOnly ?? this.#parentWritePolicy?.readOnly ?? false;
        const writePolicy = capabilities.writePolicy
          ? resolveChildWritePolicy(applyActorWritePolicy
              ? {
                  ...request,
                  // Actor write access is private scratch only, never the cwd,
                  // host-owned run records, or all of the parent's roots.
                  writableRoots: actorReadOnly ? [] : [tmpdir!],
                  shell: actorShell,
                }
              : applyTaskWriteDefault
                ? { writableRoots: [agentCwd, tmpdir!], shell: "unconfined" }
                : request, this.#parentWritePolicy, agentCwd)
          : undefined;
        if (applyTaskWriteDefault) assertDefaultTaskWriteRoots(this.#runRoot, writePolicy!.writableRoots);
        const auditWritePolicy = (type: string, warning?: string, policy?: FabricWritePolicy): void => {
          fs.appendFileSync(logFile, JSON.stringify({ type, ts: Date.now(), id, runner,
            ...(policy ? { policy } : {}), ...(warning ? { warning } : {}),
          }) + "\n", { mode: 0o600 });
        };
        if (applyActorWritePolicy) auditWritePolicy("write_policy.actor", undefined, writePolicy);
        else if (request.writePolicy === "unrestricted") auditWritePolicy("write_policy.unrestricted");
        else if (defaultWriteScopeOverlap) {
          auditWritePolicy("write_policy.default_overlap_unconfined",
            `smarty-dev#11705: cwd ${defaultWriteScopeOverlap.writableRoot} contains host-owned run root ${defaultWriteScopeOverlap.runRoot}; no implicit write scope is imposed on this layout (accepted residual smarty-dev#11308).`);
        } else if (defaultTaskWritePolicy && !applyTaskWriteDefault) {
          auditWritePolicy("write_policy.unsupported", `${runnerAdapter.label} does not enforce task write roots; launch remains unrestricted.`);
        }
        if (writePolicy && alphaModeEnabled()) {
          auditWritePolicy("write_policy.alpha_native_unconfined",
            "Retained write policy is metadata for native write/edit in alpha, not enforced confinement; mode is rechecked on each call. Shell policy and OS restrictions remain independent.", writePolicy);
        }
        const onWritePolicyDisposition = writePolicyDispositionAudit(logFile, id, runner, writePolicy);
        const lineage: FabricAgentLineage = {
          version: 1,
          rootSessionId: this.#parentLineage?.rootSessionId ?? this.#fabricSessionId ?? this.#sessionId?.() ?? "",
          ...(attribution.parentSession ? { parentSessionId: attribution.parentSession } : {}),
          ...(attribution.parentRun ? { parentRunId: attribution.parentRun } : {}),
          workItem: attribution.workItem,
          runId: id,
          depth: this.#currentDepth + 1,
          childIndex: this.#childIndex++,
          worker: true,
        };
        const sessionFile = request.forkSeed
          ? writeForkSession(request.forkSeed, agentCwd, path.join(runDirectory, "fork-session"), request.thinkingTransfer)
          : request.sessionSeed
          ? writeHandoffSession(
              request.sessionSeed,
              agentCwd,
              path.join(runDirectory, "handoff-session"),
              request.thinkingTransfer,
              request.handoffCompact,
              request.handoffCompact ? await this.#resolveHandoffCompactionBudget?.(model, agentCwd) : undefined,
            )
          : routedActor ? request.sessionFile : routeDispatch?.bindSession(agentCwd) ?? request.sessionFile;
        const adapter = await this.#resolveTransport(request.transport ?? this.config.transport);
        const runRoute = createRunRouteMetadata({ ...routeFacts, runner, transport: adapter.kind });
        let timeoutMs = effectiveAgentTimeoutMs(
          this.config.timeoutMs,
          request.timeoutMs,
          Boolean(request.actorId),
        );
        if (timeoutNote) fs.appendFileSync(logFile, JSON.stringify({ type: "run.timeout_ignored", ts: Date.now(), id, timeoutNote }) + "\n", { mode: 0o600 });
        const requestedThinking = routePin?.effort ?? request.thinking ?? this.config.thinking;
        // A route pin's effort is exact and admitted as such; thinking bounds clamp the rest.
        const thinking = launchThinking();
        const clampedFrom = requestedThinking && thinking !== requestedThinking ? requestedThinking : undefined;
        const serializedThinkingBounds = serializeThinkingBounds(thinkingBounds);
        const nice = effectiveAgentNice(this.config.nice ?? 0, request.nice);
        const recursive = capabilities.recursiveFabric && request.recursive === true;
        const extensions = recursive ? true : (request.extensions ?? this.config.extensions);
        const inheritedSessionPins = (runner === "pi" || runner === "pi-durable") && extensions
          ? this.#inheritedSessionPins(request)
          : undefined;
        // In a full-code parent every extension-enabled Pi child runs Fabric
        // through fabric_exec — not only recursively spawned agents. An explicit
        // extensions: false request opts the child back out to the native tool
        // surface, and a non-full-code parent keeps the historical behavior.
        // Recursive children additionally keep their recursive permission
        // surface (the "agent" granted risk) below.
        const inheritedFullCodeMode = capabilities.recursiveFabric && this.#fullCodeMode && extensions;
        const componentGuidance = recursive
          ? undefined
          : this.#resolveParticipantGuidance?.({ ...(model ? { model } : {}), runner })?.trim();
        const spawnerGuidance = (runner === "pi" || runner === "pi-durable") && extensions && this.#spawner && this.#spawner.kind !== "main"
          ? `Your immediate Fabric spawner is ${this.#spawner.kind} ${this.#spawner.id}${this.#spawner.runId ? ` (run ${this.#spawner.runId})` : ""}. ` +
            "Your final result is returned to that spawner automatically. For addressed updates use agents.followUp({id:'spawner',message:'...'}); " +
            "agents.spawner() discovers this binding. In a process task child, agents.main() and 'main' use the spawn-bound return address; in an actor turn they still address the owning Main."
          : undefined;
        const systemPrompt = [request.systemPrompt?.trim(), componentGuidance, spawnerGuidance]
          .filter((section): section is string => Boolean(section))
          .join("\n\n") || undefined;
        const placementApiConfig = this.config.placementApi;
        const placementKind = this.config.placement?.default === "remote" ? "remote" : "process";
        const legacyPlacementLocalReason = this.#meshTransport?.transport === "nats" && (!placementApiConfig || placementKind !== "process")
          ? "NATS task custody and host credentials require the owning host's native worker"
          : writePolicy && !applyTaskWriteDefault
          ? "explicit or inherited write policy requires the local worker; one-shot placement cannot forward confinement"
          : isClaudeModel(model, runner, this.config.veda.backend) && request.modelReason
            ? "Claude exception reason requires the local worker"
          : this.#spawner?.kind === "actor" || this.#spawner?.kind === "agent" || this.#currentDepth > 0
            ? "not a Main task spawn"
          : request.actorId || request.actorName || request.sessionFile || request.sessionSeed || request.routeDecision || request.residentStartupProbe
            ? "actor, routed, or inherited session requires the local worker"
          : inheritedSessionPins?.length
            ? "inherited account pins require the local worker"
          : !extensions
            ? "extensions disabled require the local worker"
          : runner !== "pi" || kernel === "python" || request.recursive || request.worktree || request.tools || request.schema || imagesFile || request.systemPrompt || request.nice !== undefined || request.bashIdleSeconds !== undefined || residency === "durable" || !["low", "medium", "high", "xhigh", "max"].includes(thinking) || this.config.budgetUsd > 0 || this.config.maxTokensPerChild > 0
            ? "requested worker features cannot be preserved by one-shot placement"
          : timeoutMs > 240 * 60_000 ? "launcher supports at most 240 minutes" : undefined;
        const placementApiLocalReason = placementApiConfig && request.needs?.includes("local")
          ? "reserved need: local pins to the Main host"
          : legacyPlacementLocalReason;
        let deadlineAt = Date.now() + timeoutMs;
        if (placementApiConfig) {
          if (hostedAdapter || adapter.kind !== "process") {
            throw new PlacementAdmissionError({ status: "refused", code: "LOCAL_TRANSPORT_UNSUPPORTED" });
          }
          if (placementApiLocalReason) {
            throw new PlacementAdmissionError({ status: "refused", code: "LOCAL_TRANSPORT_UNSUPPORTED" });
          }
          if (!this.#placementTerminalWriter) {
            throw new PlacementAdmissionError({ status: "refused", code: "LOCAL_TERMINAL_WRITER_UNAVAILABLE" });
          }
          const parentSession = this.#sessionId?.() ?? this.#fabricSessionId;
          const { PlacementClient } = await import("../placement/client.js");
          const intent = makePlacementIntent({
            runId: id,
            kind: placementKind,
            org: process.env.SMARTY_ORG || "smarty-pants",
            parentSession,
            role: "task-agent",
            complexity: request.complexity ?? "normal",
            model,
            thinking,
            needs: request.needs ?? [],
            projectRoot: this.#projectRoot,
            cwd: agentCwd,
            timeoutMs,
          });
          const client = new PlacementClient(placementApiConfig);
          const outcome = await awaitPlacementAdmission(client, intent, signal);
          if (outcome.status !== "admitted") throw new PlacementAdmissionError(outcome);
          placementRunId = id;
          if (signal?.aborted || this.#closing) throw Object.assign(new Error("Agent launch aborted after Placement admission"), { launchOutcome: "unlaunched" });
          const binding = await client.getBinding(id);
          if ("code" in binding) throw new PlacementAdmissionError(binding as PlacementOutcome);
          if (binding.status !== "admitted") {
            throw new PlacementAdmissionError({ status: "refused", code: "LOCAL_BINDING_NOT_ADMITTED" });
          }
          if (!placementBindingMatches(outcome, binding)) {
            throw new PlacementAdmissionError({ status: "refused", code: "LOCAL_BINDING_MISMATCH" });
          }
          const executionDeadline = Date.parse(binding.executionDeadline);
          if (!Number.isSafeInteger(executionDeadline) || executionDeadline <= Date.now()) {
            throw new PlacementAdmissionError({ status: "refused", code: "LOCAL_BINDING_NOT_ADMITTED" });
          }
          placementAdmission = {
            placementRunId: id,
            placementKind,
            placementHost: binding.host,
            expectedSeconds: binding.expectedSeconds,
            executionDeadline: binding.executionDeadline,
          };
          timeoutMs = Math.max(1, Math.min(timeoutMs, executionDeadline - Date.now()));
          deadlineAt = executionDeadline;
        }
        const launchContext: FabricRunnerLaunchContext = {
          id,
          name,
          task: request.task,
          cwd: agentCwd,
          runDirectory,
          residency,
          deadlineAt,
          depth: this.#currentDepth + 1,
          lineage,
          tools,
          ...(model ? { model } : {}),
          ...(thinking ? { thinking } : {}),
          ...(kernel ? { kernel } : {}),
          ...(recursive ? { recursive } : {}),
          ...(request.images?.length ? { images: request.images } : {}),
          ...(request.schema ? { schema: request.schema } : {}),
          ...(systemPrompt ? { systemPrompt } : {}),
          ...(sessionFile ? { sessionFile } : {}),
          ...(writePolicy ? { writePolicy } : {}),
          ...(request.actorId ? { actorId: request.actorId } : {}),
          ...(request.actorName ? { actorName: request.actorName } : {}),
          ...(scope ? { scope } : {}),
        };
        if (request.modelPolicyOriginalModel && model) {
          policyWarnings = [...policyWarnings.filter(warning => !warning.startsWith("model: inherited ")), `model: inherited ${request.modelPolicyOriginalModel} -> ${model} ${thinking} (#11863)`];
        }
        logPolicyAdmission();
        if (this.#meshTransport?.transport === "nats") {
          presenceAttempted = true;
          const now = Date.now();
          // This is the allocated admission, not a launched-worker receipt. Gate
          // runner adapters too: an external adapter must not launch before KV.
          await this.#publishTaskBeforeLaunch({
            ...runRoute, ...attribution, id, name, task: request.task, ...prompt, status: "queued",
            runner, transport: hostedAdapter ? "hosted" : adapter.kind, cwd: agentCwd,
            residency, recursive, startedAt: now, updatedAt: now,
            turns: 0, toolCalls: 0, text: "",
            usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
            ...(kernel ? { kernel } : {}), ...(model ? { model } : {}),
            ...(thinking ? { thinking } : {}),
            ...(placementAdmission ? { placementRunId: placementAdmission.placementRunId, placementKind: placementAdmission.placementKind,
              placementHost: placementAdmission.placementHost, expectedSeconds: placementAdmission.expectedSeconds } : {}),
            ...(request.actorId ? { actorId: request.actorId } : {}),
            ...(request.actorName ? { actorName: request.actorName } : {}),
            ...(this.#spawner ? { spawner: this.#spawner } : {}),
            ...(this.#mainAgentId ? { mainAgentId: this.#mainAgentId } : {}),
            ...(this.#fabricSessionId ? { fabricSessionId: this.#fabricSessionId } : {}),
            ...(request.capabilityRequirements ? { capabilityRequirements: [...request.capabilityRequirements] } : {}),
            ...(request.capabilityDigest ? { capabilityDigest: request.capabilityDigest } : {}),
            ...(branch ? { branch } : {}), ...(worktree ? { worktree } : {}),
          });
          // The presence await is not launch authority: close, cancellation,
          // activation revocation or a resident drain may have won meanwhile.
          if (this.#closing) throw new Error("Fabric agent manager is closing");
          if (signal.aborted) throw new Error("Agent launch aborted");
          assertAuthorized();
          while (this.#releasePaused && !request.residentStartupProbe) await this.#waitForRelease(signal);
          assertAuthorized();
        }
        // A read-only launch receipt outside the child's grant. Both ownership models
        // (and short scratch outside the run tree) share this contract.
        writeRunIdentity({
          runId: id, runRoot: this.#runRoot, runDirectory,
          ...(tmpdir ? { temporaryDirectory: tmpdir } : {}),
          ...(request.actorId ? { actorId: request.actorId } : {}),
          ...(this.#mainAgentId ? { mainAgentId: this.#mainAgentId } : {}),
          ...(request.meshRoot ?? this.#meshRoot ? { meshRoot: request.meshRoot ?? this.#meshRoot! } : {}),
          ...(typeof request.policyClass === "string" && request.policyClass ? { policyClass: request.policyClass } : {}),
          owner: this.#hostId?.startsWith("resident:")
            ? { kind: "residency", id: this.#hostId }
            : this.#spawner ?? { kind: "process", id: this.#identityId ?? String(process.pid) },
        });
        if (hostedAdapter) {
          const handle = await this.#startHosted(hostedAdapter, launchContext, {
            request,
            release,
            signal,
            timeoutMs,
            ...(policyWarnings.length ? { modelPolicyWarnings: [...policyWarnings] } : {}),
            ...(classAdmission ? { classAdmission } : {}),
            files: { statusFile, lifecycleFile, logFile },
            prompt,
            ...(clampedFrom ? { requestedThinking: clampedFrom } : {}),
            ...(branch ? { branch } : {}),
            ...(worktree ? { worktree } : {}),
          });
          if (!routerStartState.settled) {
            routerStartState.settled = true;
            await this.#recordSpawnRouterStart(request, handle.id, launchContext.model, launchContext.thinking, undefined, this.#runs.get(handle.id), routerStartState.admission);
          }
          return handle;
        }
        const sessionExportDir = resolveSessionExportDir(this.config);
        const sessionExportFile = sessionExportDir
          ? sessionExportFileFor(sessionExportDir, agentCwd, id, new Date())
          : undefined;
        const workerArguments = [
          ...(request.residentStartupProbe ? ["--resident-startup-probe", "true"] : []),
          "--id",
          id,
          "--name",
          name,
          "--runner",
          runner,
          ...(kernel ? ["--kernel", kernel] : []),
          ...(pythonRuntime ? ["--python-runtime", pythonRuntime] : []),
          "--task-file",
          taskFile,
          "--prompt-sha256",
          prompt.promptSha256,
          "--prompt-bytes",
          String(prompt.promptBytes),
          "--prompt-path",
          prompt.promptPath,
          "--input-sha256",
          prompt.inputSha256,
          "--input-bytes",
          String(prompt.inputBytes),
          ...(imagesFile ? ["--images-file", imagesFile] : []),
          "--status-file",
          statusFile,
          "--lifecycle-file",
          lifecycleFile,
          "--log-file",
          logFile,
          "--cwd",
          agentCwd,
          "--pi-binary",
          this.#piBinary,
          "--claude-binary",
          this.#claudeBinary,
          "--veda-binary",
          this.#vedaBinary,
          "--veda-backend",
          this.config.veda.backend,
          "--veda-persona",
          request.persona?.trim() || this.config.veda.persona,
          "--timeout-ms",
          String(timeoutMs),
          "--depth",
          String(this.#currentDepth + 1),
          "--full-code-mode",
          String(inheritedFullCodeMode),
          ...(this.#mainAgentId ? ["--main-agent-id", this.#mainAgentId] : []),
          ...(this.#spawner ? ["--spawner-id", this.#spawner.id, "--spawner-kind", this.#spawner.kind,
            ...(this.#spawner.runId ? ["--spawner-run", this.#spawner.runId] : [])] : []),
          ...((name?: string) => name ? ["--spawner-name", name] : [])(senderHeaderValue(this.#spawnerName())),
          ...(this.#fabricSessionId ? ["--fabric-session-id", this.#fabricSessionId] : []),
          ...((adapter.kind === "process" || adapter.kind === "sandbox") && !request.actorId
            ? callerReturnAddress ? ["--task-return-address", JSON.stringify(callerReturnAddress)] : this.#taskReturnAddressArguments
            : []),
          "--extensions",
          String(extensions),
          "--tools",
          JSON.stringify(tools),
          "--granted-risks",
          JSON.stringify(recursive ? ["agent"] : []),
          ...(this.config.maxTokensPerChild > 0
            ? ["--max-tokens", String(this.config.maxTokensPerChild)]
            : []),
          ...(nice > 0 ? ["--nice", String(nice)] : []),
          "--transport",
          adapter.kind,
          "--route-class", runRoute.routeClass,
          "--route-class-source", runRoute.routeClassSource,
          ...(runRoute.protected !== undefined ? ["--protected", String(runRoute.protected)] : []),
          ...(recursive || inheritedFullCodeMode || requiresFabricKernel
            ? ["--fabric-extension", this.#fabricExtensionPath]
            : []),
          ...(model ? ["--model", model] : []),
          ...(request.modelReason !== undefined ? ["--model-reason", request.modelReason] : []),
          ...(policyWarnings.length ? ["--model-policy-warnings", JSON.stringify(policyWarnings)] : []),
          ...(classAdmission ? ["--model-policy-receipt", modelPolicyReceiptPath(runDirectory)] : []),
          ...(!classAdmission && typeof request.policyClass === "string" && request.policyClass
            ? ["--policy-class", request.policyClass] : []),
          ...(thinking ? ["--thinking", thinking] : []),
          ...(serializedThinkingBounds ? ["--thinking-bounds", serializedThinkingBounds] : []),
          "--persist-session",
          String(request.persistSession === true),
          "--model-admission",
          // A class row admits one exact model: the child may not report another one.
          classAdmission ? "strict" : this.config.modelAdmission ?? "strict",
          ...(this.config.childQuestions === "route" && capabilities.questions
            ? ["--child-questions", String(this.config.childQuestionTimeoutMs ?? DEFAULT_CHILD_QUESTION_TIMEOUT_MS)]
            : []),
          ...(tmpdir ? ["--tmpdir", tmpdir] : []),
          ...(writePolicy ? ["--write-policy", JSON.stringify(writePolicy)] : []),
          ...(scope ? ["--scope", JSON.stringify(scope)] : []),
          "--lineage",
          JSON.stringify(lineage),
          ...(routeDispatch ? ["--route-header", routeDispatch.header] : []),
          ...(request.routeDecision?.mode === "judgment" ? ["--judgment", "true"] : []),
          ...(systemPrompt ? ["--system-prompt", systemPrompt] : []),
          ...(sessionFile ? ["--session-file", sessionFile] : []),
          ...(request.inferenceContext ? ["--inference-context", request.inferenceContext] : []),
          ...(sessionExportFile ? ["--session-export-file", sessionExportFile] : []),
          ...(inheritedSessionPins && inheritedSessionPins.length > 0
            ? ["--inherited-session-pins", serializeInheritedSessionPins(inheritedSessionPins)]
            : []),
          ...(request.actorId ? ["--actor-id", request.actorId] : []),
          ...(request.actorName ? ["--actor-name", request.actorName] : []),
          ...(request.bashTimeoutSeconds !== undefined ? ["--actor-bash-timeout", String(request.bashTimeoutSeconds)] : []),
          ...(request.bashIdleSeconds !== undefined ? ["--bash-idle-seconds", String(request.bashIdleSeconds)] : []),
          ...(request.capabilityRequirements
            ? ["--capability-requirements", JSON.stringify(request.capabilityRequirements)]
            : []),
          ...(request.capabilityDigest
            ? ["--capability-digest", request.capabilityDigest]
            : []),
          ...(request.meshRoot ?? this.#meshRoot
            ? ["--mesh-root", request.meshRoot ?? this.#meshRoot!]
            : []),
          "--project-root",
          this.#projectRoot,
          ...(this.#hostId ? ["--owner-host-id", this.#hostId] : []),
          ...(this.#identityId ? ["--owner-identity-id", this.#identityId] : []),
          ...(request.runnerSessionId
            ? ["--runner-session-id", request.runnerSessionId]
            : []),
          "--run-root",
          path.join(runDirectory, "nested"),
          "--steer-file",
          steerFile,
          ...(schemaFile ? ["--schema-file", schemaFile] : []),
          ...(schemaFile && request.replyTool && runner === "pi" ? ["--reply-tool", "true"] : []),
          ...(branch ? ["--branch", branch] : []),
          ...(worktree ? ["--worktree", worktree] : []),
        ];
        const runnerLaunch = runnerAdapter.kind === "worker"
          ? await runnerAdapter.launch({
              ...launchContext,
              files: {
                taskFile,
                statusFile,
                lifecycleFile,
                logFile,
                steerFile,
                ...(schemaFile ? { schemaFile } : {}),
                ...(imagesFile ? { imagesFile } : {}),
              },
              fabricWorker: { workerPath: this.#workerPath, workerArguments: [...workerArguments] },
            })
          : undefined;
        if (
          typeof runnerLaunch?.workerPath !== "string" ||
          !runnerLaunch.workerPath.trim() ||
          !Array.isArray(runnerLaunch.workerArguments) ||
          runnerLaunch.workerArguments.length > 4_096 ||
          runnerLaunch.workerArguments.some((argument) => typeof argument !== "string")
        ) {
          throw new Error(`The ${runnerAdapter.label} runner returned an invalid worker launch`);
        }
        const childEnvironment = childEnvironmentForLaunch(this.#childMeshEnvironment, actorSelf);
        const launch: AgentTransportLaunch = {
          id,
          name,
          cwd: agentCwd,
          workerPath: runnerLaunch.workerPath,
          workerArguments: [...runnerLaunch.workerArguments],
          // Provenance is host state: a runner returning another path never inherits it.
          ...(this.#knownFabricWorker && runnerLaunch.workerPath === this.#workerPath
            ? { knownFabricWorker: this.#knownFabricWorker } : {}),
          attribution,
          // Apply mesh credentials first, then replace inherited actor identity with
          // this exact activation tuple (or clear it for non-actor children).
          childEnvironment,
          ...(request.needs ? { needs: [...request.needs] } : {}),
          ...(request.requires ? { requires: [...request.requires] } : {}),
          ...(request.source ? { source: request.source } : {}),
          ...(this.#spawnerSessionId ? { parentSession: this.#spawnerSessionId } : {}),
          ...(request.complexity ? { complexity: request.complexity } : {}),
          ...(request.profile ? { profile: request.profile } : {}),
          ...(request.branch !== undefined ? { branch: request.branch } : {}),
          ...(request.sessionImport !== undefined ? { sessionImport: request.sessionImport } : {}),
          ...(placementAdmission ? { placementAdmission } : {}),
          ...(applyTaskWriteDefault ? { onWritePolicyDisposition } : {}),
          placementLocalReason: placementApiConfig ? placementApiLocalReason : legacyPlacementLocalReason,
          ...(request.actorId || request.actorName || residency === "durable" || request.residentStartupProbe
            ? { placementLocalByDesign: true as const } : {}),
          signal,
          onUnconfirmedExit: this.#handleUnconfirmedExit.bind(this, id, runDirectory, adapter.kind),
          ...(authorize ? { authorize: assertAuthorized } : {}),
        };
        if (this.#closing) throw new Error("Fabric agent manager is closing");
        if (signal?.aborted) throw new Error("Agent launch aborted");
        // Preparation/transport resolution may have yielded since admission. Check the
        // current owner and activation generation at the final launch boundary too.
        assertAuthorized();
        while (this.#releasePaused && !request.residentStartupProbe) await this.#waitForRelease(signal);
        assertAuthorized();
        if (classAdmission) writeJsonAtomic(modelPolicyReceiptPath(runDirectory), classAdmission);
        const transport = await this.#launchTransport(adapter, launch, request.residentStartupProbe === true);
        transportLaunchReturned = true;
        const queued = this.#queued.get(id);
        const lifecycle = createAgentLifecycle<AgentRunResult>(release);
        if (queued) {
          lifecycle.result = queued.result;
          lifecycle.resolve = queued.resolve;
        }
        // Install the normal execution fence before attempting cancelled-launch
        // cleanup. Error-layer release/queued settlement cannot bypass custody.
        let launchCancelled = Boolean(signal?.aborted || this.#closing);
        // Revocation predicates may throw; after launch that means cancellation,
        // never permission to reject admission before installing custody.
        if (!launchCancelled && authorize) {
          try { launchCancelled = !authorize(); } catch { launchCancelled = true; }
        }
        if (launchCancelled) queued?.abort.abort();
        const presenceAt = Date.now();
        const managed: ManagedAgent = {
          presence: { status: "running", startedAt: presenceAt, updatedAt: presenceAt },
          ...(request.actorId && request.sessionFile ? { actorSessionFile: request.sessionFile } : {}),
          runRoute,
          id,
          name,
          task: request.task,
          ...(timeoutNote ? { timeoutNote } : {}),
          ...prompt,
          // pi-fabric#939: the manager's own pid and birth record, read at launch from the transport handle.
          ...((owned => owned ? { ownProcess: owned } : {})(transport.kind === "process" ? ownedProcess(transport.sessionId) : undefined)),
          ...(this.#mainAgentId ? { mainAgentId: this.#mainAgentId } : {}),
          ...(this.#fabricSessionId ? { fabricSessionId: this.#fabricSessionId } : {}),
          outputPrincipal: copyFabricPrincipal(request.provenance?.principal),
          onOutputPrincipalDowngrade,
          onActorRunLost,
          runner,
          runnerAdapter,
          ...(kernel ? { kernel } : {}),
          recursive,
          residency,
          cwd: agentCwd,
          statusFile,
          lifecycleFile,
          lifecycleOffset: 0,
          lifecycleRemainder: Buffer.alloc(0),
          runDirectory,
          ...(shortTmpdir ? { temporaryDirectory: shortTmpdir } : {}),
          transport,
          adapter,
          // Ordinary caller abort detaches a managed worker; it must not veto
          // that worker's later retries. Actor authority stays attached.
          launch: { ...launch, signal: authorize ? signal : undefined },
          startupAttempts: 1,
          ...lifecycle,
          ...(queued?.observation ? { observation: queued.observation } : {}),
          abortSignal: queued && !authorize ? undefined : signal,
          abortHandler: undefined,
          ...(model ? { model } : {}),
          ...(request.modelReason !== undefined ? { modelReason: request.modelReason } : {}),
          ...(policyWarnings.length ? { modelPolicyWarnings: [...policyWarnings] } : {}),
          ...(request.policyClass !== undefined ? { policyClass: request.policyClass } : {}),
          ...policyRecordFields(classAdmission),
          ...(thinking ? { thinking } : {}),
          ...(clampedFrom ? { requestedThinking: clampedFrom } : {}),
          ...(routeDispatch ? { routeOutcome: routeDispatch.outcome } : {}),
          ...(routePin ? { routePin } : {}),
          ...(request.actorId ? { actorId: request.actorId } : {}),
          ...(request.actorName ? { actorName: request.actorName } : {}),
          ...(persistedLane.persistedLane ? { exceptionLane: persistedLane.persistedLane } : {}),
          ...(this.#spawner ? { spawner: this.#spawner } : {}),
          ...(request.capabilityRequirements
            ? { capabilityRequirements: [...request.capabilityRequirements] }
            : {}),
          ...(request.capabilityDigest ? { capabilityDigest: request.capabilityDigest } : {}),
          ...(request.runnerSessionId ? { runnerSessionId: request.runnerSessionId } : {}),
          ...(branch ? { branch } : {}),
          ...(worktree ? { worktree } : {}),
          settled: false,
          background: queued?.background ?? false,
          lastLivenessCheckAt: 0,
          resumeAttempts: 0,
          stopRequested: launchCancelled,
          launchCancelled,
          observedProgress: {
            turns: 0,
            toolCalls: 0,
            usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
          },
          usageEmitted: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
        };
        // lifecycle.release avoids referencing managed in its own initializer;
        // bind the once-only admission and fence before listeners or registration.
        managed.admissionRelease = createAdmissionRelease(managed, release);
        managed.release = executionFencedRelease(managed, managed.admissionRelease);
        if (signal && (!queued || authorize)) {
          managed.abortHandler = this.#handleCallerAbort.bind(this, id);
          signal.addEventListener("abort", managed.abortHandler, { once: true });
        }
        this.#runs.set(id, managed);
        this.#queued.delete(id);
        this.#unregisteredTransports.delete(transport);
        this.#invalidateUiList();
        // Join the cancelled launch's first bounded stop before monitoring, so
        // observation neither duplicates that hook nor ends with its refusal.
        const monitoring = launchCancelled
          ? this.#stop(id, true, false).catch(() => undefined).then(() => this.#monitor(managed, timeoutMs, deadlineAt))
          : this.#monitor(managed, timeoutMs, deadlineAt);
        void monitoring.catch(async (error) => {
          // One transparent exact retry for an explicit process stop whose
          // first stop attempt rejected with contact intact; no loop.
          if (managed.explicitStopRequested && managed.transport.kind === "process" &&
            managed.transport.lostContact?.() === undefined && !managed.launchCancelled && !managed.settled) {
            try {
              await this.#stop(managed.id, false);
              return;
            } catch { /* fall through to generic custody settlement */ }
          }
          this.#markLost(managed, String(error));
          if (managed.launchCancelled) {
            this.#failCancelledObservation(managed, error);
            return;
          }
          // Ordinary publication and execution custody are independent: a
          // failed drain resolves wait/join without releasing native custody.
          const candidate = readRecord(managed.statusFile) ?? managed.latestRecord;
          this.#settle(managed, {
            ...failedRecord(managed, "failed", String(error)),
            ...(candidate ?? {}), status: "failed",
          });
        });
        const handle = this.#handleInfo(managed, "running");
        this.#emitLifecycle(managed, "run.spawned", Date.now(), { status: "running", data: {
          ...(model ? { model } : {}),
          ...(request.modelReason !== undefined ? { modelReason: request.modelReason } : {}),
        } });
        // A queued receipt is not a worker. Notify only after launch and registration.
        try { onLaunched?.(handle); } catch { /* observers must not undo a launched worker */ }
        if (!routerStartState.settled) {
          routerStartState.settled = true;
          await this.#recordSpawnRouterStart(request, id, model, thinking, sessionFile, managed, routerStartState.admission);
        }
        return handle;
      } catch (error) {
        // An unconfirmed launch may have started a worker that already uses the worktree
        // and run files: keep both, marked, and neither retry nor adopt it.
        if ((error as { launchOutcome?: string } | undefined)?.launchOutcome === "unknown") {
          const obligation = error as Error & { cleanupPending?: boolean; transport?: string; sessionId?: string };
          let queued = this.#queued.get(id);
          if (!queued) {
            let resolve!: (result: AgentRunResult) => void;
            const result = new Promise<AgentRunResult>(done => { resolve = done; });
            queued = {
              info: { id, name, status: "queued", runner, transport: request.transport ?? this.config.transport,
                cwd: agentCwd, residency, recursive: request.recursive === true,
                ...prompt,
                ...(request.actorId ? { actorId: request.actorId } : {}),
                ...(request.actorName ? { actorName: request.actorName } : {}) },
              task: request.task, enqueuedAt: Date.now(), abort: new AbortController(), result, resolve, background: false,
            };
            this.#queued.set(id, queued);
          }
          queued.cleanupPending = obligation.message;
          queued.heldPermit ??= once(release);
          const owned = obligation.transport === "process" ? ownedProcess(obligation.sessionId) : undefined;
          if (owned) queued.ownProcess ??= owned;
          queued.info = { ...queued.info, ...(worktree ? { worktree } : {}), ...(branch ? { branch } : {}) };
          try {
            markUnresolvedWorker(runDirectory, obligation.message, {
              runId: id, ...(worktree ? { worktree } : {}),
              ...(obligation.cleanupPending ? { cleanupPending: true, transport: obligation.transport, sessionId: obligation.sessionId } : {}),
            });
          } catch { /* best effort: the worktree is kept either way */ }
          // No exact handle means no safe retry or exit receipt. Preserve the
          // permit and actor/queue join rather than rejecting into another writer.
          this.#checkHeldPermits();
          queueMicrotask(() => this.#releaseProvenGone()); // already gone when the hold began: free it now
          // pi-fabric#939 round 3: event-driven, no polling. The launched process's own close event re-checks the
          // proof; a release wakes the admission waiters through the semaphore.
          void (obligation as { closed?: Promise<unknown> }).closed?.then(() => this.#releaseProvenGone(), () => this.#releaseProvenGone());
          if (!routerStartState.settled) {
            routerStartState.settled = true;
            await this.#recordSpawnRouterStartUnknown(request, routerStartState.admission);
          }
          return this.#queuedInfo(queued);
        }
        release();
        try { routeDispatch?.outcome({ status: signal?.aborted ? "stopped" : "failed" }); } catch { /* pinned work is never blocked by routing storage */ }
        // Prelaunch archive custody is not native worker debt. Persisted worker
        // records still require a checked root exit before rollback.
        if (worktree && !runTreeResourceVeto(runDirectory, 0, undefined, true, fs.existsSync(path.join(runDirectory, "status.json")))) {
          await this.#worktrees.cleanup(id, true).catch(() => false);
        }
        // Immediate, proven task non-launches have no worker record to settle.
        // Retain their prepared bytes outside the active root, including owned
        // TMPDIR. Actors and queued failures keep their separate archive custody.
        if ((error as { launchOutcome?: string } | undefined)?.launchOutcome === "unlaunched" &&
          !request.actorId && !transportLaunchReturned && !this.#runs.has(id) && !this.#queued.has(id)) {
          if (!runTreeResourceVeto(runDirectory, 0, undefined, true, fs.existsSync(path.join(runDirectory, "status.json")))) {
            try {
              // A failed route save must keep its source available for retry.
              routeDispatch?.outcome({ status: signal?.aborted ? "stopped" : "failed" });
              await this.#removeRunTree(runDirectory, id, shortTmpdir);
            } catch (archiveError) {
              diagnostics.warn("src/agents/manager.ts", `[pi-fabric] Pre-worker rollback archive failed for ${id}: ${String(archiveError)}; original launch failure: ${String(error)}`);
            }
          }
        } else if (shortTmpdir && !transportLaunchReturned && !this.#runs.has(id) &&
          !runTreeResourceVeto(runDirectory, 0, undefined, true, fs.existsSync(path.join(runDirectory, "status.json"))) &&
          ownedShortTmpdir(shortTmpdir)) {
          // A rejected launch can already have written nested run traces here.
          // Use the same whole-root custody as #removeRunTree, but leave the
          // primary run directory available to queued settlement and actor recovery.
          try {
            retainCleanupRoot(shortTmpdir, `${this.#runRoot}.trace-archive`, id, "agent cleanup private TMPDIR");
          } catch (archiveError) {
            diagnostics.warn("src/agents/manager.ts", `[pi-fabric] Launch-failure TMPDIR archive failed for ${id}: ${String(archiveError)}; original launch failure: ${String(error)}`);
          }
        }
        throw error;
      }
    };
    const start = async (release: () => void, signal = admissionSignal): Promise<AgentHandleInfo> => {
      try { return await startPrepared(release, signal); }
      catch (error) {
        if (!routerStartState.settled) {
          routerStartState.settled = true;
          await this.#recordSpawnRouterStartFailed(request, routerStartState.admission);
        }
        // Cover preparation writes and worktree creation as well as transport failures,
        // without releasing admission while an unconfirmed worker retains custody.
        if (placementRunId && !placementTerminalScheduled && !transportLaunchReturned && !this.#runs.has(id)
          && (error as { launchOutcome?: string } | undefined)?.launchOutcome !== "unknown") {
          placementTerminalScheduled = true;
          this.#schedulePlacementTerminalWrite(placementRunId, "never-started", { reason: "spawn-aborted-before-worker-launch" });
        }
        if ((error as { launchOutcome?: string } | undefined)?.launchOutcome !== "unknown") {
          release();
          if (presenceAttempted && !presenceWithdrawn && !this.#runs.has(id)) {
            presenceWithdrawn = true;
            // Invoke once even after an uncertain publish. The helper owns CAS
            // reconciliation/deferred cleanup; a failed withdrawal cannot launch.
            await this.#withdrawTaskPresence(id);
          }
        }
        if ((error as { launchOutcome?: string } | undefined)?.launchOutcome !== "unknown" && !this.#queued.has(id)) {
          try { routeDispatch?.outcome({ status: signal?.aborted ? "stopped" : "failed" }); }
          catch (saveError) { diagnostics.warn("src/agents/manager.ts", `[pi-fabric] Pre-worker route outcome save failed; files retained at ${path.join(this.#runRoot, id)}: ${String(saveError)}`); }
        }
        throw error;
      }
    };
    let release: (() => void) | undefined;
    try { release = this.#semaphore.tryAcquire("native", admissionSignal); }
    catch (error) {
      try { routeDispatch?.outcome({ status: admissionSignal.aborted ? "stopped" : "failed" }); } catch { /* storage does not block cancellation */ }
      throw error;
    }
    if (release) {
      const ownedRelease = this.#ownAdmission({ id, actorId: request.actorId, actorName: request.actorName }, release);
      return start(ownedRelease).catch((error) => { ownedRelease(); throw error; });
    }
    const enqueued = this.#enqueue({
      ...createRunRouteMetadata({ ...routeFacts, runner, transport: request.transport ?? this.config.transport }),
      ...attribution,
      id, name, status: "queued", runner, transport: request.transport ?? this.config.transport,
      cwd: selectedCwd, residency, recursive: request.recursive === true,
      ...(timeoutNote ? { timeoutNote } : {}),
      ...prompt,
      ...(kernel ? { kernel } : {}),
      ...(model ? { model } : {}),
      ...(request.modelReason !== undefined ? { modelReason: request.modelReason } : {}),
      ...(policyWarnings.length ? { warnings: [...policyWarnings] } : {}),
      ...(routePin?.effort ?? request.thinking ?? this.config.thinking
        ? { thinking: routePin?.effort ?? request.thinking ?? this.config.thinking } : {}),
      ...(request.actorId ? { actorId: request.actorId } : {}),
      ...(request.actorName ? { actorName: request.actorName } : {}),
      ...(this.#spawner ? { spawner: this.#spawner } : {}),
      ...(request.capabilityRequirements ? { capabilityRequirements: [...request.capabilityRequirements] } : {}),
      ...(request.capabilityDigest ? { capabilityDigest: request.capabilityDigest } : {}),
      ...(request.runnerSessionId ? { runnerSessionId: request.runnerSessionId } : {}),
    }, request.task, start, authorize ? callerSignal : undefined, routeDispatch?.outcome, completionRecipient, routerStartState.settled ? undefined : async () => {
      if (!routerStartState.settled) {
        routerStartState.settled = true;
        await this.#recordSpawnRouterStartFailed(request, routerStartState.admission);
      }
    });
    if (this.#meshTransport?.transport === "nats") {
      // A file-mode queue receipt is not a completed spawn transaction. In
      // NATS mode do not expose a successful spawn until KV and native launch
      // have both settled, including the resident spawnBound path.
      const queued = this.#queued.get(id)!;
      await queued.pending;
      const managed = this.#runs.get(id);
      if (managed) return this.#handleInfo(managed, "running");
      // Preserve existing unknown-native-launch custody: never reject it into
      // a second writer just because no exact transport handle was returned.
      if (queued.cleanupPending) return this.#queuedInfo(queued);
      throw new Error(queued.terminal?.error ?? "NATS task admission ended before worker launch");
    }
    return enqueued;
  }

  #enqueue(
    info: AgentHandleInfo,
    task: string,
    start: (release: () => void, signal: AbortSignal) => Promise<AgentHandleInfo>,
    ownerSignal?: AbortSignal,
    routeOutcome?: (result: AgentRunResult) => void,
    completionRecipient?: CompletionRecipient,
    onStartFailed?: () => Promise<void>,
  ): AgentHandleInfo {
    const abort = new AbortController();
    // Guest receipts belong to the session, not a program deadline. Host-owned
    // actor activations retain their explicit stop/interrupt authority.
    const signal = AbortSignal.any([abort.signal, this.#closeAbort.signal, ...(ownerSignal ? [ownerSignal] : [])]);
    let resolve!: (result: AgentRunResult) => void;
    const result = new Promise<AgentRunResult>((done) => { resolve = done; });
    const queued: QueuedAgent = { info, task, enqueuedAt: Date.now(), abort, result, resolve, background: false,
      ...(routeOutcome ? { routeOutcome } : {}), ...(completionRecipient ? { completionRecipient } : {}) };
    this.#queued.set(info.id, queued);
    if (this.#admissionSnapshotPath) {
      this.#admissionWaiting.set(info.id, { actorId: info.actorId ?? null, actorName: info.actorName ?? null,
        runId: info.id, since: queued.enqueuedAt });
      this.#scheduleAdmissionSnapshot();
    }
    const admission = this.#semaphore.acquire("native", signal);
    const pending = (async () => {
      let release: (() => void) | undefined;
      try {
        release = this.#ownAdmission(info, await admission);
        while (this.#releasePaused) await this.#waitForRelease(signal);
        if (signal.aborted) throw new Error("Agent launch aborted");
        await start(release, signal);
      } catch (error) {
        if (queued.cleanupPending || (error as { launchOutcome?: string } | undefined)?.launchOutcome === "unknown") {
          queued.cleanupPending ??= error instanceof Error ? error.message : String(error);
          if (release) queued.heldPermit ??= once(release);
          this.#checkHeldPermits();
          return;
        }
        release?.();
        await onStartFailed?.();
        if (error instanceof AgentInputError && !signal.aborted) queued.inputRefusal = error;
        this.#settleQueued(queued, signal.aborted ? "stopped" : "failed", error);
      }
    })();
    queued.pending = pending;
    this.#queuedStarts.add(pending);
    void pending.then(() => this.#queuedStarts.delete(pending));
    this.#invalidateUiList();
    return this.#queuedInfo(queued);
  }

  #queuedInfo(queued: QueuedAgent): AgentHandleInfo {
    const waiting = [...this.#queued.values()].filter((run) => !run.terminal && !run.preparing);
    const held = this.heldPermits();
    return structuredClone({ ...queued.info,
      ...(!queued.preparing ? { queuePosition: waiting.indexOf(queued) + 1 } : {}),
      // smarty-dev#9855: why a spawn waits: unknown-outcome launches still holding a permit.
      ...(!queued.terminal && held > 0 ? { heldPermits: held } : {}) });
  }

  /** smarty-dev#9855: admission permits held by unknown-outcome or lost-contact launches not yet proven gone. */
  heldPermits(): number {
    return [...this.#queued.values()].filter(queued => queued.heldPermit).length +
      [...this.#runs.values()].filter(managed => managed.heldPermit).length;
  }

  /** True while retained execution custody or its admission permit remains unresolved. */
  hasRetainedCustody(): boolean {
    return this.heldPermits() > 0 || this.#cleanupFinalizationPending.size > 0 ||
      [...this.#queued.values()].some(queued => queued.cleanupPending !== undefined) ||
      [...this.#runs.values()].some(managed => managed.transport.kind === "process" && (
        // Normal finishing still owns its tree until exact exit and settlement.
        !managed.settled || managed.processStopPending || managed.lostContact !== undefined ||
        (managed.settled && managed.executionExited !== true)
      ));
  }

  /** Release a retained admission permit once, deleting it before its callback. */
  #releaseHeldPermit(owner: { heldPermit?: () => void }): boolean {
    const permit = owner.heldPermit;
    if (!permit) return false;
    delete owner.heldPermit;
    this.#retentionRevision++;
    permit();
    if (this.heldPermits() * 2 < this.config.maxConcurrent) this.#admissionAlarmAt = undefined;
    this.#invalidateUiList();
    return true;
  }

  /**
   * smarty-dev#9855 part A: a held permit whose run is now proven gone (ENODEV-unconfirmed exit, worker gone, pid-reuse
   * safe; settleGoneEnodevLaunch) is released in the same step as the settle, exactly once (the permit is taken off the
   * entry before it is called; the settle removes the marker, so a second pass finds nothing). Anything not proven
   * gone keeps its permit. Evaluated where permits are acquired (spawn) and held; no timer.
   */
  #releaseProvenGone(): number {
    let released = 0;
    // Actor primary death frees ONLY its still-held actual RUN admission, even
    // after logical settlement with native debt. Native descendants, unresolved
    // markers and same-session custody stay joined. Ordinary tasks retain the
    // exact ENODEV recovery below; heldPermit registration is not a prerequisite.
    for (const managed of this.#runs.values()) {
      // A replacement may already be creating a worker while transport still names
      // the old attempt. Its death cannot discharge the replacement's admission.
      // A normal Windows settlement owns release until its captured close/stop
      // joins. Rejection or the existing close bound permits reconciliation, not
      // release: every later scan must re-establish fresh host-owned death proof.
      // Cancelled registrations remain strict: primary death is not their
      // checked tree-exit receipt, even when public observation has failed.
      if (!managed.actorId || managed.relaunchPending || !managed.admissionRelease ||
          (managed.launchCancelled && !managed.executionExited)) continue;
      const nativeFenced = managed.nativeAdmissionFenced;
      if (nativeFenced && managed.nativeAdmissionReconcile !== managed.transport) continue;
      // Every proof-triggered scan (close, admission, or native debt) can beat
      // the monitor's next status read. Establish terminal ownership here too,
      // before host primary-death proof can bypass its captured native join.
      if ((!nativeFenced && this.#fenceNativeTerminalAdmission(managed)) || !this.#actorWorkerGone(managed, nativeFenced)) continue;
      const permit = managed.admissionRelease;
      delete managed.heldPermit;
      permit();
      released++;
    }
    if (process.platform !== "linux") {
      if (released) this.#invalidateUiList();
      if (this.heldPermits() * 2 < this.config.maxConcurrent) this.#admissionAlarmAt = undefined;
      return released;
    }
    for (const queued of this.#queued.values()) {
      if (!queued.heldPermit) continue;
      const directory = path.join(this.#runRoot, queued.info.id);
      const settledHere = this.#enodevSettledHere.has(queued.info.id);
      // pi-fabric#939 round 5: prove, save and route the outcome, and only then settle the marker and release. Until
      // the save succeeds the marker, the custody and the permit stay (a crash or a failing save loses nothing).
      const outcome = settledHere ? settleGoneEnodevLaunch(directory, queued.ownProcess, true)
        : (record => record && goneEnodevOutcome(directory, record))(provenGoneEnodevLaunch(directory, queued.ownProcess));
      if (!outcome) continue;
      if (!queued.terminal || !queued.outcomeSaved) {
        const pendingCleanup = queued.cleanupPending;
        delete queued.cleanupPending; // the route save is fenced while it is set
        queued.terminal ??= outcome;
        let saved = false;
        try { saved = this.#saveQueuedRouteOutcome(queued); } catch { saved = false; }
        if (!saved) {
          if (pendingCleanup !== undefined) queued.cleanupPending = pendingCleanup;
          this.#retryRecoveredAnswer(queued.info.id, queued);
          continue;
        }
        if (!queued.resolvedRecovered) {
          queued.resolvedRecovered = true;
          queued.resolve(queued.terminal);
          this.#emitLifecycle(queued.info, `run.${queued.terminal.status}`, Date.now(), { status: queued.terminal.status });
          this.#notifyQueuedComplete(queued);
        }
      }
      // The marker is removed only now. A failure here keeps it and the permit; the saved outcome is not saved again.
      let markerSettled = settledHere;
      if (!markerSettled) { try { markerSettled = settleGoneEnodevLaunch(directory, queued.ownProcess) !== undefined; } catch { markerSettled = false; } }
      if (!markerSettled) { this.#retryRecoveredAnswer(queued.info.id, queued); continue; }
      delete queued.cleanupPending;
      this.#stopRecoveryRetry(queued);
      if (this.#releaseHeldPermit(queued)) released++;
    }
    for (const managed of this.#runs.values()) {
      if (!managed.heldPermit || !managed.settled) continue;
      // pi-fabric#939 round 3: the record must be the CURRENT attempt's (a relaunch replaces it), and the exact gate
      // (own pid gone, exact ENODEV marker, this process run) holds BEFORE anything is delivered or written.
      if (!managed.ownProcess || String(managed.ownProcess.pid) !== managed.transport.sessionId) continue;
      const record = provenGoneEnodevLaunch(managed.runDirectory, managed.ownProcess);
      if (!record) continue;
      // Then prove, save, mark completed, release: a saved answer the spawner never got goes through its completion
      // path first (round 2), once; any failure keeps the permit and is retried.
      if (!this.#deliverRecoveredAnswer(managed, record)) { this.#retryRecoveredAnswer(managed.id, managed); continue; }
      if (!settleGoneEnodevLaunch(managed.runDirectory, managed.ownProcess)) continue;
      this.#stopRecoveryRetry(managed);
      delete managed.lostContact;
      managed.executionExited = true;
      this.#scheduleManagedPlacementTerminal(managed);
      if (this.#releaseHeldPermit(managed)) released++;
    }
    return released;
  }

  /**
   * The worker saved an answer (settlement.json) but the run settled without it (its exit was unconfirmed): deliver
   * the completed result through the spawner's completion path. True when there is nothing to deliver or it was
   * delivered (now or before: managed.recoveredAnswer makes it once); false keeps the permit for a later retry.
   */
  #deliverRecoveredAnswer(managed: ManagedAgent, record: Record<string, unknown>): boolean {
    if (managed.recoveredAnswer) return true;
    // A pending save (of the original settlement or of this recovery) is checked BEFORE any fast path (SEC 2).
    const pending = managed.settlementSaveFailure;
    const text = savedEnodevAnswer(managed.runDirectory);
    if (text === undefined || record.status === "completed") {
      return pending ? this.#saveSettledResult(managed, pending.result) : true;
    }
    const { error: _error, ...rest } = record as unknown as AgentRunResult;
    const recovered = { ...rest, status: "completed", text, enodevDelivered: true,
      finishedAt: typeof record.finishedAt === "number" ? record.finishedAt : Date.now(), updatedAt: Date.now() } as AgentRunResult;
    // Save (deliver) first; only a saved delivery is marked completed. A failed save leaves the record unmarked, so
    // the next pass retries the delivery; a failed mark after a save re-marks without saving again.
    if (!managed.recoveredSaved) {
      if (!this.#saveSettledResult(managed, recovered)) return false;
      managed.recoveredSaved = true;
    }
    // The separately saved result remains delivery authority; never rewrite a still-live prior attempt trace.
    if (!managed.statusTraceRenameFailed) {
      try { writeJsonAtomic(managed.statusFile, recovered, { durable: true }); } catch { return false; }
    }
    managed.recoveredAnswer = true;
    managed.latestRecord = compactUiRecord(recovered);
    managed.latestUiRecord = managed.latestRecord;
    if (managed.background && !this.#closing && this.config.notifyOnComplete && this.#onBackgroundComplete) {
      try { this.#onBackgroundComplete(this.#withTransportMetadata(recovered, managed) as AgentRunResult); } catch { /* best effort */ }
    }
    return true;
  }

  /**
   * pi-fabric#939 round 4: a held run whose recovered answer could not be saved retries on its own, not only on a later
   * spawn: one one-shot timer per held run, backoff 1, 2, 4, 8, 16 s, at most RECOVERY_RETRY_MAX tries (a reviewed
   * bounded retry, not a poll). The FIRST failure sends one owner alarm naming the run, whatever the held count. After
   * the last try the permit stays held (the next spawn or close event still re-checks).
   */
  #retryRecoveredAnswer(runId: string, managed: RecoveryRetry): void {
    if (!managed.recoveryAlarmed) {
      managed.recoveryAlarmed = true;
      const alarm: AgentAdmissionAlarm = { kind: "recovered-answer-save-failed", runId,
        heldPermits: this.heldPermits(), maxConcurrent: this.config.maxConcurrent, at: Date.now(),
        message: `run ${runId}: its recovered answer could not be saved for its spawner; its admission permit stays held ` +
          "while the save is retried (smarty-dev#9855)" };
      diagnostics.warn("src/agents/manager.ts", `[pi-fabric] ${alarm.message}`);
      try { this.#onAdmissionAlarm?.(structuredClone(alarm)); } catch { /* the stderr line stands */ }
    }
    const tries = managed.recoveryRetries ?? 0;
    if (managed.recoveryTimer || tries >= RECOVERY_RETRY_MAX || this.#closing) return;
    managed.recoveryRetries = tries + 1;
    managed.recoveryTimer = setTimeout(() => {
      delete managed.recoveryTimer;
      if (!this.#closing) this.#releaseProvenGone();
    }, RECOVERY_RETRY_BASE_MS * 2 ** tries);
    managed.recoveryTimer.unref?.();
  }

  /** Round 5 P2: a success by any path, or close, clears the run's retry timer. */
  #stopRecoveryRetry(entry: RecoveryRetry): void {
    if (entry.recoveryTimer) clearTimeout(entry.recoveryTimer);
    delete entry.recoveryTimer;
  }

  /** One alarm when held permits reach half of maxConcurrent, again every 6 h while they stay there. */
  #checkHeldPermits(now = Date.now()): void {
    const held = this.heldPermits();
    if (held * 2 < this.config.maxConcurrent) { this.#admissionAlarmAt = undefined; return; }
    if (this.#admissionAlarmAt !== undefined && now - this.#admissionAlarmAt < ADMISSION_REALARM_MS) return;
    this.#admissionAlarmAt = now;
    const alarm: AgentAdmissionAlarm = { heldPermits: held, maxConcurrent: this.config.maxConcurrent, at: now,
      message: `${held} of ${this.config.maxConcurrent} agent admission permits are held by launches whose exit is ` +
        "unconfirmed; new spawns queue behind them (smarty-dev#9855)" };
    diagnostics.warn("src/agents/manager.ts", `[pi-fabric] ${alarm.message}`);
    try { this.#onAdmissionAlarm?.(structuredClone(alarm)); } catch { /* the stderr line stands */ }
  }

  #settleQueued(queued: QueuedAgent, status: "stopped" | "failed", error: unknown): void {
    if (this.#admissionWaiting.delete(queued.info.id)) this.#scheduleAdmissionSnapshot();
    if (queued.terminal) return;
    this.#retentionRevision++;
    const now = Date.now();
    const record: AgentRunResult = {
      ...queued.info, task: queued.task, status,
      error: error instanceof Error ? error.message : String(error),
      ...(status === "failed" && error instanceof AgentLaunchPreparationTimeoutError && error.launchOutcome === "unlaunched"
        ? { launchPreparationTimeoutMs: error.timeoutMs } : {}),
      ...(status === "failed" && error instanceof FabricModelExceptionDeniedError && error.denial === "lane-unresolved"
        ? { launchDenial: "lane-unresolved" as const } : {}),
      startedAt: queued.enqueuedAt, updatedAt: now, finishedAt: now,
      turns: 0, toolCalls: 0, text: "",
      usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
    };
    queued.terminal = record;
    this.#saveQueuedRouteOutcome(queued);
    queued.resolve(record);
    this.#emitLifecycle(queued.info, `run.${status}`, now, { status });
    this.#invalidateUiList();
    this.#notifyQueuedComplete(queued);
  }

  #saveQueuedRouteOutcome(queued: QueuedAgent): boolean {
    if (queued.outcomeSaved) return true;
    if (!queued.terminal) return !queued.routeSaveFailure;
    let failure: unknown;
    // Finite retries only; persistent failure keeps the full terminal receipt and run files.
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        if (queued.routeOutcome || this.#onSettled) {
          // Even an unlaunched queued run needs a durable full source if archival fails.
          writeJsonAtomic(path.join(this.#runRoot, queued.info.id, "queued-result.json"), queued.terminal, { durable: true });
        }
        if (queued.routeOutcome || this.#onSettled) this.#stageArchive(path.join(this.#runRoot, queued.info.id), queued.terminal, "settlement", queued.completionRecipient, !queued.routeOutcome);
        this.#onSettled?.(queued.terminal, queued.completionRecipient);
        // Archival is independent of native custody. Keep the existing route fence:
        // an unresolved launcher must not commit its routed outcome yet.
        if (queued.cleanupPending) return !queued.routeSaveFailure;
        queued.routeOutcome?.(queued.terminal);
        if (queued.routeSaveFailure) queued.terminal.warnings = (queued.terminal.warnings ?? []).filter(warning => warning !== queued.routeSaveFailure);
        delete queued.routeSaveFailure;
        if (queued.routeOutcome || this.#onSettled) this.#commitArchive(path.join(this.#runRoot, queued.info.id), queued.terminal);
        // Recordless prelaunch sources are not worker runs. Persist their safe
        // archived state before best-effort retention, so a Windows sharing error
        // cannot make this committed source uncollectible on a later sweep.
        const directory = path.join(this.#runRoot, queued.info.id);
        if ((!fs.existsSync(path.join(directory, "status.json")) ||
            (readRecord(path.join(directory, "status.json")) as AgentRunRecord & { queuedArchiveCommitted?: boolean } | undefined)?.queuedArchiveCommitted) && !runTreeRemovalVeto(directory)) {
          writeJsonAtomic(path.join(directory, "status.json"), { id: queued.info.id, status: queued.terminal.status, queuedArchiveCommitted: true,
            ...runAttribution(queued.terminal),
            startedAt: queued.terminal.startedAt, updatedAt: queued.terminal.updatedAt, finishedAt: queued.terminal.finishedAt }, { durable: true });
          // Custody moves synchronously; a refusal keeps the committed source collectible later.
          void this.#removeRunTree(directory, queued.info.id).catch(() => undefined);
        }
        queued.outcomeSaved = true;
        return true;
      } catch (error) { failure = error; }
    }
    const warning = `Routing outcome save failed; queued run retained: ${String(failure)}`;
    if (!queued.routeSaveFailure) diagnostics.warn("src/agents/manager.ts", `[pi-fabric] ${warning}`);
    queued.terminal.warnings = [...(queued.terminal.warnings ?? []).filter(item => item !== queued.routeSaveFailure), warning];
    queued.routeSaveFailure = warning;
    this.#invalidateUiList();
    return false;
  }

  #notifyQueuedComplete(queued: QueuedAgent): void {
    if (queued.terminal && queued.background && !queued.completionNotified && !this.#closing && this.config.notifyOnComplete) {
      queued.completionNotified = true;
      try { this.#onBackgroundComplete?.(queued.terminal, queued.completionRecipient); } catch { /* must not break settlement */ }
    }
  }

  /** prepare (locator persisted) → register → start; Fabric never re-submits. */
  async #startHosted(
    adapter: FabricHostedRunner,
    context: FabricRunnerLaunchContext,
    launch: {
      request: AgentRunRequest;
      release: () => void;
      signal: AbortSignal | undefined;
      timeoutMs: number;
      files: { statusFile: string; lifecycleFile: string; logFile: string };
      modelPolicyWarnings?: string[];
      classAdmission?: ModelClassAdmission;
      prompt: AgentPromptMetadata;
      requestedThinking?: AgentRunRequest["thinking"];
      branch?: string;
      worktree?: string;
    },
  ): Promise<AgentHandleInfo> {
    const now = Date.now();
    const timeoutNote = ignoredTimeoutNote(this.config.timeoutMs, launch.request.timeoutMs);
    const record: AgentRunRecord = {
      ...lineageAttribution(context.lineage),
      id: context.id,
      name: context.name,
      task: context.task,
      ...(timeoutNote ? { timeoutNote } : {}),
      ...launch.prompt,
      status: "running",
      runner: adapter.id,
      transport: "hosted",
      cwd: context.cwd,
      ...(context.model ? { model: context.model, requestedModel: context.model } : {}),
      ...(launch.request.modelReason !== undefined ? { modelReason: launch.request.modelReason } : {}),
      ...(launch.modelPolicyWarnings?.length ? { warnings: [...launch.modelPolicyWarnings] } : {}),
      ...policyRecordFields(launch.classAdmission),
      ...(context.thinking ? { thinking: context.thinking } : {}),
      ...(launch.requestedThinking ? { requestedThinking: launch.requestedThinking } : {}),
      ...(context.residency === "durable" ? { residency: "durable" as const } : {}),
      startedAt: now,
      updatedAt: now,
      turns: 0,
      toolCalls: 0,
      text: "",
      usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
      logFile: launch.files.logFile,
      ...(launch.branch ? { branch: launch.branch } : {}),
      ...(launch.worktree ? { worktree: launch.worktree } : {}),
    };
    let managed: ManagedAgent | undefined;
    while (this.#releasePaused) await this.#waitForRelease(launch.signal);
    const hosted = await HostedRun.prepare(
      adapter,
      { ...context, idempotencyKey: context.id },
      { ...launch.files, stateFile: path.join(context.runDirectory, HOSTED_STATE_FILE) },
      record,
      this.#hostedHooks(() => managed),
    );
    while (this.#releasePaused) await this.#waitForRelease(launch.signal);
    if (launch.signal?.aborted || this.#closing) {
      hosted.abandon("Agent launch aborted before the hosted run was submitted");
      throw new Error("Agent launch aborted");
    }
    managed = this.#adoptHosted(hosted, {
      release: launch.release,
      signal: launch.signal,
      recovered: false,
      ...(launch.requestedThinking ? { requestedThinking: launch.requestedThinking } : {}),
    });
    await hosted.start();
    void this.#monitor(managed, launch.timeoutMs);
    return this.#handleInfo(managed, "running");
  }

  #hostedHooks(managed: () => ManagedAgent | undefined): HostedRunHooks {
    return {
      questionTimeoutMs: this.config.childQuestionTimeoutMs ?? DEFAULT_CHILD_QUESTION_TIMEOUT_MS,
      ...(this.config.childQuestions === "route" && this.#onChildQuestion
        ? {
            ask: (question: Record<string, unknown>) => {
              const run = managed();
              return run ? this.#askParent(run, question) : Promise.resolve({ cancelled: true as const });
            },
          }
        : {}),
    };
  }

  #adoptHosted(
    hosted: HostedRun,
    options: {
      release: () => void;
      signal?: AbortSignal | undefined;
      /** Re-attached after a restart: background completion, usage already ledgered. */
      recovered: boolean;
      requestedThinking?: AgentRunRequest["thinking"];
    },
  ): ManagedAgent {
    const record = hosted.record;
    const recovered = options.recovered;
    const managed: ManagedAgent = {
      presence: { status: record.status, startedAt: record.startedAt, updatedAt: record.updatedAt },
      // Route classification has no hosted transport; a hosted run classifies like a process task.
      runRoute: createRunRouteMetadata({
        runner: record.runner,
        transport: "process",
        ...(hosted.context.actorId ? { actorId: hosted.context.actorId } : {}),
        ...(hosted.context.actorName ? { actorName: hosted.context.actorName } : {}),
      }),
      // Hosted runs carry no captured mailbox principal; automatic outputs stay unattributed.
      outputPrincipal: undefined,
      onOutputPrincipalDowngrade: undefined,
      id: record.id,
      name: record.name,
      task: record.task,
      ...(record.timeoutNote ? { timeoutNote: record.timeoutNote } : {}),
      ...(record.promptSha256 ? { promptSha256: record.promptSha256 } : {}),
      ...(record.promptBytes !== undefined ? { promptBytes: record.promptBytes } : {}),
      ...(record.promptPath ? { promptPath: record.promptPath } : {}),
      ...(record.inputSha256 ? { inputSha256: record.inputSha256 } : {}),
      ...(record.inputBytes !== undefined ? { inputBytes: record.inputBytes } : {}),
      runner: record.runner,
      runnerAdapter: hosted.adapter,
      hosted,
      ...(hosted.context.kernel ? { kernel: hosted.context.kernel } : {}),
      recursive: false,
      residency: hosted.context.residency,
      cwd: record.cwd,
      statusFile: hosted.files.statusFile,
      lifecycleFile: hosted.files.lifecycleFile,
      lifecycleOffset: 0,
      lifecycleRemainder: Buffer.alloc(0),
      runDirectory: hosted.context.runDirectory,
      transport: hosted.handle,
      adapter: HOSTED_TRANSPORT,
      launch: { id: record.id, name: record.name, cwd: record.cwd, workerPath: "", workerArguments: [], attribution: runAttribution(record) },
      startupAttempts: 1,
      ...createAgentLifecycle<AgentRunResult>(options.release),
      abortSignal: options.signal,
      abortHandler: undefined,
      ...(record.model ? { model: record.model } : {}),
      ...(record.modelReason !== undefined ? { modelReason: record.modelReason } : {}),
      ...(record.warnings?.length ? { modelPolicyWarnings: [...record.warnings] } : {}),
      ...policyRecordFields(record.modelPolicy),
      ...(record.thinking ? { thinking: record.thinking } : {}),
      ...(options.requestedThinking ? { requestedThinking: options.requestedThinking } : {}),
      ...(record.branch ? { branch: record.branch } : {}),
      ...(record.worktree ? { worktree: record.worktree } : {}),
      settled: false,
      background: recovered,
      lastLivenessCheckAt: 0,
      resumeAttempts: 0,
      stopRequested: false,
      observedProgress: { turns: record.turns, toolCalls: record.toolCalls, usage: { ...record.usage } },
      // A recovered run's earlier usage reached the ledger before the restart.
      usageEmitted: recovered ? { ...record.usage } : { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
    };
    if (options.signal) {
      managed.abortHandler = () => this.#handleCallerAbort(managed.id);
      options.signal.addEventListener("abort", managed.abortHandler, { once: true });
    }
    this.#runs.set(managed.id, managed);
    this.#invalidateUiList();
    return managed;
  }

  /**
   * Re-attach hosted runs persisted under this run root, as after a resident
   * host restart. Recovery calls `attach`, never `start`: a run the adapter
   * cannot vouch for settles failed with outcome "indeterminate".
   */
  async recoverHostedRuns(): Promise<string[]> {
    let entries: string[];
    try {
      entries = fs.readdirSync(this.#runRoot);
    } catch {
      return [];
    }
    const recovered: string[] = [];
    for (const entry of entries) {
      while (this.#releasePaused) await this.#waitForRelease();
      if (this.#closing || this.#runs.has(entry) || !/^[0-9a-f]{32}$/.test(entry)) continue;
      const runDirectory = path.join(this.#runRoot, entry);
      const statusFile = path.join(runDirectory, "status.json");
      const record = readRecord(statusFile);
      const state = readHostedRunState(path.join(runDirectory, HOSTED_STATE_FILE));
      if (
        !record?.hosted ||
        !state ||
        record.id !== entry ||
        state.context.id !== entry ||
        terminalStatuses.has(record.status)
      ) {
        continue;
      }
      const adapter = getAgentRunner(state.runner);
      let refusal = adapter?.kind !== "hosted"
        ? `Hosted runner ${state.runner} is not registered in this process; the run outcome is indeterminate`
        : undefined;
      // The persisted launch scope is re-validated; a damaged one never re-attaches unscoped.
      if (!refusal && state.context.scope !== undefined) {
        try {
          state.context = { ...state.context, scope: normalizeScope(state.context.scope) };
        } catch (error) {
          refusal = `Hosted run scope is invalid (${error instanceof Error ? error.message : String(error)}); the run outcome is indeterminate`;
        }
      }
      if (refusal || adapter?.kind !== "hosted") {
        const now = Date.now();
        const { currentTool: _tool, blockedOn: _blocked, sleeping: _sleeping, ...rest } = record;
        writeRecord(statusFile, {
          ...rest,
          ...runAttribution(record),
          status: "failed",
          error: refusal!,
          outcome: "indeterminate",
          finishedAt: now,
          updatedAt: now,
        });
        continue;
      }
      let managed: ManagedAgent | undefined;
      const hosted = HostedRun.recover(
        adapter,
        state,
        {
          statusFile,
          lifecycleFile: path.join(runDirectory, "lifecycle.jsonl"),
          logFile: path.join(runDirectory, "events.jsonl"),
          stateFile: path.join(runDirectory, HOSTED_STATE_FILE),
        },
        { ...record, ...runAttribution(record) },
        this.#hostedHooks(() => managed),
      );
      managed = this.#adoptHosted(hosted, { release: () => {}, recovered: true });
      await hosted.attach();
      while (this.#releasePaused) await this.#waitForRelease();
      void this.#monitor(managed, Math.max(0, state.context.deadlineAt - Date.now()));
      recovered.push(entry);
    }
    return recovered;
  }

  /** Park or resume a hosted run whose runner declares `sleep`. */
  async sleep(id: string): Promise<void> {
    await this.#requireHosted(id, "sleep").park("sleep");
  }

  async wake(id: string): Promise<void> {
    while (this.#releasePaused) await this.#waitForRelease();
    await this.#requireHosted(id, "sleep").park("wake");
  }

  #requireHosted(id: string, capability: "sleep"): HostedRun {
    const managed = this.#requireRun(id);
    if (!managed.hosted) throw new Error(`The ${managed.runnerAdapter.label} runner does not support ${capability}`);
    return managed.hosted;
  }

  async run(
    request: AgentRunRequest,
    signal?: AbortSignal,
    onSpawned?: (handle: AgentHandleInfo) => void,
    authorize?: () => boolean,
    onOutputPrincipalDowngrade?: () => void,
    onQueued?: (handle: AgentHandleInfo) => void,
    preparation?: AgentLaunchPreparationOptions,
    onActorRunLost?: () => boolean,
  ): Promise<AgentRunResult> {
    while (this.#releasePaused && !request.residentStartupProbe) await this.#waitForRelease(signal);
    if (request.actorId && request.activationId && !signal?.aborted && (!authorize || authorize())) {
      const stopped = await recoverDurableActorStop(this.#runRoot, request.actorId, request.activationId, this.#closeAbort.signal);
      if (stopped) return stopped;
    }
    const recovered = this.#recoverEnodevRun(request, signal, authorize);
    if (recovered) return recovered;
    const handle = await this.spawn(request, signal, authorize, undefined, onOutputPrincipalDowngrade, onSpawned, preparation,
      undefined, undefined, onActorRunLost);
    const queued = this.#queued.get(handle.id);
    if (queued && !queued.terminal && !queued.preparing) onQueued?.(this.#queuedInfo(queued));
    // The actor drain's own run is a same-session execution fence, including
    // while its queued result is promoted. Public wait remains an observation.
    return request.actorId ? this.#wait(handle.id, {}, false) : this.wait(handle.id);
  }

  /** Caller/actor quality assertion, joined to a locally owned routed run only. */

  /** Side-effect-free settlement join for preparation before a durable mutation fence. */
  async join(id: string): Promise<void> {
    if (this.#hasPreviousRun(id)) return;
    const managed = this.#requireRun(id);
    if (!managed.settled) {
      if (!managed.result) throw new Error(`Agent ${id} has no pending result`);
      await managed.result;
    }
  }

  /**
   * Waits for a run's result and consumes it. With timeoutMs, a run still going at the bound is
   * detached instead (smarty-dev#854): it continues, nothing is consumed, and its result arrives
   * as a completion message. An optional signal cancels only this observation (Main's
   * program deadline / Escape), detaches the run, and leaves its result unconsumed.
   * Unbounded public observation of an unobservable cancelled registration may
   * reject without settling its lifecycle or consuming a result.
   */
  wait(id: string, options: { timeoutMs?: number; signal?: AbortSignal; deferConsumption?: (consume: () => void, abandon?: () => void) => void } = {}): Promise<AgentRunResult> {
    return this.#wait(id, options);
  }

  async #wait(id: string, options: { timeoutMs?: number; signal?: AbortSignal; deferConsumption?: (consume: () => void, abandon?: () => void) => void }, observeFailure = true): Promise<AgentRunResult> {
    const previous = this.#previousRun(id);
    if (previous) {
      if (options.deferConsumption) options.deferConsumption(() => this.markForeground(id), () => this.abandonForeground(id));
      this.prepareForeground(id);
      if (!options.deferConsumption) this.markForeground(id);
      return previous;
    }
    const consumed = (): void => {
      if (options.deferConsumption) options.deferConsumption(() => this.markForeground(id), () => this.abandonForeground(id));
      this.prepareForeground(id);
      if (!options.deferConsumption) this.markForeground(id);
    };
    const queued = this.#queued.get(id);
    if (queued) {
      if (!options.deferConsumption) queued.background = false;
      const result = options.timeoutMs === undefined && options.signal === undefined
        ? await (observeFailure ? this.#observedResult(queued) : queued.result)
        : await this.#boundedResult(queued, options);
      consumed();
      if (queued.inputRefusal) throw queued.inputRefusal;
      return structuredClone(result);
    }
    const managed = this.#requireRun(id);
    if (!options.deferConsumption) managed.background = false;
    if (!managed.settled) {
      if (!managed.result) throw new Error(`Agent ${id} has no pending result`);
      const result = options.timeoutMs === undefined && options.signal === undefined
        ? await (observeFailure ? this.#observedResult(managed) : managed.result)
        : await this.#boundedResult(managed, options);
      consumed();
      return result;
    }
    const result = this.#settledResult(managed);
    consumed();
    return result;
  }

  /** No rejected shared promise: only current public observers receive this error. */
  #failCancelledObservation(managed: ManagedAgent, error?: unknown): void {
    const lost = uncheckedExternalExit(managed.transport)
      ? "external transport has no checked exit contract" : managed.transport.lostContact?.();
    // A refused stop or failed probe with exact contact remains observable.
    if (!managed.launchCancelled || managed.settled || managed.executionExited || lost === undefined) return;
    const observation = this.#resultObservation(managed);
    observation.failure ??= error instanceof Error ? error
      : new Error(`Agent ${managed.id} execution exit unconfirmed; custody retained: ${lost}`);
    for (const listener of observation.listeners) listener.reject(observation.failure);
    observation.listeners.clear();
  }

  #resultObservation(managed: ManagedAgent | QueuedAgent): AgentResultObservation {
    if (managed.observation) return managed.observation;
    const result = managed.result;
    if (!result) throw new Error(`Agent ${"info" in managed ? managed.info.id : managed.id} has no pending result`);
    const observation: AgentResultObservation = { listeners: new Set() };
    managed.observation = observation;
    // One lifecycle subscription per promoted channel, not one retained promise
    // reaction per rejected public waiter while execution may remain unknown.
    void result.then(value => {
      for (const listener of observation.listeners) listener.resolve(value);
      observation.listeners.clear();
    }, error => {
      for (const listener of observation.listeners) listener.reject(error);
      observation.listeners.clear();
    });
    return observation;
  }

  #observedResult(managed: ManagedAgent | QueuedAgent): Promise<AgentRunResult> {
    const result = managed.result;
    if (!result) throw new Error(`Agent ${"info" in managed ? managed.info.id : managed.id} has no pending result`);
    // Normal managed runs retain their original result/promise path. A queued
    // observer must carry its channel across possible cancelled promotion.
    if ("info" in managed ? managed.terminal !== undefined : !managed.launchCancelled) return result;
    const observation = this.#resultObservation(managed);
    if (observation.failure) return Promise.reject(observation.failure);
    return new Promise<AgentRunResult>((resolve, reject) => {
      observation.listeners.add({ resolve, reject });
    });
  }

  #readResult(managed: ManagedAgent): AgentRunRecord | undefined {
    // A failed publication retains the manager's validated full outcome for retry.
    // Worker status remains progress only: it cannot replace a settled outcome.
    if (managed.settlementSaveFailure) return structuredClone(managed.settlementSaveFailure.result);
    if (!managed.settledResultFile) {
      if (!managed.settled) return readRecord(managed.statusFile);
      throw Object.assign(new Error(`Fabric agent ${managed.id} has no published terminal result; result unavailable or unauthenticated (authentication/integrity failure)`),
        { code: "FABRIC_MISSING_RESULT" as const });
    }
    const file = this.#ownedResultFile(managed);
    const result = file && readAuthenticatedRecord(file, file, managed.resultFingerprint);
    if (result && result.id === managed.id && terminalStatuses.has(result.status)) {
      if (this.#closing && managed.resultCollected && managed.settledSummary) return this.#collectedResult(managed, managed.settledSummary);
      return result;
    }
    // Even collected summaries require the original held file's exact fingerprint.
    // Canonical absence/replacements never substitute for that authentication.
    throw Object.assign(new Error(`Fabric agent ${managed.id} has no saved terminal result at ${managed.settledResultFile}; result unavailable or unauthenticated (authentication/integrity failure)`),
      { code: "FABRIC_MISSING_RESULT" as const });
  }

  /** Only manager-owned bounded facts survive owned collection, never worker status or UI snapshots. */
  #collectedResult(managed: ManagedAgent, summary: SettledSummary): AgentRunRecord {
    return {
      ...managed.runRoute, id: managed.id, name: managed.name, task: "", status: summary.status, runner: managed.runner,
      transport: managed.transport.kind, cwd: managed.cwd, startedAt: summary.startedAt, updatedAt: summary.updatedAt,
      turns: summary.turns, toolCalls: summary.toolCalls, text: "", usage: { ...summary.usage },
      ...(summary.finishedAt !== undefined ? { finishedAt: summary.finishedAt } : {}),
      ...(summary.exitCode !== undefined ? { exitCode: summary.exitCode } : {}),
      ...(summary.error !== undefined ? { error: summary.error } : {}),
      warnings: ["Run files were collected at close; this is the manager's bounded terminal summary, not the exact result"],
    };
  }

  /** Observe a settled outcome, independently of foreground consumption receipts. */
  #settledResult(managed: ManagedAgent): AgentRunResult {
    // Manager-owned publication freezes custody failures as well as successes;
    // a late worker status or provisional final answer cannot replace it.
    const record = this.#readResult(managed);
    if (!record || !terminalStatuses.has(record.status)) {
      throw new Error(`Agent ${managed.id} settled without a result`);
    }
    return this.#withCleanupStatus(managed.id, this.#withTransportMetadata(record, managed)) as AgentRunResult;
  }

  #boundedResult(managed: ManagedAgent | QueuedAgent, options: { timeoutMs?: number; signal?: AbortSignal }): Promise<AgentRunResult> {
    const { timeoutMs, signal } = options;
    let timer: NodeJS.Timeout | undefined;
    let abort: (() => void) | undefined;
    const bound = new Promise<never>((_resolve, reject) => {
      // Interactive Main owns the observation, not the child. Ending its program
      // must also end the wait without consuming a later detached completion.
      abort = () => {
        this.#detach(managed, "caller stopped waiting; the run continues");
        reject(signal?.reason ?? new Error("Agent wait aborted; the run continues"));
      };
      if (signal?.aborted) { abort(); return; }
      signal?.addEventListener("abort", abort, { once: true });
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => {
          this.#detach(managed, "agents.wait reached its bound; the run continues");
          reject(new AgentWaitBoundError(
            `agents.wait: ${"info" in managed ? managed.info.name : managed.name} is still running after ${describeWaitBound(timeoutMs)}. It continues, and its result ` +
              "arrives as a completion message after this turn: end the turn now.",
          ));
        }, timeoutMs);
        timer.unref?.();
      }
    });
    return Promise.race([managed.result!, bound]).finally(() => {
      clearTimeout(timer);
      if (abort) signal?.removeEventListener("abort", abort);
    });
  }

  /** A terminal worker status is provisional until its retry supervisor settles the run. */
  isSettled(id: string): boolean {
    if (this.#hasPreviousRun(id)) return true;
    const queued = this.#queued.get(id);
    return queued ? queued.terminal !== undefined : this.#requireRun(id).settled;
  }

  prepareForeground(id: string): void {
    if (!this.isSettled(id)) return;
    this.#onBeforeResultReturned?.(id);
    this.#foregroundPrepared.add(id);
  }

  markForeground(id: string): void {
    // A deferred publication can outlive bounded summary/handle retention. Its
    // preparation receipt already certified settlement; never drop that debt.
    if (!this.#foregroundPrepared.has(id) && !this.isSettled(id)) return;
    if (!this.#foregroundPrepared.has(id)) this.prepareForeground(id);
    this.#foregroundDelivered.add(id); // Publication happened; cleanup cannot make a later abandon unread.
    const queued = this.#queued.get(id);
    if (queued) queued.background = false;
    const managed = this.#runs.get(id);
    if (managed) managed.background = false;
    this.#onResultConsumed?.(id);
    if (!managed && !queued && !this.#hasPreviousRun(id)) {
      this.#foregroundPrepared.delete(id);
      this.#foregroundDelivered.delete(id);
    }
  }

  abandonForeground(id: string): void {
    if (!this.#foregroundDelivered.has(id)) {
      this.#foregroundPrepared.delete(id);
      this.#pendingAbandonment.add(id);
      this.#retryAbandonment(id);
    }
    if (!this.#hasPreviousRun(id) && (this.#runs.has(id) || this.#queued.has(id))) this.detachSignal(id);
  }

  #retryAbandonment(id: string): void {
    if (this.#foregroundDelivered.has(id)) { this.#pendingAbandonment.delete(id); return; }
    for (let attempt = 0; attempt < 3; attempt++) {
      try { this.#onResultAbandoned?.(id); this.#pendingAbandonment.delete(id); return; }
      catch { /* Retain the rollback obligation for close if storage is still unavailable. */ }
    }
  }

  detachSignal(id: string): void {
    this.#detach(this.#queued.get(id) ?? this.#requireRun(id), "caller detached; the run continues");
  }

  /**
   * An abort belongs to the caller, not to the run it started: a returned guest
   * program, a cancelled tool call, or a spent sandbox deadline must not discard
   * hours of participant work. A run that already produced progress is detached
   * and keeps going to a real terminal state; a run that never started working is
   * still stopped, because releasing it loses nothing.
   */
  /**
   * Its owner no longer wants this run (an actor stopped or removed while the run finishes): it
   * may end on its own, but a worker that dies is not relaunched (smarty-dev#2184 item 8b).
   */
  abandon(id: string): void {
    // A queued activation has no worker to finish: revoke its permit request.
    this.#queued.get(id)?.abort.abort();
    const managed = this.#runs.get(id);
    if (managed && !managed.settled) managed.abandoned = true;
  }

  #handleCallerAbort(id: string): void {
    const managed = this.#runs.get(id);
    if (!managed || managed.settled || this.#closing) return;
    if (!this.#observedWork(managed)) {
      void this.#stop(id, true, false).catch(() => undefined);
      return;
    }
    this.#detach(managed, "caller aborted; the run continues");
  }

  #detach(managed: ManagedAgent | QueuedAgent, reason: string): void {
    if ("info" in managed) {
      const running = this.#runs.get(managed.info.id);
      if (running) {
        this.#detach(running, reason);
        return;
      }
      managed.background = true;
      this.#notifyQueuedComplete(managed);
      return;
    }
    const attached = managed.abortSignal !== undefined || managed.abortHandler !== undefined;
    if (managed.abortSignal && managed.abortHandler) {
      managed.abortSignal.removeEventListener("abort", managed.abortHandler);
    }
    managed.abortSignal = undefined;
    managed.abortHandler = undefined;
    if (managed.background) return;
    managed.background = true;
    // A fast worker may settle before agents.spawn returns and detaches it.
    if (managed.settled) {
      const record = this.#readResult(managed) ?? managed.latestRecord;
      if (record && terminalStatuses.has(record.status)) {
        this.#notifyBackgroundComplete(managed, this.#withTransportMetadata(record, managed) as AgentRunResult);
      }
    }
    if (attached) {
      this.#emitLifecycle(managed, "run.detached", Date.now(), { data: { reason } });
    }
  }

  #observedWork(managed: ManagedAgent): boolean {
    const { turns, toolCalls } = managed.observedProgress;
    if (turns > 0 || toolCalls > 0) return true;
    const record = managed.latestRecord ?? readRecord(managed.statusFile);
    return record !== undefined && (record.turns > 0 || record.toolCalls > 0);
  }

  /**
   * Track element-wise maxima of the run's counters. Usage components only grow
   * within a run, so a per-field maximum stays the cumulative total even when a
   * host-synthesized stop or transport-death record resets the counters to zero.
   */
  #observeProgress(managed: ManagedAgent, record: AgentRunRecord): void {
    this.#observePresence(managed, record);
    this.#observeAdmissionStatus(managed.id, record);
  }

  status(id: string): AgentRunRecord | AgentHandleInfo {
    const queued = this.#queued.get(id);
    if (queued) return this.#withCleanupStatus(id, queued.terminal ? structuredClone(queued.terminal) : this.#queuedInfo(queued));
    const previous = this.#previousRun(id);
    if (previous) {
      this.#terminalNoticeOutbox.recover(path.dirname(this.#previousRuns.get(id)!.resultFile));
      return previous;
    }
    const managed = this.#requireRun(id);
    this.#observeFinalAnswer(managed);
    this.#routeTerminalNotices(managed);
    const record = this.#readResult(managed) ?? managed.latestRecord;
    if (!record) {
      const info = this.#handleInfo(managed, "running");
      const deliveries = this.#checkFollowUps(managed);
      if (deliveries.length) info.followUpDeliveries = deliveries;
      return info;
    }
    this.#observePresence(managed, record);
    this.#observeAdmissionStatus(managed.id, record);
    const compact = compactUiRecord(record);
    const ui = managed.latestUiRecord;
    managed.latestRecord = compact;
    // A status read can refresh the cache before the monitor's next poll. Keep the
    // UI projection in step, or the monitor's change check never republishes it.
    if (!ui || ui.updatedAt !== compact.updatedAt || ui.status !== compact.status ||
        ui.runnerSessionId !== compact.runnerSessionId || ui.currentTool !== compact.currentTool) {
      managed.latestUiRecord = compact;
      this.#invalidateUiList();
    }
    const result = structuredClone(this.#withCleanupStatus(managed.id, this.#publicRecord(this.#withTransportMetadata(record, managed), managed)));
    this.#pruneRetainedUiRecords();
    const deliveries = this.#checkFollowUps(managed);
    if (deliveries.length) result.followUpDeliveries = deliveries;
    return result;
  }

  list(): Array<AgentRunRecord | AgentHandleInfo> {
    return [
      ...[...this.#runs.values()].map(managed => {
        try { return this.status(managed.id); }
        catch (error) { return this.#resultReadErrorHandle(managed, error); }
      }),
      ...[...this.#queued.keys()].map(id => this.status(id)),
    ];
  }

  /** Presentation failure only: preserve lifecycle/custody and never synthesize a result. */
  #resultReadErrorHandle(managed: ManagedAgent, error: unknown): AgentHandleInfo {
    const code = (error as { code?: unknown } | null)?.code;
    return { ...this.#handleInfo(managed, this.#presenceInfo(managed).status),
      error: `${typeof code === "string" ? uiText(code, 80) : "FABRIC_RESULT_READ_ERROR"}: result unavailable or unauthenticated (authentication/integrity failure): ${uiText(error instanceof Error ? error.message : String(error), 1_024)}` };
  }

  /** Result-free, I/O-free projection of retained manager ownership, including active native-close debts.
   * Handle retention supplies the row bound; no preview/result read or nested discovery is permitted here. */
  listForPresence(): AgentPresenceInfo[] {
    const records = [...this.#runs.values()].map(managed => this.#presenceInfo(managed));
    let queuePosition = 0;
    for (const queued of this.#queued.values()) {
      const info = queued.info, terminal = queued.terminal;
      records.push({
        ...this.#presenceMetadata(info),
        turns: terminal?.turns ?? 0, toolCalls: terminal?.toolCalls ?? 0,
        usage: terminal ? { ...terminal.usage } : { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0 },
        status: terminal?.status ?? info.status,
        startedAt: terminal?.startedAt ?? queued.enqueuedAt,
        updatedAt: terminal?.updatedAt ?? queued.enqueuedAt,
        ...(terminal?.finishedAt !== undefined ? { finishedAt: terminal.finishedAt } : {}),
        ...(!terminal && !queued.preparing ? { queuePosition: ++queuePosition } : {}),
        ...(this.#mainAgentId ? { mainAgentId: this.#mainAgentId } : {}),
        ...(this.#fabricSessionId ? { fabricSessionId: this.#fabricSessionId } : {}),
      });
    }
    return structuredClone(records);
  }

  listForUi(): Array<AgentRunRecord | AgentHandleInfo> {
    if (this.#uiListCache?.revision === this.#uiListRevision) {
      return this.#uiListCache.value;
    }
    const runs = [...this.#runs.values()];
    const active = runs.filter((managed) => !managed.settled);
    const settled = runs.filter((managed) => managed.settled);
    const listBudget = MAX_RETAINED_UI_BYTES - MAX_RETAINED_UI_SNAPSHOT_BYTES;
    const selected = new Map<string, AgentRunRecord | AgentHandleInfo>();
    let bytes = 4;
    const projection = (managed: ManagedAgent): AgentRunRecord | AgentHandleInfo => {
      try { return projectResult(managed); }
      catch (error) {
        // A result authentication/rehydration failure is local to this task, never a
        // fabricated failed run or a reason to lose the rest of the dashboard.
        return this.#resultReadErrorHandle(managed, error);
      }
    };
    const projectResult = (managed: ManagedAgent): AgentRunRecord | AgentHandleInfo => {
      let record = managed.latestUiRecord;
      if (!record) {
        // A finishing task whose preview was byte-evicted remains visible as a
        // handle. Rehydrating every full answer here defeats the UI byte budget
        // and makes each refresh read all native-close obligations' payloads.
        if (!managed.settled && managed.finalAnswerStatus && !managed.latestRecord) return this.#handleInfo(managed, this.#presenceInfo(managed).status);
        const latest = managed.latestRecord ?? this.#readResult(managed);
        if (!latest) return this.#handleInfo(managed, "running");
        record = compactUiRecord(latest);
        managed.latestRecord = record;
        managed.latestUiRecord = record;
      }
      return this.#withCleanupStatus(managed.id, compactUiRecord(this.#publicRecord(this.#withTransportMetadata(record, managed), managed)));
    };
    // Live ownership always stays visible. If its detailed snapshot cannot fit,
    // display the handle; never omit an active agent in favour of old results.
    for (const managed of active) {
      let record = projection(managed);
      if (bytes + uiPayloadBytes(record) + 2 > listBudget) record = { ...this.#handleInfo(managed, this.#presenceInfo(managed).status),
        ...(record.error ? { error: record.error } : {}) };
      selected.set(managed.id, record);
      bytes += uiPayloadBytes(record) + 2;
    }
    const queuedValue = [...this.#queued.values()].map(queued =>
      queued.terminal ? compactUiRecord(queued.terminal) : this.#queuedInfo(queued));
    for (const record of queuedValue) bytes += uiPayloadBytes(record) + 2;
    const settledCount = Math.max(0, MAX_RETAINED_UI_RUNS - active.length - queuedValue.length);
    for (const managed of (settledCount > 0 ? settled.slice(-settledCount) : []).reverse()) {
      if (selected.size - active.length >= settledCount) break;
      const record = projection(managed);
      const size = uiPayloadBytes(record) + 2;
      if (bytes + size > listBudget) break;
      selected.set(managed.id, record);
      bytes += size;
    }
    const value = runs.flatMap(managed => selected.has(managed.id) ? [selected.get(managed.id)!] : []);
    value.push(...queuedValue);
    this.#pruneRetainedUiRecords();
    // An unusually large live/queued handle set remains queryable, but is not
    // retained as an over-budget UI-list cache.
    this.#uiListCache = bytes <= listBudget ? { revision: this.#uiListRevision, value } : undefined;
    return value;
  }

  /** Cached, progressing ownership preparation. Unknown/unfinished proof is a
   * wildcard veto; terminal status never substitutes for checked worker exit.
   * refresh is for explicit offline verification, not the resident poll. */
  retentionReferences(options: { refresh?: boolean; now?: number; budgetMs?: number; maxEntries?: number } = {}): Set<string> {
    if (!retentionV2Enabled()) return this.#mainRetentionReferences();
    const now = options.now ?? Date.now();
    if (options.refresh) this.#retentionWatermarkRefresh = 0;
    const generation = this.#retentionGeneration();
    const refs = this.#referenceScan.snapshot(generation, (protect, expired, retry) => this.#scanRetentionReferences(protect, expired, retry, now), options);
    // Expose a readable owner while its tree proof is suspended, without
    // baking a transient deadline fence into the completed snapshot.
    if (this.#retentionSliceHint) {
      for (const value of [this.#retentionSliceHint.id, this.#retentionSliceHint.actorId]) {
        if (value) { if (refs.size < 1024) refs.add(value); else refs.add("*"); }
      }
    }
    return refs;
  }

  // Windows scope cut: verbatim main 9387af87 implementation.
  #mainRetentionReferences(): Set<string> {
    const refs = new Set<string>();
    const protect = (id: string, actorId?: string) => { refs.add(id); if (actorId) refs.add(actorId); };
    for (const queued of this.#queued.values()) {
      if (!queued.terminal || queued.cleanupPending || hasUnresolvedWorker(path.join(this.#runRoot, queued.info.id))) {
        protect(queued.info.id, queued.info.actorId);
      }
    }
    for (const managed of this.#runs.values()) {
      const pid = managed.transport.kind === "process" ? Number(managed.transport.sessionId) : undefined;
      const unconfirmedProcess = pid !== undefined && (!Number.isSafeInteger(pid) || pid <= 0 || processAlive(pid));
      if (!managed.settled || managed.processStopPending || (managed.actorId && managed.nativeReleasePending) || managed.lostContact || managed.settlementSaveFailure || uncheckedExternalExit(managed.transport) ||
          // Settlement and primary exit do not prove descendant exit. The
          // persistent tree veto checks every descendant's worker identity too.
          unconfirmedProcess || runTreeExitVeto(this.#ownedRunDirectory(managed), 0, undefined, true)) protect(managed.id, managed.actorId);
    }
    // A restarted host does not own handles for the previous host's actor workers.
    // Reuse offline retention's exit/ownership predicate; a truncated or unknown
    // tree vetoes all stopped-actor proofs, rather than guessing its association.
    const started = performance.now();
    const expired = () => performance.now() - started >= 5;
    let directory: fs.Dir | undefined;
    try {
      try { fs.lstatSync(this.#runRoot); }
      catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return refs; throw error; }
      if (!ownedStat(this.#runRoot)?.isDirectory()) { refs.add("*"); return refs; }
      directory = fs.opendirSync(this.#runRoot);
      let entry: fs.Dirent | null;
      while (!expired() && (entry = directory.readSync())) {
        if (this.#managedTempRoot && entry.name === ".fabric-owner.json") continue;
        if (this.#runs.has(entry.name) || this.#queued.has(entry.name)) continue;
        const run = path.join(this.#runRoot, entry.name);
        if (!entry.isDirectory()) { refs.add("*"); continue; }
        const status = ownedStat(path.join(run, "status.json"));
        const record = status?.isFile() && status.size <= 1024 * 1024 ? readRecord(path.join(run, "status.json")) : undefined;
        // Without a surviving handle, only a checked process identity can
        // establish exit; a terminal record with no PID is still uncertain.
        const pid = record?.transport === "process" && typeof record.sessionId === "string" && /^\d+$/.test(record.sessionId)
          ? Number(record.sessionId) : undefined;
        if (pid !== undefined && !processAlive(pid) && !runTreeExitVeto(run, 0, expired, true) && isSettledTerminalRun(run, expired)) continue;
        const actorId = record?.actorId;
        if (typeof actorId === "string" && /^[A-Za-z0-9_-]+$/.test(actorId)) protect(entry.name, actorId);
        else refs.add("*");
      }
      if (expired()) refs.add("*");
    } catch { refs.add("*"); }
    finally { try { directory?.closeSync(); } catch { refs.add("*"); } }
    return refs;
  }


  /** Archival never discharges a live manager's result/publication custody,
   * even if its saved status is terminal or its handle has settled. */
  hasRunCustody(id: string): boolean { return this.#runs.has(id) || this.#queued.has(id); }

  #retentionGeneration(): string {
    return `${this.#runs.size}:${this.#queued.size}:${this.#retentionRevision}:${RetentionReferenceScan.directoryGeneration(this.#runRoot)}`;
  }

  /** Prepared references are protective hints, NOT cached authority. Before
   * expiring an exchange, re-evaluate the exact writer/tree under a count/time
   * budget. In-place nested/status changes need no run-set mtime. */
  retentionCustodyVeto(id: string): boolean {
    if (!retentionV2Enabled()) return this.#mainRetentionReferences().has(id);
    const started = performance.now(), expired = () => performance.now() - started >= 2;
    const check = (runId: string): boolean => {
      const queued = this.#queued.get(runId);
      if (queued) return !queued.terminal || !!queued.cleanupPending ||
        !boundedRunTree(path.join(this.#runRoot, runId), expired) || hasUnresolvedWorker(path.join(this.#runRoot, runId), 0, expired);
      const managed = this.#runs.get(runId);
      const directory = managed?.runDirectory ?? path.join(this.#runRoot, runId);
      if (managed) {
        const pid = managed.transport.kind === "process" ? Number(managed.transport.sessionId) : undefined;
        if (!managed.settled || managed.processStopPending || (managed.actorId && managed.nativeReleasePending) || managed.lostContact || managed.settlementSaveFailure || uncheckedExternalExit(managed.transport) ||
            (pid !== undefined && (!Number.isSafeInteger(pid) || pid <= 0 || processAlive(pid)))) return true;
      }
      return !boundedRunTree(directory, expired) || !!runTreeExitVeto(directory, 0, expired, true) || expired();
    };
    if (this.#runs.has(id) || this.#queued.has(id) || ownedStat(path.join(this.#runRoot, id))?.isDirectory()) return check(id);
    if (this.#retentionIndexUnsafe || !this.#referenceScan.current(this.#retentionGeneration())) return true;
    let count = 0;
    // Admission can add an actor-owned handle after its portion of the
    // preparation cursor passed. Check current manager ownership, not only
    // historical actor hints; overflow/time uncertainty remains a veto.
    for (const managed of this.#runs.values()) {
      if (++count > 64 || expired()) return true;
      if (managed.actorId === id && check(managed.id)) return true;
    }
    for (const queued of this.#queued.values()) {
      if (++count > 64 || expired()) return true;
      if (queued.info.actorId === id && check(queued.info.id)) return true;
    }
    for (const runId of this.#retentionActors.get(id) ?? []) {
      if (++count > 64 || expired() || check(runId)) return true;
    }
    return expired();
  }

  *#scanRetentionReferences(protect: (id: string, actorId?: string) => void, expired: () => boolean, retry: () => void, now: number): Generator<void> {
    // Refresh only at a factory boundary: crossing the interval while the
    // historical walk is suspended must not erase its already-visited prefix.
    if (now >= this.#retentionWatermarkRefresh) {
      this.#retentionWatermark.clear(); this.#retentionWatermarkRefresh = now + this.#referenceScan.intervalMs;
    }
    this.#retentionSliceHint = undefined;
    this.#retentionActors.clear(); this.#retentionActorRuns = 0; this.#retentionIndexUnsafe = false;
    const index = (id: string, actorId?: unknown) => {
      if (actorId === undefined) return;
      if (typeof actorId !== "string" || !/^[A-Za-z0-9_-]+$/.test(actorId)) {
        this.#retentionIndexUnsafe = true; protect("*"); return;
      }
      let ids = this.#retentionActors.get(actorId);
      if (ids?.has(id)) return;
      if (++this.#retentionActorRuns > 1024) { this.#retentionIndexUnsafe = true; protect("*"); return; }
      if (!ids) this.#retentionActors.set(actorId, ids = new Set());
      ids.add(id);
    };
    // Resume at the failed predicate, not at the status read for the whole
    // unit. Slow filesystems can consume a slice in any one synchronous call.
    // Such a timeout is a protective hint for this snapshot, never a 60-second
    // cached ownership fact; retry it on a later completed factory/delta pass.
    let incomplete = false;
    function* proof(check: () => boolean): Generator<void, boolean> {
      for (let attempt = 0; attempt < 3; attempt++) {
        if (expired()) yield;
        const result = check();
        if (!expired()) return result;
        if (attempt < 2) yield;
      }
      incomplete = true; retry(); return false;
    }
    for (const queued of this.#queued.values()) {
      incomplete = false;
      index(queued.info.id, queued.info.actorId);
      if (!queued.terminal || queued.cleanupPending || !(yield* proof(() => boundedRunTree(path.join(this.#runRoot, queued.info.id), expired))) ||
          !(yield* proof(() => !hasUnresolvedWorker(path.join(this.#runRoot, queued.info.id), 0, expired)))) {
        protect(queued.info.id, queued.info.actorId);
      }
      yield;
    }
    for (const managed of this.#runs.values()) {
      incomplete = false;
      index(managed.id, managed.actorId);
      const pid = managed.transport.kind === "process" ? Number(managed.transport.sessionId) : undefined;
      const unconfirmedProcess = pid !== undefined && (!Number.isSafeInteger(pid) || pid <= 0 || processAlive(pid));
      if (!managed.settled || managed.processStopPending || (managed.actorId && managed.nativeReleasePending) || managed.lostContact || managed.settlementSaveFailure || uncheckedExternalExit(managed.transport) ||
          unconfirmedProcess || !(yield* proof(() => boundedRunTree(managed.runDirectory, expired))) ||
          !(yield* proof(() => !runTreeExitVeto(this.#ownedRunDirectory(managed), 0, expired, true)))) protect(managed.id, managed.actorId);
      yield;
    }
    // Reconcile activity with a persistent identity watermark. Directory
    // enumeration may repeat, but historical status/tree preparation does not.
    // New/replaced runs alone need expensive work until the periodic refresh.
    let generation: string;
    do {
      generation = RetentionReferenceScan.directoryGeneration(this.#runRoot);
      let directory: fs.Dir | undefined;
      try {
        try { fs.lstatSync(this.#runRoot); }
        catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return; throw error; }
        if (!ownedStat(this.#runRoot)?.isDirectory()) { protect("*"); return; }
        directory = fs.opendirSync(this.#runRoot);
        let entry: fs.Dirent | null;
        while ((entry = directory.readSync())) {
          if (!(this.#managedTempRoot && entry.name === ".fabric-owner.json") && !this.#runs.has(entry.name) && !this.#queued.has(entry.name)) {
            const run = path.join(this.#runRoot, entry.name), stat = ownedStat(run);
            if (!entry.isDirectory() || !stat?.isDirectory()) protect("*");
            else {
              const identity = `${stat.dev}:${stat.ino}:${stat.birthtimeMs}:${stat.ctimeMs}`;
              let prepared = this.#retentionWatermark.get(entry.name);
              if (prepared?.identity !== identity) {
                incomplete = false;
                const status = ownedStat(path.join(run, "status.json"));
                const record = status?.isFile() && status.size <= 1024 * 1024 ? readRecord(path.join(run, "status.json")) : undefined;
                // Keep the readable owner visible while individual proof stages
                // yield. The fresh collection veto remains independent of this
                // cached preparation and rechecks the exact current run tree.
                const actorId = record?.actorId;
                index(entry.name, actorId);
                const pid = record?.transport === "process" && typeof record.sessionId === "string" && /^\d+$/.test(record.sessionId)
                  ? Number(record.sessionId) : undefined;
                this.#retentionSliceHint = { id: entry.name, actorId };
                prepared = { identity, actorId,
                  held: !(pid !== undefined && !processAlive(pid) &&
                    (yield* proof(() => boundedRunTree(run, expired))) &&
                    (yield* proof(() => !runTreeExitVeto(run, 0, expired, true))) &&
                    (yield* proof(() => isSettledTerminalRun(run, expired)))) };
                this.#retentionSliceHint = undefined;
                if (!incomplete) this.#retentionWatermark.set(entry.name, prepared);
                index(entry.name, prepared.actorId);
                if (prepared.held) protect(typeof prepared.actorId === "string" && /^[A-Za-z0-9_-]+$/.test(prepared.actorId) ? entry.name : "*", prepared.actorId);
                yield;
                continue;
              }
              // Index/protect each identity once per factory, not on catch-up
              // passes; otherwise a delta inflates the actor overflow fence.
            }
          }
          if (expired()) yield;
        }
      } catch { protect("*"); return; }
      finally { try { directory?.closeSync(); } catch { protect("*"); } }
      // Rebuild actor hints and protective refs from the persistent watermark.
      // Bound this phase too; no cached entry ever authorizes collection.
      for (const [id, prepared] of this.#retentionWatermark) {
        index(id, prepared.actorId);
        if (prepared.held) protect(typeof prepared.actorId === "string" && /^[A-Za-z0-9_-]+$/.test(prepared.actorId) ? id : "*", prepared.actorId);
        if (expired()) yield;
      }
      // A native cursor may miss additions behind its slot, including changes
      // during the suspended hint phase. Re-open for new identities only.
    } while (generation !== RetentionReferenceScan.directoryGeneration(this.#runRoot));
  }

  runDirectory(id: string): string | undefined {
    return this.#runs.get(id)?.runDirectory;
  }

  /** Discharge actor-log custody only after the owning archive succeeded. */
  async commitActorArchive(runId: string, actorId: string, sessionFile: string): Promise<void> {
    const directory = this.actorArchiveSources(actorId, sessionFile).get(runId);
    if (!directory) return;
    // A replacement cannot discharge durable stop custody from primary death alone.
    if (!this.#runs.has(runId) && readDurableRunStopIntent(directory) !== undefined &&
        !readActorWorkerStopProof(directory, runId, actorId, sessionFile)) {
      throw new Error(`Actor run ${runId} native proof transfer pending; source retained`);
    }
    fs.rmSync(path.join(directory, ACTOR_RUN_ARCHIVE_PENDING_FILE));
    syncDirectoryChain(directory);
    // A restarted owner has no live handle, but the saved native exit and all
    // other archive fences still govern collection of this exact source.
    if (!this.#runs.has(runId) && !this.config.retainRuns && !runTreeExitVeto(directory, 0, undefined, true)) await this.#removeRunTree(directory, runId);
  }

  // A committed move ends canonical-path ownership, even if its receipt update
  // or the second root's custody fails. Retries must never capture a replacement.
  readonly #cleanupRunCustody = new Map<string, { temporary: string | undefined; runRetained: boolean; temporaryRetained: boolean; run?: CleanupRootCustody; temporaryRoot?: CleanupRootCustody }>();

  readonly #cleanupDeferred = new Map<string, CleanupCustodyDeferredStatus>();
  // Resident trace finalization is part of cleanup, not permission to forget
  // the manager's authenticated result/notification custody on partial failure.
  readonly #cleanupFinalizationPending = new Set<string>();

  async #finalizeCleanup(id: string, beforeConsume?: () => void | Promise<void>): Promise<void> {
    if (!beforeConsume) {
      if (this.#cleanupFinalizationPending.has(id)) throw new Error(`Cannot clean up agent ${id}: trace finalization is pending`);
      return;
    }
    this.#cleanupFinalizationPending.add(id);
    try { await beforeConsume(); }
    catch (error) { this.#recordCleanupFailure(id, error); throw error; }
    this.#cleanupFinalizationPending.delete(id);
  }

  #recordCleanupFailure(id: string, error: unknown): void {
    if (error instanceof Error && "code" in error && error.code === "CLEANUP_CUSTODY_DEFERRED" && "cleanupStatus" in error) {
      this.#cleanupDeferred.set(id, structuredClone(error.cleanupStatus as CleanupCustodyDeferredStatus));
      this.#invalidateUiList();
    }
  }

  #withCleanupStatus<T extends { warnings?: string[] }>(id: string, record: T): T {
    const cleanupStatus = this.#cleanupDeferred.get(id);
    if (!cleanupStatus) return record;
    return { ...record, cleanupStatus: structuredClone(cleanupStatus), warnings: [...(record.warnings ?? []),
      `Cleanup deferred (${cleanupStatus.state}); original retained at ${cleanupStatus.source}; receipt: ${cleanupStatus.receipt}`] };
  }

  async #cleanupWorktree(id: string, deleteBranch: boolean): Promise<boolean> {
    try { return await this.#worktrees.cleanup(id, deleteBranch); }
    catch (error) { this.#recordCleanupFailure(id, error); throw error; }
  }

  /** Only custody returned to this manager can redirect original-tree proofs. */
  #ownedRunDirectory(managed: ManagedAgent): string {
    return this.#cleanupRunCustody.get(managed.runDirectory)?.run?.destination ?? managed.runDirectory;
  }

  #ownedResultFile(managed: ManagedAgent): string | undefined {
    const expected = path.join(managed.runDirectory, MANAGER_RESULT_FILE);
    // Keep the caller-pointer boundary: custody cannot bless a substituted pointer.
    if (!managed.settledResultFile || path.resolve(managed.settledResultFile) !== path.resolve(expected)) return undefined;
    return path.join(this.#ownedRunDirectory(managed), MANAGER_RESULT_FILE);
  }

  /** Retain the whole run and its owned, recorded private TMPDIR without deleting either. */
  async #removeRunTree(runDirectory: string, id: string, known?: string, batch?: PreparedCleanupContainers): Promise<void> {
    let custody = this.#cleanupRunCustody.get(runDirectory);
    if (!custody) {
      custody = { temporary: recordedShortTmpdir(runDirectory, id, known), runRetained: false, temporaryRetained: false };
      this.#cleanupRunCustody.set(runDirectory, custody);
    }
    const archive = `${this.#runRoot}.trace-archive`;
    if (!custody.runRetained) {
      try {
        const moved = retainCleanupRoot(runDirectory, archive, id, "agent cleanup run directory", batch);
        if (moved) custody.run = moved;
        custody.runRetained = true;
        if (custody.run && this.#cleanupDeferred.get(id)?.source === runDirectory) this.#cleanupDeferred.delete(id);
      } catch (error) {
        this.#recordCleanupFailure(id, error);
        if (error instanceof Error && "retainedRoot" in error) {
          custody.run = error.retainedRoot as CleanupRootCustody;
          custody.runRetained = true;
          // Committed rename is not an original-retained-in-place copy, even
          // when publishing the moved receipt fails after a prior copy refusal.
          if (this.#cleanupDeferred.get(id)?.source === runDirectory) this.#cleanupDeferred.delete(id);
        }
        throw error;
      }
    }
    if (!custody.temporaryRetained) {
      try {
        if (custody.temporary && ownedShortTmpdir(custody.temporary)) {
          const moved = retainCleanupRoot(custody.temporary, archive, id, "agent cleanup private TMPDIR", batch);
          if (moved) custody.temporaryRoot = moved;
          if (custody.temporaryRoot && this.#cleanupDeferred.get(id)?.source === custody.temporary) this.#cleanupDeferred.delete(id);
        }
        custody.temporaryRetained = true;
      } catch (error) {
        this.#recordCleanupFailure(id, error);
        if (error instanceof Error && "retainedRoot" in error) {
          custody.temporaryRoot = error.retainedRoot as CleanupRootCustody;
          custody.temporaryRetained = true;
          if (this.#cleanupDeferred.get(id)?.source === custody.temporary) this.#cleanupDeferred.delete(id);
        }
        throw error;
      }
    }
    this.#cleanupDeferred.delete(id);
  }

  /**
   * pi-fabric#1554 P2-4 (smarty-dev#15878): no private short TMPDIR fits the fleet bash guard, so this child launches on
   * its run directory's tmp, as before this fix, where the guard will likely block its Bash. Never a refusal (no
   * lockout), but loud: one named warning event per run in its events.jsonl, and the manager's operator alarm, as for
   * held permits (the stderr diagnostics line plus onAdmissionAlarm, which Main publishes to its owner as a
   * fabric.alarm.agent-admission event), at most once per caller TMPDIR per 6 h. A failure to warn never blocks the launch.
   */
  #shortTmpdirUnavailable(logFile: string, id: string, runner: string, source: ShortTmpdirSource | undefined, sourceError: unknown): string {
    const fallbackTmpdir = path.join(this.#runRoot, id, "tmp");
    const advisory = (reason: string) => `tmpdir: short private TMPDIR unavailable (${reason}); child launched with run-local TMPDIR ${fallbackTmpdir}; the fleet guard may prevent Bash use`;
    try {
      const budgetBytes = source?.budgetBytes ?? BASH_GUARD_TMPDIR_BYTES;
      let candidates: { directory: string; bytes: number; fits: boolean }[] = [];
      try { if (source) candidates = shortTmpdirCandidates(id, source); } catch { /* reported as no candidate */ }
      const root = source?.tmpdir ?? "the caller's TMPDIR";
      const reason = !source ? `its TMPDIR source failed: ${sourceError instanceof Error ? sourceError.message : String(sourceError)}`
        : candidates.length === 0 ? "no candidate root"
        : candidates.some(candidate => candidate.fits) ? "the candidate that fits is not under a private directory of ours, or could not be created"
        : `the shortest candidate needs ${Math.min(...candidates.map(candidate => candidate.bytes))} bytes for the guard's p.XXXXXX, over its ${budgetBytes}`;
      const warning = advisory("no suitable private candidate");
      const message = `FABRIC_SHORT_TMPDIR_UNAVAILABLE: run ${id}: no private short TMPDIR under ${root} fits the fleet bash guard (${reason}); ` +
        "it launched on its run directory's tmp, where the guard is likely to block its Bash (smarty-dev#15878)";
      const now = Date.now();
      fs.appendFileSync(logFile, JSON.stringify({ type: "tmpdir.short_unavailable", level: "warning", code: "FABRIC_SHORT_TMPDIR_UNAVAILABLE",
        ts: now, id, runner, budgetBytes, candidates, warning: message }) + "\n", { mode: 0o600 });
      const last = this.#shortTmpdirAlarmAt.get(root);
      if (last !== undefined && now - last < ADMISSION_REALARM_MS) return warning;
      this.#shortTmpdirAlarmAt.set(root, now);
      diagnostics.warn("src/agents/manager.ts", `[pi-fabric] ${message}`);
      const alarm: AgentAdmissionAlarm = { kind: "short-tmpdir-unavailable", runId: id, heldPermits: this.heldPermits(),
        maxConcurrent: this.config.maxConcurrent, at: now, message };
      try { this.#onAdmissionAlarm?.(structuredClone(alarm)); } catch { /* the stderr line stands */ }
      return warning;
    } catch { /* warning only: the launch proceeds on its old TMPDIR */ }
    return advisory("diagnostic failed");
  }
  /** Observe one candidate under this host's run root; archive custody still rechecks it. */
  actorArchiveSource(actorId: string, sessionFile: string, runId: string): string | undefined {
    if (!ownedStat(this.#runRoot)?.isDirectory()) return undefined;
    return this.#actorArchiveSource(actorId, sessionFile, runId);
  }

  #actorArchiveSource(actorId: string, sessionFile: string, runId: string): string | undefined {
    if (!/^[a-f0-9]{32}$/.test(runId)) return undefined;
    const directory = path.join(this.#runRoot, runId);
    const file = path.join(directory, ACTOR_RUN_ARCHIVE_PENDING_FILE);
    if (!ownedStat(directory)?.isDirectory() || !ownedStat(file)?.isFile()) return undefined;
    try {
      if (fs.statSync(file).size > 4096) return undefined;
      const marker = JSON.parse(fs.readFileSync(file, "utf8"));
      if (marker.format === 1 && marker.runId === runId && marker.actorId === actorId && marker.sessionFile === sessionFile) return directory;
    } catch { /* Unreadable custody stays a collection veto, never authority. */ }
    return undefined;
  }

  /** Recover only this actor's fenced sources under the configured host run root. */
  actorArchiveSources(actorId: string, sessionFile: string): Map<string, string> {
    const sources = new Map<string, string>();
    if (!ownedStat(this.#runRoot)?.isDirectory()) return sources;
    for (const runId of fs.readdirSync(this.#runRoot)) {
      const directory = this.#actorArchiveSource(actorId, sessionFile, runId);
      if (directory) sources.set(runId, directory);
    }
    return sources;
  }

  worktreeGitRoot(id: string): string | undefined {
    return this.#worktrees.get(id)?.gitRoot;
  }

  async claudeModels(refresh = false): Promise<ClaudeModelInfo[]> {
    const now = Date.now();
    if (!refresh && this.#claudeModelsCache && now - this.#claudeModelsCache.at < 60_000) {
      return structuredClone(this.#claudeModelsCache.value);
    }
    const value = await discoverClaudeModels(this.#claudeBinary, this.cwd);
    this.#claudeModelsCache = { at: now, value };
    return structuredClone(value);
  }

  /** Runs a previous runtime stopped; keep exact outcomes on disk, not in the index. */
  restorePreviousRuns(results: AgentRunResult[]): void {
    for (const result of results) {
      if (this.#runs.has(result.id)) continue;
      // Session-carried results may outlive their original temporary run root.
      // Validate the path component before creating a new private disk backing.
      if (!/^[A-Za-z0-9_-]{1,256}$/.test(result.id)) throw new Error("Invalid restored Fabric agent id");
      const directory = path.join(this.#runRoot, result.id);
      mkdirPrivate(directory, this.#trustRoot());
      const statusFile = path.join(directory, "status.json");
      // Publish BEFORE dropping any full in-memory result. A failed save throws,
      // leaving the old index/result intact and the caller's archive unconsumed.
      // Republish the exact archive, including absent attribution on legacy runs.
      writeJsonAtomic(statusFile, result, { space: 2, durable: true });
      // A restored archive is a new publication, not a replacement for any
      // original or restored generation still authenticated by another manager.
      const resultFile = path.join(directory, `manager-restored-result-${randomUUID()}.json`);
      const fingerprint = writePrivateJsonAtomic(resultFile, result);
      this.#rememberPreviousRun(result, resultFile, fingerprint);
    }
  }

  #rememberPreviousRun(result: AgentRunResult, resultFile: string, fingerprint: PrivateFileFingerprint): void {
    const summary: PreviousRunSummary = {
      id: detachedPreview(result.id, result.id.length),
      name: uiText(result.name, MAX_NAME_LENGTH),
      status: result.status,
      runner: result.runner,
      ...(result.actorId ? { actorId: uiText(result.actorId, MAX_UI_TEXT_CHARS) } : {}),
      ...(result.finalAnswerReceipt ? { finalAnswerReceipt: {
        id: detachedPreview(result.finalAnswerReceipt.id, result.finalAnswerReceipt.id.length),
        recordedAt: result.finalAnswerReceipt.recordedAt,
      } } : {}),
      ...(result.error !== undefined ? { error: uiText(result.error, MAX_UI_ERROR_CHARS) } : {}),
    };
    this.#dropPreviousRun(result.id);
    // The result stays on disk; only this bounded summary, path and fixed proof
    // remain indexed in memory. Do not charge the retained result payload to heap.
    const bytes = uiPayloadBytes(summary) + resultFile.length * 2 + PRIVATE_FILE_FINGERPRINT_BYTES;
    this.#previousRuns.set(summary.id, { summary, resultFile, fingerprint, bytes });
    this.#previousRunBytes += bytes;
    while (this.#previousRuns.size > MAX_RETAINED_RUN_HANDLES || this.#previousRunBytes > MAX_PREVIOUS_RUN_BYTES) {
      this.#forgetRunMetadata(this.#previousRuns.keys().next().value!);
    }
  }

  #dropPreviousRun(id: string): void {
    const previous = this.#previousRuns.get(id);
    if (!previous) return;
    this.#previousRunBytes -= previous.bytes;
    this.#previousRuns.delete(id);
  }

  #forgetRunMetadata(id: string): void {
    this.#dropPreviousRun(id);
    if (this.#runs.has(id) || this.#queued.has(id)) return;
    this.#cleanupRunCustody.delete(path.join(this.#runRoot, id));
    this.#cleanupDeferred.delete(id);
    if (!this.#foregroundPrepared.has(id) || this.#foregroundDelivered.has(id)) {
      this.#foregroundPrepared.delete(id);
      this.#foregroundDelivered.delete(id);
    }
    for (const messageId of this.#followUps.get(id)?.keys() ?? []) this.#clearFollowUpTimer(messageId);
    this.#followUps.delete(id);
  }

  #hasPreviousRun(id: string): boolean {
    return !this.#runs.has(id) && this.#previousRuns.has(id);
  }

  /** Running (not settled) task agents: what a reload or shutdown would stop. */
  runningCount(): number {
    return [...this.#runs.values()].filter((managed) => !managed.settled).length +
      [...this.#queued.values()].filter((queued) => !queued.terminal).length;
  }

  /**
   * smarty-dev#8935: a restored actor activation whose earlier run completed, but was left "execution exit
   * unconfirmed" by the pre-pi-fabric#849 ENODEV scope observation, gets that run's saved answer instead of a rerun.
   * The run root is scanned once per manager; each run settles at most once (settleEnodevRun).
   */
  // pi-fabric#912 round 3: the shortcut runs only for an authorized, unaborted request (the same gate spawn applies;
  // otherwise spawn refuses it and the marker is untouched), and it settles nothing: the actor commits after it
  // delivered the answer (commitEnodevRecovery). An uncommitted recovery keeps the marker and the answer.
  #recoverEnodevRun(request: AgentRunRequest, signal?: AbortSignal, authorize?: () => boolean): AgentRunResult | undefined {
    if (!request.actorId || !request.activationId) return undefined;
    // The receipt is Linux ENODEV evidence, but replay needs no Linux APIs:
    // peekEnodevRun still requires a provably dead worker on every platform.
    if (signal?.aborted || (authorize && !authorize())) return undefined;
    this.#enodevRuns ??= enodevUnresolvedRuns(this.#runRoot);
    for (const directory of this.#enodevRuns) {
      const result = peekEnodevRun(directory, request.actorId, request.activationId);
      if (!result) continue;
      if (result.status === "stopped" || result.status === "timed_out") {
        const settled = settleEnodevRun(directory, request.actorId, request.activationId);
        if (settled) {
          this.#enodevSettledHere.add(result.id);
          this.#enodevRuns = this.#enodevRuns.filter(other => other !== directory);
          const resultFile = path.join(directory, MANAGER_RESULT_FILE);
          const fingerprint = writePrivateJsonAtomic(resultFile, settled);
          this.#rememberPreviousRun(settled, resultFile, fingerprint);
          this.#retentionRevision++;
        }
        return settled ?? result;
      }
      this.#enodevCommits.set(result.id, { directory, actorId: request.actorId, activationId: request.activationId });
      // A receipt means a delivery may already have happened (a crash before the queue ack): replay it idempotently.
      const replay = enodevDelivered(directory, result.id, request.activationId);
      return { ...result, enodevRecovered: true, ...(replay ? { enodevReplay: true } : {}) };
    }
    return undefined;
  }

  /** The actor delivered a recovered answer: its durable receipt, written before the actor acks its queue. */
  noteEnodevDelivered(runId: string): boolean {
    const pending = this.#enodevCommits.get(runId);
    if (!pending) return false;
    noteEnodevDelivered(pending.directory, runId, pending.activationId);
    return true;
  }

  /** The actor acked the delivered activation in its queue: settle its run (terminal record, archive, marker last). */
  commitEnodevRecovery(runId: string): boolean {
    const pending = this.#enodevCommits.get(runId);
    if (!pending) return false;
    const recovered = peekEnodevRun(pending.directory, pending.actorId, pending.activationId);
    if (!recovered) return false;
    // Keep the original recovery authority and obligation until both publication
    // and its bounded authenticated index exist. Disk-only results are never adopted.
    const result = { ...recovered, enodevDelivered: true };
    const resultFile = path.join(pending.directory, MANAGER_RESULT_FILE);
    const fingerprint = writePrivateJsonAtomic(resultFile, result);
    this.#rememberPreviousRun(result, resultFile, fingerprint);
    // Pin peek's finishedAt and truncated receipt in the secondary status record
    // so settle's later observation cannot select a different terminal timestamp. A prior
    // attempt's status remains raw evidence if its supersede rename failed in this manager.
    if (!this.#runs.get(runId)?.statusTraceRenameFailed) {
      writeJsonAtomic(path.join(pending.directory, "status.json"), result, { durable: true });
    }
    if (!settleEnodevRun(pending.directory, pending.actorId, pending.activationId)) return false;
    this.#enodevSettledHere.add(runId);
    this.#enodevCommits.delete(runId);
    this.#enodevRuns = (this.#enodevRuns ?? []).filter(other => other !== pending.directory);
    this.#retentionRevision++;
    this.#releaseProvenGone(); // smarty-dev#9855: same step as the settle
    return true;
  }

  /**
   * smarty-dev#8935: an ENODEV-unconfirmed run of `actorId` whose activation is not in `pending` (the actor's
   * restored queue) will never be claimed by a run request: settle it as lost once its worker is proven gone, so
   * retention can collect it. One log line per run.
   */
  settleLostEnodevRuns(actorId: string, pending: ReadonlySet<string>): void {
    if (process.platform !== "linux") return;
    this.#enodevRuns ??= enodevUnresolvedRuns(this.#runRoot);
    for (const directory of this.#enodevRuns) {
      const activationId = settleLostEnodevRun(directory, actorId, pending);
      if (activationId === undefined) continue;
      this.#enodevSettledHere.add(path.basename(directory));
      this.#enodevRuns = this.#enodevRuns.filter(other => other !== directory);
      this.#retentionRevision++;
      if (enodevDelivered(directory, path.basename(directory), activationId)) {
        diagnostics.warn("src/agents/manager.ts", `[pi-fabric] actor ${actorId}: run ${path.basename(directory)} settled as delivered: its activation ` +
          `${activationId} was delivered and acknowledged before a restart (ENODEV, smarty-dev#8935)`);
        continue;
      }
      diagnostics.warn("src/agents/manager.ts", `[pi-fabric] actor ${actorId}: run ${path.basename(directory)} settled as lost: its activation ${activationId} ` +
        "is no longer pending and its worker exit was unconfirmed (ENODEV, smarty-dev#8935)");
    }
    this.#releaseProvenGone(); // smarty-dev#9855: a run this settle proved gone frees its held permit in the same step
  }

  /** pi-fabric#912: counts consecutive starts whose queue state for `actorId` was unknown in its ENODEV markers. */
  countUnknownEnodevStarts(actorId: string, unknown: boolean): { starts: number; alarm: boolean } {
    if (process.platform !== "linux") return { starts: 0, alarm: false };
    this.#enodevRuns ??= enodevUnresolvedRuns(this.#runRoot);
    return countUnknownEnodevStarts(this.#enodevRuns, actorId, unknown);
  }

  #previousRun(id: string): AgentRunResult | undefined {
    const previous = this.#runs.has(id) ? undefined : this.#previousRuns.get(id);
    if (!previous) return undefined;
    const record = readAuthenticatedRecord(previous.resultFile, previous.resultFile, previous.fingerprint);
    if (!record || record.id !== id || !terminalStatuses.has(record.status)) {
      throw Object.assign(new Error(`Fabric agent ${id} has no saved terminal result at ${previous.resultFile}; result unavailable or unauthenticated (authentication/integrity failure)`),
        { code: "FABRIC_MISSING_RESULT" as const });
    }
    return record as AgentRunResult;
  }

  async stop(id: string, options: { consume?: boolean; caller?: AgentRunStopCaller } = {}): Promise<AgentRunResult> {
    return this.#stop(id, options.consume !== false, true, options.caller ?? this.#stopIntentCaller("agents.stop"));
  }

  /** Attribute a stop initiated by the actor host before its abort signal can race settlement. */
  recordStopIntent(id: string, caller: AgentRunStopCaller): boolean {
    const managed = this.#runs.get(id);
    if (!managed || managed.settled) return false;
    this.#persistStopIntent(managed, STOP_REASON_BY_PATH[caller.path], true, caller);
    return true;
  }

  #stopIntentCaller(path: AgentRunStopPath): AgentRunStopCaller {
    const caller = this.#spawner ?? { kind: "main" as const, id: this.#identityId ?? this.#mainAgentId ?? "unknown" };
    return { by: { kind: caller.kind, id: caller.id }, path };
  }

  /** A pending replacement has NO proven identity, even when the old attempt's pid is known. */
  #persistStopIntent(
    managed: ManagedAgent,
    reason: AgentRunStopIntent["reason"],
    attemptKnown = !managed.relaunchPending,
    caller?: AgentRunStopCaller,
  ): void {
    const recoveryRecord: Record<string, unknown> = { ...omitRetainedTasks(failedRecord(managed, "stopped", "Agent stopped")), status: "running" };
    delete recoveryRecord.sessionId;
    delete recoveryRecord.processStartTime;
    delete recoveryRecord.finishedAt;
    delete recoveryRecord.error;
    if (attemptKnown && managed.ownProcess) {
      recoveryRecord.sessionId = String(managed.ownProcess.pid);
      if (managed.ownProcess.started !== undefined) recoveryRecord.processStartTime = managed.ownProcess.started;
    }
    persistRunStopIntent(managed.runDirectory, reason, recoveryRecord, caller);
  }

  /** Lifecycle stops join execution custody without creating operator intent. */
  async #stop(id: string, consumeSettled: boolean, defaultToAgentStop = true, caller?: AgentRunStopCaller): Promise<AgentRunResult> {
    const queued = this.#queued.get(id);
    if (queued) {
      queued.background = false;
      queued.abort.abort();
      await queued.pending;
      // Admission may have promoted this queued receipt while stop was joining
      // launch. Join its installed execution fence, not a terminal queue fallback.
      if (this.#runs.has(id)) return this.#stop(id, consumeSettled, defaultToAgentStop, caller);
      if (queued.cleanupPending) throw new Error(`Agent ${id} execution exit unconfirmed; custody retained: ${queued.cleanupPending}`);
      return queued.result;
    }
    const previous = this.#previousRun(id);
    if (previous) return previous;
    const managed = this.#requireRun(id);
    // Preserve a loss proven before stop; an intentional stop is not itself loss proof.
    const goneBeforeStop = this.#actorWorkerGone(managed);
    if (goneBeforeStop && !managed.stopRequested) managed.workerGoneBeforeStop = managed.transport;
    // Write attribution and exact attempt custody before touching the transport.
    const stopCaller = caller ?? (defaultToAgentStop ? this.#stopIntentCaller("agents.stop") : undefined);
    if (!managed.settled && stopCaller) {
      const reason = STOP_REASON_BY_PATH[stopCaller.path];
      this.#persistStopIntent(managed, reason, true, stopCaller);
      if (reason === "explicit") managed.explicitStopRequested = true;
    }
    managed.stopRequested = true;
    // Stop retracts notices; guest publication still uses its deferred receipt.
    managed.background = false;
    // A retry may already be launching its replacement. The previous attempt's
    // exit cannot settle/release this run while that new execution is in flight.
    await managed.relaunchPending;
    const existing = readRecord(managed.statusFile);
    // A stop cannot race past the immutable answer fence and destroy the native
    // frame before its associated validated status/refusal journal is published.
    if (this.#observeFinalAnswer(managed)) await managed.finalAnswerCompletion;
    // Even a settled/terminal run may still own a detached execution group.
    // Only an exact native deadline receipt permits logical completion with
    // retained debt. Platform or process kind alone is never such a receipt.
    // Exit observation does not discharge an explicit stop/close hook. Its
    // captured helper/native join remains mandatory even after natural exit.
    try {
      if (managed.transport.kind === "process" && managed.executionExited &&
          (managed.processStop || (!managed.launchCancelled && managed.transport.lostContact?.() === undefined))) await this.#stopManagedTransport(managed);
      await this.#drainExecution(managed);
      // Passive exit proof during the drain can race the monitor's exact stop
      // retry. Join that hook before publishing, even if execution already exited.
      // A cancelled launch's bounded drain already attempted stop and checked
      // this exact handle's exit. A rejected request followed
      // by proven exit must not become a worker failure by issuing it again.
      // Still join any captured stop obligation; native/tree debt cannot pass
      // the drain's exit proof merely because the launch was cancelled.
      if (managed.transport.kind === "process" && managed.executionExited &&
          (!managed.launchCancelled || managed.processStop)) {
        try { await this.#stopManagedTransport(managed); }
        catch (error) {
          // Execution proof cannot turn a repeatedly failed explicit hook into
          // success. Publish failure with its custody mark, not a rejected stop.
          this.#settle(managed, {
            ...(readRecord(managed.statusFile) ?? managed.latestRecord ?? failedRecord(managed, "failed", String(error))),
            status: "failed", error: String(error),
          });
        }
      }
    } catch (error) {
      // A failed explicit drain still owns the terminal publication. The
      // monitor may already have yielded to this stop's exact native join.
      const failure = new Error(`Agent ${id} execution exit unconfirmed; custody retained: ${error instanceof Error ? error.message : String(error)}`);
      // Publish only once the monitor yielded. While it still observes the
      // live worker, a transient stop failure is retryable custody: settling
      // here would freeze CUSTODY_UNCONFIRMED before the exact exit retry.
      if (!managed.launchCancelled && managed.monitorYieldedToStop) this.#settle(managed, {
        ...(readRecord(managed.statusFile) ?? managed.latestRecord ?? failedRecord(managed, "failed", failure.message)),
        status: "failed", error: failure.message,
      });
      else managed.stopDrainFailure = failure.message;
      // Preserve the owned cgroup's typed PID failure after recording custody,
      // just as #drainExecution does; generic drain failures keep the wrapper.
      const nativeFailure = (error as { name?: unknown } | null)?.name === "TaskCgroupStopUnconfirmedError";
      this.#failCancelledObservation(managed, nativeFailure ? error : failure);
      if (nativeFailure) throw error;
      throw failure;
    }
    if (managed.settled) {
      const settled = readRecord(managed.statusFile);
      const stopIntent = readRunStopIntent(managed.runDirectory);
      if (settled && terminalStatuses.has(settled.status) && stopIntent && !managed.statusTraceRenameFailed) {
        writeJsonAtomic(managed.statusFile, { ...settled, stopIntent }, { space: 2, durable: true });
        if (managed.executionExited) clearRunStopIntent(managed.runDirectory);
      }
      this.#persistActorWorkerStopProof(managed);
      return consumeSettled ? this.wait(id) : this.#settledResult(managed);
    }
    managed.background = false;
    const terminal = readRecord(managed.statusFile);
    if (goneBeforeStop && await this.#settleGoneActorWorker(managed, terminal ?? existing) && managed.settled) {
      return consumeSettled ? this.wait(id) : this.#settledResult(managed);
    }
    // A force-killed worker (notably on Windows) may leave only running status.
    // Its session telemetry can be newer than the monitor's last poll. Preserve
    // that snapshot, or the pre-stop one if stopping removed the status file,
    // before synthesizing a terminal result.
    const observed = terminal ?? existing;
    if (observed) {
      managed.latestRecord = compactUiRecord(observed);
      if (observed.runnerSessionId) managed.runnerSessionId = observed.runnerSessionId;
    }
    // Stop intent and tree custody are separate: uncertainty keeps the worker's
    // files and native admission fenced, but does not turn an explicit stop into
    // a worker failure. Preserve a genuine terminal result when one exists.
    const record =
      terminal && terminalStatuses.has(terminal.status)
        ? (this.#withTransportMetadata(terminal, managed) as AgentRunResult)
        : this.#withTransportMetadata(failedRecord(managed, "stopped", "Agent stopped"), managed) as AgentRunResult;
    const stopIntent = readRunStopIntent(managed.runDirectory);
    if (stopIntent) record.stopIntent = stopIntent;
    // Re-publish even a worker terminal answer durably before discharging intent, unless the prior raw trace is fenced.
    if (!managed.statusTraceRenameFailed) {
      writeJsonAtomic(managed.statusFile, record, { space: 2, durable: true });
      if (managed.executionExited) clearRunStopIntent(managed.runDirectory);
    }
    await this.#captureWorktree(managed);
    this.#settle(managed, record);
    if (!managed.settled) throw new Error(`Agent ${id} execution exit unconfirmed; custody retained`);
    return this.#settledResult(managed);
  }

  async cleanup(id: string, deleteBranch = false, beforeConsume?: () => void | Promise<void>): Promise<{ cleaned: boolean }> {
    const queued = this.#queued.get(id);
    if (queued) {
      if (!queued.terminal) throw new Error("Cannot clean up a queued agent");
      const runDirectory = path.join(this.#runRoot, id);
      const ownedRunDirectory = this.#cleanupRunCustody.get(runDirectory)?.run?.destination ?? runDirectory;
      if (queued.cleanupPending || hasUnresolvedWorker(ownedRunDirectory)) {
        throw new Error(`Cannot clean up agent ${id}: Fabric lost track of its worker; check ${runDirectory} before removing its files`);
      }
      if (!this.#saveQueuedRouteOutcome(queued)) throw new Error(`Cannot clean up agent ${id}: ${queued.routeSaveFailure}`);
      const exitVeto = runTreeExitVeto(ownedRunDirectory);
      if (exitVeto) throw new Error(`Cannot clean up agent ${id}: ${exitVeto}`);
      const cleaned = await this.#cleanupWorktree(id, deleteBranch);
      if (!this.config.retainRuns) await this.#removeRunTree(runDirectory, id);
      await this.#finalizeCleanup(id, beforeConsume);
      this.#onResultConsumed?.(id);
      this.#queued.delete(id);
      this.#forgetRunMetadata(id);
      this.#invalidateUiList();
      // The queued handle was released even when its run files are retained.
      return { cleaned: true };
    }
    const managed = this.#requireRun(id);
    if (!managed.settled) throw new Error("Cannot clean up a running agent");
    // Receipt-bound drains own teardown during EOF grace, before stop starts.
    // Reject that existing obligation instead of joining a held native close.
    if (managed.processStopPending || (managed.finalAnswer && managed.executionDrain)) {
      throw new Error(`Cannot clean up agent ${id}: process teardown is pending`);
    }
    // A normal Windows terminal result can precede captured native close.
    // Join its existing bounded obligation instead of rejecting that ordering.
    if (managed.actorId && managed.nativeReleasePending) await managed.nativeReleasePending;
    if (managed.processStopPending || (managed.actorId && managed.nativeReleasePending)) {
      throw new Error(`Cannot clean up agent ${id}: process teardown is pending`);
    }
    // Retry transient custody without erasing immutable transport uncertainty.
    await this.#drainExecution(managed).catch(() => undefined);
    if (managed.lostContact || hasUnresolvedWorker(this.#ownedRunDirectory(managed))) {
      throw new Error(
        `Cannot clean up agent ${id}: Fabric lost track of its worker (${managed.lostContact ?? "see its run directory"}), ` +
        `a running agent may still use ${managed.runDirectory}. Check the worker, then remove its files by hand.`,
      );
    }
    if (managed.settlementSaveFailure && !this.#saveSettledResult(managed, managed.settlementSaveFailure.result)) {
      throw new Error(`Cannot clean up agent ${id}: ${managed.settlementSaveFailure.warning}`);
    }
    const exitVeto = runTreeExitVeto(this.#ownedRunDirectory(managed), 0, undefined, true);
    if (exitVeto) throw new Error(`Cannot clean up agent ${id}: ${exitVeto}`);
    if (!this.#canCollect(managed)) {
      throw new Error(`Cannot clean up agent ${id}: ${uncheckedExternalExit(managed.transport) ? "external transport has no checked worker exit receipt" : managed.settlementSaveFailure?.warning ?? "terminal result is not durably preserved"}`);
    }
    const cleaned = await this.#cleanupWorktree(id, deleteBranch);
    if (!this.config.retainRuns) {
      await this.#removeRunTree(managed.runDirectory, id, managed.temporaryDirectory);
    }
    await this.#finalizeCleanup(id, beforeConsume);
    this.markForeground(id);
    this.#runs.delete(id);
    this.#forgetRunMetadata(id);
    this.#pruneRetainedUiRecords();
    this.#invalidateUiList();
    // Successful cleanup releases custody; retained run files are not a failure.
    return { cleaned: true };
  }

  readLog(id: string, opts: { lines?: number; before?: number; beforeGeneration?: string } = {}): FabricAgentLog {
    const managed = this.#requireRun(id);
    const runDirectory = this.#ownedRunDirectory(managed);
    const logFile = path.join(runDirectory, "events.jsonl");
    const lines = Math.max(1, Math.min(opts.lines ?? 200, 5000));
    const page = readJsonlPage(logFile, lines, opts.before, undefined, opts.beforeGeneration);
    const statusRecord = this.#readResult(managed);
    return {
      id,
      runDirectory,
      logFile,
      events: page.lines,
      hasMore: page.hasMore,
      ...(page.before !== undefined ? { before: page.before } : {}),
      ...(page.generation !== undefined ? { generation: page.generation } : {}),
      ...(statusRecord ? { status: { ...statusRecord, cwd: managed.cwd } } : {}),
    };
  }

  /** Automatic outputs must use admitted task lineage, never the original mailbox item. */
  outputPrincipal(id: string): FabricPrincipal | undefined {
    return copyFabricPrincipal(this.#runs.get(id)?.outputPrincipal);
  }

  steer(id: string, message: string, data?: unknown, provenance?: FabricTurnProvenance,
    admission?: AgentTaskControlAdmission): AgentSteerResult {
    // Hosted runs take messages through their adapter (upstream runner contract).
    if (this.#runs.get(id)?.hosted) return this.#deliverMessage(id, "steer", message, data);
    this.#requireSteerable(id);
    return this.#appendSteer(id, { type: "steer", message, data, provenance }, admission);
  }

  followUp(id: string, message: string, data?: unknown, provenance?: FabricTurnProvenance,
    options?: { deadlineMs: number }, admission?: AgentTaskControlAdmission): AgentSteerResult {
    if (this.#runs.get(id)?.hosted && !options) return this.#deliverMessage(id, "followUp", message, data);
    this.#requireSteerable(id, "followUp");
    if (!options) return this.#appendSteer(id, { type: "follow_up", message, data, provenance }, admission);
    const managed = this.#requireRun(id);
    if (managed.runner !== "pi") throw new Error("Delivery deadlines require a local Pi task agent");
    if (!Number.isSafeInteger(options.deadlineMs) || options.deadlineMs < 1) throw new Error("deadlineMs must be a positive safe integer");
    const messageId = this.#taskControlMessageId(id, "follow_up", admission) ?? randomUUID();
    let deadlineAt = Date.now() + options.deadlineMs;
    if (!Number.isSafeInteger(deadlineAt)) throw new Error("deadlineMs exceeds the safe timestamp range");
    const file = followUpFile(managed.runDirectory, messageId);
    mkdirPrivate(path.dirname(file), this.#trustRoot());
    if (this.#meshTransport?.transport === "nats") {
      if (admission) {
        // Retrying custody must not extend the originally admitted deadline.
        try {
          const prior = JSON.parse(fs.readFileSync(file, "utf8")) as { messageId?: string; deadlineAt?: number };
          if (prior.messageId !== messageId || !Number.isSafeInteger(prior.deadlineAt)) throw new Error("Invalid task follow-up admission");
          deadlineAt = prior.deadlineAt!;
        } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
      }
      writeTaskCustody(file, JSON.stringify({ messageId, deadlineAt }), false, messageId);
    } else {
      fs.writeFileSync(file, JSON.stringify({ messageId, deadlineAt }), { mode: 0o600 });
    }
    let receipt: AgentSteerResult;
    try { receipt = this.#appendSteer(id, { type: "follow_up", message, data, provenance, followUpId: messageId, deadlineAt }, admission); }
    catch (error) {
      // NATS sync failure may follow worker observation: retain its cancellation
      // and replay fence. File mode keeps the original unlink-on-error path.
      if (this.#meshTransport?.transport !== "nats") fs.unlinkSync(file);
      throw error;
    }
    const entries = this.#followUps.get(id) ?? new Map<string, AgentFollowUpDelivery>();
    const state = receipt.undelivered ? "cancelled"
      : this.#meshTransport?.transport === "nats" ? followUpState(file) : "queued";
    entries.set(messageId, { messageId, deadlineAt, state });
    this.#followUps.set(id, entries);
    if (!receipt.undelivered) {
      if (this.#meshTransport?.transport === "nats") this.#clearFollowUpTimer(messageId);
      if (state !== "delivered" && state !== "cancelled") this.#armFollowUpDeadline(managed, entries.get(messageId)!);
    }
    return { ...receipt, messageId, deadlineAt };
  }

  cancelFollowUp(id: string, messageId: string): AgentFollowUpDelivery {
    const managed = this.#requireRun(id);
    const delivery = this.#followUps.get(id)?.get(messageId);
    if (!delivery) throw new Error(`Unknown follow-up: ${messageId}`);
    delivery.state = settleFollowUp(followUpFile(managed.runDirectory, messageId), "cancelled");
    releaseFollowUpPayload(followUpFile(managed.runDirectory, messageId));
    if (delivery.state === "delivered" || delivery.state === "cancelled") this.#clearFollowUpTimer(messageId);
    return structuredClone(delivery);
  }

  #clearFollowUpTimer(messageId: string): void {
    clearTimeout(this.#followUpTimers.get(messageId));
    this.#followUpTimers.delete(messageId);
  }

  #armFollowUpDeadline(managed: ManagedAgent, delivery: AgentFollowUpDelivery): void {
    // Only message admission starts a timer. Keep it after receiver settlement,
    // but never past sender teardown; long deadlines must not overflow setTimeout.
    const timer = setTimeout(() => {
      this.#followUpTimers.delete(delivery.messageId);
      if (Date.now() < delivery.deadlineAt) this.#armFollowUpDeadline(managed, delivery);
      else this.#checkFollowUps(managed);
    }, Math.max(0, Math.min(delivery.deadlineAt - Date.now(), 2_147_483_647)));
    timer.unref();
    this.#followUpTimers.set(delivery.messageId, timer);
  }

  #checkFollowUps(managed: ManagedAgent, record = readRecord(managed.statusFile)): AgentFollowUpDelivery[] {
    const entries = this.#followUps.get(managed.id);
    if (!entries) return [];
    for (const delivery of entries.values()) {
      delivery.state = followUpState(followUpFile(managed.runDirectory, delivery.messageId));
      if (delivery.state === "delivered" || delivery.state === "cancelled" || delivery.alarm) { this.#clearFollowUpTimer(delivery.messageId); continue; }
      if (Date.now() < delivery.deadlineAt) continue;
      const alarm: AgentFollowUpAlarm = {
        code: "FABRIC_FOLLOW_UP_DEADLINE", messageId: delivery.messageId,
        targetId: managed.id, targetName: managed.name, deadlineAt: delivery.deadlineAt,
        status: record?.status ?? "running",
        ...(record?.currentTool ? { currentTool: record.currentTool, currentToolStartedAt: record.currentToolStartedAt } : {}),
        options: ["wait", "steer", "cancel"],
        message: `Follow-up ${delivery.messageId} to ${managed.name} (${managed.id}) missed its delivery deadline; ` +
          `${record?.currentTool ? `busy in tool ${record.currentTool} since ${new Date(record.currentToolStartedAt ?? record.updatedAt).toISOString()}` : record?.status ?? "running"}. ` +
          `${delivery.state === "settling" ? "Delivery remains uncertain and fenced." : "It remains queued."} Wait, use agents.steer, or agents.cancelFollowUp({ id: '${managed.id}', messageId: '${delivery.messageId}' }).`,
      };
      delivery.alarm = alarm; // Mark before calling observers: one alarm, even under reentrant status.
      this.#clearFollowUpTimer(delivery.messageId);
      try { this.#onFollowUpAlarm?.(structuredClone(alarm)); } catch { /* Status retains the sender alarm. */ }
    }
    return structuredClone([...entries.values()]);
  }

  // Veda children run one headless prompt per invocation; there is no stdin
  // turn channel to steer into. Reject steer/follow-up here so callers learn
  // at call time instead of the command being silently dropped by the worker.
  #requireSteerable(id: string, kind: "steer" | "followUp" = "steer"): void {
    const previous = this.#runs.has(id) ? undefined : this.#previousRuns.get(id)?.summary;
    if (previous?.runner === "pi" && previous.finalAnswerReceipt && !previous.actorId) {
      throw new FabricTargetTerminalError(previous.id, previous.finalAnswerReceipt.id,
        terminalStatuses.has(previous.status) ? previous.status as AgentRunResult["status"] : "final-answer-recorded");
    }
    const managed = this.#requireRun(id);
    this.#observeFinalAnswer(managed);
    if (managed.finalAnswer) throw this.#terminalError(managed);
    if (!managed.runnerAdapter.capabilities[kind]) {
      throw new Error(
        managed.runner === "veda"
          ? "The Veda runner does not support steering or follow-ups: Veda executes one headless prompt per invocation. Start a new run instead."
          : `The ${managed.runnerAdapter.label} runner does not support ${kind === "steer" ? "steering" : "follow-ups"}`,
      );
    }
  }

  // Runners without a turn channel (Veda runs one headless prompt per
  // invocation) reject here so callers learn at call time instead of the
  // command being silently dropped. Hosted runs are delivered by the adapter.
  #deliverMessage(id: string, kind: "steer" | "followUp", message: string, data?: unknown): AgentSteerResult {
    const managed = this.#requireRun(id);
    if (!managed.runnerAdapter.capabilities[kind]) {
      throw new Error(
        managed.runner === "veda"
          ? "The Veda runner does not support steering or follow-ups: Veda executes one headless prompt per invocation. Start a new run instead."
          : `The ${managed.runnerAdapter.label} runner does not support ${kind === "steer" ? "steering" : "follow-ups"}`,
      );
    }
    if (!managed.hosted) {
      return this.#appendSteer(id, { type: kind === "steer" ? "steer" : "follow_up", message, data });
    }
    if (managed.settled || managed.hosted.terminal) {
      throw new Error(`Fabric agent ${id} already finished; steering has no target`);
    }
    return { queued: true, messageId: managed.hosted.deliver(kind, message, data) };
  }

  setSteeringMode(id: string, mode: FabricSteeringMode): AgentSteerResult {
    this.#requireSteerFile(id);
    return this.#appendSteer(id, { type: "set_steering_mode", mode });
  }

  setFollowUpMode(id: string, mode: FabricSteeringMode): AgentSteerResult {
    this.#requireSteerFile(id);
    return this.#appendSteer(id, { type: "set_follow_up_mode", mode });
  }

  #requireSteerFile(id: string): void {
    const managed = this.#requireRun(id);
    if (managed.hosted) {
      throw new Error(`The ${managed.runnerAdapter.label} runner is hosted; it has no queue modes`);
    }
  }

  // Request an advisory compaction of a running Pi-runner child's context.
  // Appended to the same steer.jsonl channel as steer(); the worker queues it
  // until child agent_settled, then correlates Pi's compact response and
  // compaction_end before closing the one-shot RPC channel. Rejected for
  // Claude-runner children — the official Claude Code CLI exposes no compact
  // RPC; a fresh run is the only way to reset a Claude child's context.
  compact(id: string, instructions?: string): AgentSteerResult {
    const managed = this.#requireRun(id);
    if (!managed.runnerAdapter.capabilities.compaction) {
      throw new Error(
        BUILT_IN_RUNNER_IDS.has(managed.runner)
          ? "Fabric agent compaction is only supported for Pi-runner children; Claude Code and Veda sessions cannot be compacted through Fabric."
          : `The ${managed.runnerAdapter.label} runner does not declare the compaction capability`,
      );
    }
    return this.#appendSteer(id, {
      type: "compact",
      ...(typeof instructions === "string" && instructions ? { instructions } : {}),
    });
  }

  #terminalError(managed: ManagedAgent): FabricTargetTerminalError {
    return new FabricTargetTerminalError(managed.id, managed.finalAnswer!.id,
      managed.finalAnswerStatus ?? "final-answer-pending");
  }

  /** Close the receipt-publication race between ingress preflight and append. */
  #appendRaceRefusal(managed: ManagedAgent, messageId: string, delivery: "steer" | "followUp"): AgentUndeliveredMessage | undefined {
    if (!this.#observeFinalAnswer(managed) || !managed.finalAnswer) return;
    const admission = readTerminalAdmission(managed.runDirectory, messageId);
    if (!admission || admission.delivery !== delivery) return;
    if (!terminalControlRefusalProven(managed.runDirectory, admission, managed.id)) return;
    this.#retainTerminalNotice(managed, { code: "FABRIC_TARGET_TERMINAL", targetId: managed.id,
      messageId, delivery, finalAnswerReceiptId: managed.finalAnswer.id });
    return { code: "FABRIC_TARGET_TERMINAL", reason: "run-ended", deliveryStatus: "undelivered",
      messageId, delivery, finalAnswerReceiptId: managed.finalAnswer.id, runState: this.#terminalError(managed).runState,
      ...(admission.sender ? { sender: admission.sender } : {}) };
  }

  #taskControlMessageId(id: string, type: AgentSteerEntry["type"], admission?: AgentTaskControlAdmission): string | undefined {
    if (this.#meshTransport?.transport !== "nats" || !admission) return;
    if (typeof admission.idempotencyKey !== "string" || !admission.idempotencyKey.length || admission.idempotencyKey.length > 1_024) {
      throw new Error("Task custody idempotencyKey must be a string of 1 to 1024 characters");
    }
    const digest = createHash("sha256").update(JSON.stringify([id, type, admission.idempotencyKey])).digest("hex").slice(0, 32);
    // The native follow-up/terminal-control readers require UUID-shaped ids.
    return `${digest.slice(0, 8)}-${digest.slice(8, 12)}-${digest.slice(12, 16)}-${digest.slice(16, 20)}-${digest.slice(20)}`;
  }

  #appendSteer(id: string, entry: Omit<AgentSteerEntry, "id" | "ts">, admission?: AgentTaskControlAdmission): AgentSteerResult {
    const managed = this.#requireRun(id);
    this.#observeFinalAnswer(managed);
    if (managed.finalAnswer) throw this.#terminalError(managed);
    if (managed.transport.controls === false) throw new Error("Remote placement has no steering, follow-up, or compaction channel; start a new task");
    const record = readRecord(managed.statusFile);
    if (record && (terminalStatuses.has(record.status) || record.status === "finishing" || record.finishingAt !== undefined)) {
      throw new Error(
        `Fabric agent ${id} already finished (${record.status}); steering has no target`,
      );
    }
    const steerFile = path.join(managed.runDirectory, "steer.jsonl");
    const messageId = entry.followUpId ?? this.#taskControlMessageId(id, entry.type, admission) ?? randomUUID();
    const line = JSON.stringify({ ...entry, id: messageId, ts: Date.now() }) + "\n";
    if (entry.type === "steer" || entry.type === "follow_up") {
      const incoming = copyFabricPrincipal(entry.provenance?.principal);
      if (!incoming || incoming.id !== managed.outputPrincipal?.id || incoming.binding !== managed.outputPrincipal?.binding) {
        managed.outputPrincipal = undefined;
        // A failed fence rejects ingress. Retry it even after an in-memory downgrade:
        // an earlier persistence failure must not let the next input bypass the fence.
        managed.onOutputPrincipalDowngrade?.();
      }
    }
    try {
      if (this.#meshTransport?.transport === "nats") {
        managed.taskCustodyIndex ??= { offset: 0, entries: new Map() };
        writeTaskCustody(steerFile, line, true, messageId, managed.taskCustodyIndex);
      } else fs.appendFileSync(steerFile, line, { encoding: "utf8", mode: 0o600 });
    } catch (error) {
      // Terminal cleanup may remove the journal between the preflight and append.
      // If the receipt won that race, preserve the typed refusal instead of
      // leaking the native ENOENT through the owner ACK.
      if ((error as NodeJS.ErrnoException).code === "ENOENT" && this.#observeFinalAnswer(managed) && managed.finalAnswer) {
        throw this.#terminalError(managed);
      }
      throw error;
    }
    const undelivered = entry.type === "steer" || entry.type === "follow_up"
      ? this.#appendRaceRefusal(managed, messageId, entry.type === "steer" ? "steer" : "followUp") : undefined;
    return {
      queued: true,
      messageId,
      ...(undelivered ? { undelivered } : {}),
      ...(entry.type === "follow_up" && record?.status === "running" ? { warning: {
        code: "FABRIC_FOLLOW_UP_RUNNING_TASK" as const,
        targetId: managed.id,
        kind: "agent" as const,
        status: "running" as const,
        message: FOLLOW_UP_RUNNING_TASK_MESSAGE,
      } } : {}),
    };
  }

  /** Non-destructive receipt for a paused resident release boundary. A terminal
   * UI record is not a worker exit. Unknown launches or saved trees veto custody.
   */
  async checkpointForRelease(deadline = Date.now() + TRANSPORT_EXIT_GRACE_MS * 7, valid?: () => boolean): Promise<void> {
    const epoch = this.#releaseEpoch;
    const check = () => {
      if (epoch !== this.#releaseEpoch || valid?.() === false) throw new Error("Agent release checkpoint is stale");
    };
    check();
    const obligations = (): boolean => this.#closing || this.#releaseWaiters.size > 0 || this.#spawns.size > 0 || this.#launches.size > 0 ||
      this.#queuedStarts.size > 0 || [...this.#queued.values()].some(q => !q.terminal || q.cleanupPending !== undefined) ||
      [...this.#runs.values()].some(run => run.processStopPending || run.executionDrain || run.relaunchPending ||
        (run.actorId && run.nativeReleasePending));
    if (obligations()) throw new Error("Agent release quiescence has pending launch/cleanup obligations");
    const runs = [...this.#runs.values()];
    if (runs.some(run => !run.settled || run.lostContact || run.settlementSaveFailure || hasUnresolvedWorker(run.runDirectory))) {
      throw new Error("Agent release quiescence has an unresolved worker/result");
    }
    const transports = [...runs.map(run => run.transport), ...this.#unregisteredTransports];
    if (transports.some(uncheckedExternalExit)) {
      throw new Error("Agent release quiescence has no checked tmux/screen worker exit contract; retain A and worker files");
    }
    // Bound the observation itself, not just the interval between polls.
    await Promise.all(runs.map(run => this.#waitForTransportExit(run, deadline, check)));
    check();
    if (runs.some(run => run.lostContact)) throw new Error("Agent release quiescence has an unconfirmed worker exit observation");
    for (const transport of transports) {
      try {
        const alive = await this.#transportAliveUntil(transport, deadline);
        check();
        if (alive || transport.lostContact?.() !== undefined) {
          throw new Error("worker execution exit unconfirmed");
        }
      } catch (error) {
        check(); // a stale checkpoint must not mark a resumed worker lost
        const run = runs.find(candidate => candidate.transport === transport);
        if (run) this.#markLost(run, error instanceof Error ? error.message : String(error));
        throw new Error("Agent release quiescence has an unconfirmed worker exit observation");
      }
    }
    // Check preserved trees from previous hosts too. Prove settlement, not
    // removability: retained originals are history, not live custody. Unknown
    // external transport identities have no surviving handle, so are deliberately out of scope.
    const started = performance.now();
    const expired = () => performance.now() - started > 100;
    const inspect = (directory: string, tracked: boolean, depth = 0): void => {
      if (expired() || depth > 32 || !isSettledTerminalRun(directory, expired)) {
        throw new Error(`Agent release quiescence has an unresolved run tree: ${directory}`);
      }
      if (!tracked) {
        const record = readRecord(path.join(directory, "status.json"));
        if (record?.transport !== "process" || typeof record.sessionId !== "string" || !/^\d+$/.test(record.sessionId) || Number(record.sessionId) <= 0) {
          throw new Error(`Agent release quiescence has unknown worker identity: ${directory}`);
        }
      }
      const nested = path.join(directory, "nested");
      if (fs.existsSync(nested)) for (const name of fs.readdirSync(nested)) inspect(path.join(nested, name), false, depth + 1);
    };
    let entries: fs.Dirent[];
    try { entries = fs.readdirSync(this.#runRoot, { withFileTypes: true }); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT" || runs.length) throw error;
      entries = [];
    }
    for (const entry of entries) {
      if (this.#managedTempRoot && entry.name === ".fabric-owner.json") continue;
      if (!entry.isDirectory()) throw new Error("Agent release quiescence has unknown run-root contents");
      inspect(path.join(this.#runRoot, entry.name), this.#runs.has(entry.name));
    }
    check();
    if (obligations()) throw new Error("Agent release quiescence changed while checking workers");
    const disk = JSON.stringify(this.#readReleaseDisk());
    check();
    this.#releaseCheckpoint = { epoch, disk, workers: transports.map(transport => ({
      kind: transport.kind, sessionId: transport.sessionId, checkedExit: true,
    })) };
  }

  /** Hash the actual retained run inputs/journals/fences, never a UI status list.
   * Large/unknown trees fail closed rather than produce a partial receipt. */
  #readReleaseDisk(): unknown {
    const files: Array<{ path: string; bytes: number; sha256: string }> = [];
    let bytes = 0, count = 0;
    const started = performance.now();
    const walk = (directory: string): void => {
      for (const entry of fs.readdirSync(directory, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
        if (++count > 10_000 || performance.now() - started > 250) throw new Error("Agent release disk readback exceeds bounded receipt scan; retain A");
        const file = path.join(directory, entry.name);
        if (entry.isDirectory()) { walk(file); continue; }
        if (!entry.isFile()) throw new Error("Agent release disk readback has an unknown file identity");
        const size = fs.statSync(file).size;
        if ((bytes += size) > 16 * 1024 * 1024) throw new Error("Agent release disk readback exceeds bounded byte budget; retain A");
        const content = fs.readFileSync(file);
        files.push({ path: path.relative(this.#runRoot, file), bytes: content.length,
          sha256: createHash("sha256").update(content).digest("hex") });
      }
    };
    try { walk(this.#runRoot); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT" || fs.existsSync(this.#runRoot) || this.#runs.size || this.#unregisteredTransports.size) throw error;
    }
    return { runRoot: this.#runRoot, files };
  }

  releaseCheckpointReceipt(): unknown {
    const saved = this.#releaseCheckpoint;
    if (!this.#releasePaused || !saved || saved.epoch !== this.#releaseEpoch || this.#closing || this.#releaseWaiters.size ||
        this.#spawns.size || this.#launches.size || this.#queuedStarts.size || [...this.#queued.values()].some(run => !run.terminal || run.cleanupPending) ||
        [...this.#runs.values()].some(run => !run.settled || run.relaunchPending || run.processStopPending || run.executionDrain ||
          (run.actorId && run.nativeReleasePending) || run.lostContact || run.settlementSaveFailure)) {
      throw new Error("Agent release checkpoint receipt is unavailable or unsettled");
    }
    const disk = this.#readReleaseDisk();
    if (JSON.stringify(disk) !== saved.disk) throw new Error("Agent release checkpoint disk readback changed");
    return { admissionHeld: true, disk, workers: saved.workers,
      receiptScope: "retained run input/journal/fence bytes and bounded transport observations, not UI quiet or whole-attempt containment" };
  }

  /** A persistent Main reload suspends session actor runs; ordinary close is terminal. */
  close(options: { persistentSessionReload?: boolean } = {}): Promise<void> {
    this.#persistentSessionReload ??= options.persistentSessionReload === true;
    this.#closing = true;
    this.#referenceScan.close();
    for (const walk of this.#archiveRecovery.values()) walk.return(0);
    this.#archiveRecovery.clear();
    for (const timer of this.#followUpTimers.values()) clearTimeout(timer);
    this.#followUpTimers.clear();
    for (const entry of [...this.#runs.values(), ...this.#queued.values()]) this.#stopRecoveryRetry(entry);
    this.#closeAbort.abort(new Error("Fabric agent manager is closing"));
    return this.#closePromise ??= this.#close().catch(error => {
      this.#closePromise = undefined; // retain exact custody for a later close retry
      throw error;
    }).finally(() => {
      this.#admissionSnapshotClosed = true;
      this.#flushAdmissionSnapshot();
    });
  }

  async #close(): Promise<void> {
    const queuedAtClose = [...this.#queued.values()].filter((queued) => !queued.terminal);
    this.#uiListeners.clear();
    if (this.#retentionTimer) clearInterval(this.#retentionTimer);
    this.#retentionTimer = undefined;
    await this.#retentionSweep?.catch(() => undefined);
    for (const id of this.#pendingAbandonment) this.#retryAbandonment(id);
    // A durable hosted run outlives this host: detach it and keep its locator
    // on disk so the next resident host re-attaches instead of stopping it.
    const detached = [...this.#runs.values()].filter(
      (managed) => !managed.settled && managed.hosted && managed.residency === "durable",
    );
    for (const managed of detached) managed.hosted!.detach();
    const tracked = [...this.#runs.values()].filter((managed) => !detached.includes(managed));
    for (const managed of tracked) if (!managed.settled) managed.hosted?.markShutdown();
    const running = tracked.filter((managed) => !managed.settled);
    const lastEventAt = new Map(running.map((managed) => [managed.id, lastEventTime(managed)]));
    const stopped = await Promise.allSettled([
      ...tracked.map((managed) => {
        const caller = managed.actorId
          ? managed.residency === "durable"
            ? this.#stopIntentCaller("residency-teardown")
            : this.#persistentSessionReload === true ? undefined : this.#stopIntentCaller("session-reset")
          : undefined;
        return this.#stop(managed.id, false, false, caller);
      }),
      ...[...this.#unregisteredTransports].map(async (transport) => {
        if (!await this.#stopUnregisteredTransport(transport)) throw new Error("Unregistered execution exit unconfirmed");
      }),
      ...queuedAtClose.map((queued) => this.#stop(queued.info.id, false, false)),
    ]);
    // A reload or shutdown ends these runs; tell the spawner's session (smarty-dev#1602).
    const results = stopped.flatMap((outcome) =>
      outcome.status === "fulfilled" && outcome.value &&
        (lastEventAt.has(outcome.value.id) || queuedAtClose.some(queued => queued.info.id === outcome.value!.id))
        ? [hostStoppedResult(outcome.value, lastEventAt.get(outcome.value.id))] : []);
    if (results.length > 0) {
      for (let attempt = 0; attempt < 3; attempt++) {
        try {
          if (this.#onStoppedAtClose) for (const result of results) this.#stageArchive(path.join(this.#runRoot, result.id), result, "shutdown");
          this.#onStoppedAtClose?.(results);
          if (this.#onStoppedAtClose) for (const result of results) {
            const directory = path.join(this.#runRoot, result.id);
            this.#commitArchive(directory, result, "shutdown");
            if (this.#queued.has(result.id) && !this.#queued.get(result.id)?.routeSaveFailure &&
                !fs.existsSync(path.join(directory, "status.json")) && !runTreeRemovalVeto(directory)) await this.#removeRunTree(directory, result.id);
          }
          break;
        }
        catch { /* The staged archive retains each failed shutdown result. */ } // A failed archive never grants source deletion.
      }
    }
    await Promise.allSettled([...this.#spawns]);
    await Promise.allSettled([...this.#queuedStarts]);
    await Promise.allSettled([...this.#launches]);
    for (const queued of this.#queued.values()) this.#saveQueuedRouteOutcome(queued);
    const all = [...this.#runs.values()];
    for (const managed of all) if (managed.settlementSaveFailure) this.#saveSettledResult(managed, managed.settlementSaveFailure.result);
    await Promise.allSettled(all.flatMap(managed => managed.actorId
      ? [managed.processStop, managed.nativeReleasePending]
      : [managed.processStop]));
    await Promise.allSettled(all.map((managed) => this.#waitForTransportExit(managed)));
    const transports = [...all.map((managed) => managed.transport), ...this.#unregisteredTransports];
    // Lost contact is not an exit: such a worker may still use its files.
    const observationDeadline = Date.now() + TRANSPORT_EXIT_GRACE_MS * 7;
    const alive = await Promise.all(transports.map((transport) =>
      uncheckedExternalExit(transport) ? true :
        this.#transportAliveUntil(transport, observationDeadline).then((alive) => alive || transport.lostContact?.() !== undefined).catch(() => true)));
    // Primary transport exit cannot release a surviving descendant's files or
    // shared budget. Keep the persistent run tree (and its owning actor ID) for
    // the next fenced owner whenever tree-wide exit evidence is incomplete.
    const unresolved = this.#cleanupFinalizationPending.size > 0 || all.some((managed) => managed.processStopPending || (managed.actorId && managed.nativeReleasePending) ||
        managed.lostContact || runTreeResourceVeto(this.#ownedRunDirectory(managed), 0, undefined, true)) ||
      [...this.#queued.values()].some((queued) => queued.cleanupPending) ||
      runRootHasExitVeto(this.#runRoot, new Set([...this.#queued.values()].filter(queued => queued.terminal && !queued.cleanupPending).map(queued => queued.info.id)));
    // Prepare only empty Windows containers, sharing ONE security subprocess
    // across both close collection phases. Every ordinary collection gate below
    // remains authoritative; an unused container grants no source custody.
    const collectible = !this.config.retainRuns && !this.#parentOwnedRunRoot
      ? all.filter(managed => !this.#cleanupFinalizationPending.has(managed.id) && this.#canCollect(managed)) : [];
    let cleanupBatch: PreparedCleanupContainers | undefined;
    if (process.platform === "win32" && !this.config.retainRuns && !this.#parentOwnedRunRoot) {
      const archive = `${this.#runRoot}.trace-archive`;
      const requests = (runDirectory: string, id: string, known?: string): Array<{ source: string; archive: string }> => {
        const custody = this.#cleanupRunCustody.get(runDirectory);
        const temporary = custody ? custody.temporary : recordedShortTmpdir(runDirectory, id, known);
        return [
          ...(!custody?.runRetained ? [{ source: runDirectory, archive }] : []),
          ...(!custody?.temporaryRetained && temporary && ownedShortTmpdir(temporary) ? [{ source: temporary, archive }] : []),
        ];
      };
      cleanupBatch = prepareCleanupContainers([
        ...collectible.filter(managed => !managed.settledResultFile || this.#exactResultPresent(managed))
          .flatMap(managed => requests(managed.runDirectory, managed.id, managed.temporaryDirectory)),
        ...[...this.#queued.values()]
          .filter(queued => queued.terminal && !queued.routeSaveFailure && !queued.cleanupPending &&
            !runTreeExitVeto(path.join(this.#runRoot, queued.info.id)))
          .flatMap(queued => requests(path.join(this.#runRoot, queued.info.id), queued.info.id)),
      ]);
    }
    // An unrelated retained tree fences shared budget/root deletion, not an
    // independently joined tracked run with its full outcome durably archived.
    // Nested run artifacts belong to the enclosing run (upstream lineage): its
    // owner removes them on cleanup/retention/root shutdown, not this child.
    if (!this.config.retainRuns && !this.#parentOwnedRunRoot) {
      await Promise.all(collectible.map(async (managed) => {
        // Every terminal outcome keeps its WHOLE original tree. Never rewrite
        // failed/stopped/timed_out raw records into a task/status-only residue.
        // Unexpected result loss keeps custody rather than authorizing archival.
        if (managed.settledResultFile && !this.#exactResultPresent(managed)) return;
        try { await this.#removeRunTree(managed.runDirectory, managed.id, managed.temporaryDirectory, cleanupBatch); } catch { return; } // A swallowed failure is no provenance.
        // A no-op removal or remaining/dangling entry is not collection.
        if (this.#cleanupRunCustody.get(managed.runDirectory)?.run && this.#exactResultPresent(managed)) managed.resultCollected = true;
      }));
    }
    // A failed stop is not authority to delete a child's working files.
    if (detached.length === 0 && !alive.some(Boolean) && !unresolved) {
      this.#unregisteredTransports.clear();
      const storageSafe = !this.#managedTempRoot || canRemoveManagedRunRoot(this.#runRoot);
      if (!this.config.retainRuns) {
        if (storageSafe && !this.#parentOwnedRunRoot) {
          // The closed marker hands retained terminal records to the normal one-shot
          // sweep. Without it, a live manager owner makes the root invisible to
          // the 24 h retention pass after close.
          if (this.#managedTempRoot) {
            try { markRunRootClosed(this.#runRoot, Date.now(), true); } catch { /* keep the safer owner state */ }
          }
          // A recovered manager does not own workers left by an earlier host.
          // All tracked transports are confirmed exited above; untracked runs stay put.
          await Promise.all([...this.#queued.values()]
            .filter(queued => queued.terminal && !queued.routeSaveFailure && !queued.cleanupPending &&
              !runTreeExitVeto(path.join(this.#runRoot, queued.info.id)))
            .map(queued => this.#removeRunTree(path.join(this.#runRoot, queued.info.id), queued.info.id, undefined, cleanupBatch).catch(() => undefined)));
          // Independently collectible tracked runs were removed above. Retry only
          // the owned empty root; never recursively remove unknown contents.
          await removeManagedRunRoot(this.#runRoot, this.#managedTempRoot);
        }
      } else if (this.#managedTempRoot) {
        try { markRunRootClosed(this.#runRoot, Date.now(), true); } catch {}
        removeEmptyRunRoot(this.#runRoot);
      }
      if (storageSafe && this.#budgetOwned && this.#budget) {
        await removeTree(path.dirname(this.#budget.file)).catch(() => undefined);
      }
    }
    if (this.#budgetOwned) clearOwnedBudgetEnv();
    if (this.#managedTempRoot) await this.#startTempRunSweep();
    // A deadline receipt finishes native shutdown without claiming exit. Every
    // other handle (including custom process handles on Windows) stays strict.
    if (transports.some((transport, index) => alive[index] &&
          !all.some(managed => managed.transport === transport && this.#hasNativeStopDebt(managed))) ||
        // Hosted runs have no local execution: their adapter owns stop/detach (upstream runner contract).
        all.some((managed) => !managed.executionExited && !managed.hosted && !this.#hasNativeStopDebt(managed)) ||
        [...this.#queued.values()].some(queued => queued.cleanupPending)) {
      throw new Error("Agent manager close incomplete: execution exit unconfirmed; custody and files retained");
    }
  }

  /**
   * Walking every retained run on the host is slow (about 60 runs/s at load 130 on Dev1), so it
   * runs in a detached, niced process: neither this exit nor a live event loop waits for it, and
   * one unbounded sweep per interval per host keeps up with creation (smarty-dev#2010).
   */
  async #startTempRunSweep(): Promise<void> {
    const request: TempRunSweepRequest = {
      tempRoot: path.dirname(this.#runRoot),
      currentRoot: this.#runRoot,
      orphanedTempRunRetentionMs: this.#retention.orphanedTempRunMs,
      oneShotRunRetentionMs: this.#retention.oneShotRunMs,
      terminalRunEventsAgeMs: this.#retention.terminalRunEventsAgeMs,
      terminalRunEventsMaxBytes: this.#retention.terminalRunEventsMaxBytes,
    };
    try {
      // A Bun-compiled Pi's execPath is Pi itself: resolve a real node/bun (the override, then PATH)
      // as every other detached launch does. Resolve before the claim, so a host that cannot run
      // the sweep does not suppress the next attempt for a whole interval.
      const [runtime, ...args] = await scriptSpawnArgs(this.#sweepPath, [JSON.stringify(request)]);
      if (!claimTempRunSweep(request.tempRoot, RETENTION_SWEEP_INTERVAL_MS)) return;
      const child = spawn(runtime!, args, {
        env: childProcessEnvironment(), detached: true, stdio: "ignore", windowsHide: true,
      });
      child.on("error", () => undefined);
      if (child.pid) {
        try { os.setPriority(child.pid, 19); } catch { /* best effort */ }
      }
      child.unref();
    } catch {
      // The next close or interval sweeps.
    }
  }

  #scheduleRetentionSweep(): void {
    if (this.#closing || this.#retentionSweep) return;
    this.#retentionSweep = new Promise<void>((resolve) => setImmediate(resolve))
      .then(() => this.#closing ? undefined : this.#runRetentionSweep()).catch(() => undefined).finally(() => {
      this.#retentionSweep = undefined;
    });
  }

  async #runRetentionSweep(now = Date.now()): Promise<void> {
    for (const managed of this.#runs.values()) this.#routeTerminalNotices(managed);
    if (this.#managedTempRoot) {
      heartbeatRunRoot(this.#runRoot, now);
      await this.#startTempRunSweep();
    }
    const expired = [...this.#runs.values()].filter((managed) => {
      if (this.#cleanupFinalizationPending.has(managed.id) || !managed.settled || !managed.executionExited || managed.actorId || managed.processStopPending ||
          (managed.actorId && managed.nativeReleasePending) || managed.lostContact || hasUnresolvedWorker(managed.runDirectory)) return false;
      const record = readRecord(managed.statusFile) ?? managed.latestRecord;
      const finishedAt = record?.finishedAt ?? record?.updatedAt;
      return this.#retention.oneShotRunMs !== undefined && typeof finishedAt === "number" && now - finishedAt >= this.#retention.oneShotRunMs;
    });
    for (const managed of expired) {
      if (!this.#canCollect(managed)) continue;
      // Retry settlement saves first; pending deliveries and unsafe contents still veto expiry.
      if (!canRemoveTerminalRun(this.#ownedRunDirectory(managed))) continue;
      try { await this.#removeRunTree(managed.runDirectory, managed.id, managed.temporaryDirectory); }
      catch { continue; } // Partial moves/deferred copies retain the known-ID obligation.
      if (!fs.existsSync(managed.runDirectory)) {
        this.#runs.delete(managed.id);
        this.#forgetRunMetadata(managed.id);
      }
    }
    if (expired.length > 0) {
      this.#pruneRetainedUiRecords();
      this.#invalidateUiList();
    }
  }

  /** A custom worker runner's own stop hook, before the transport kills the process. */
  async #stopWorkerRunner(managed: ManagedAgent): Promise<void> {
    const runner = managed.runnerAdapter;
    if (runner.kind !== "worker" || !runner.stop) return;
    await Promise.resolve()
      .then(() => runner.stop!({ id: managed.id, runDirectory: managed.runDirectory }))
      .catch(() => undefined);
  }

  /** A cancelled launch has no ManagedAgent yet. Bound stop AND liveness calls,
   * including hung RPCs; false/lost-contact and failed probes are not proven exits. */
  async #stopUnregisteredTransport(transport: AgentTransportHandle): Promise<boolean> {
    const deadline = Date.now() + TRANSPORT_EXIT_GRACE_MS * 7;
    const bounded = async <T>(operation: () => Promise<T>): Promise<T> => {
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw new Error("Worker exit confirmation timed out");
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        return await Promise.race([
          operation(),
          new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error("Worker exit confirmation timed out")), remaining); }),
        ]);
      } finally { if (timer) clearTimeout(timer); }
    };
    // A failed close request can still be followed by a proven exit.
    let stopFailed = false;
    await bounded(() => transport.stop()).catch(() => { stopFailed = true; });
    if (uncheckedExternalExit(transport)) return false;
    try {
      if (transport.closed) await bounded(() => transport.closed!);
      if (transport.treeClosed) {
        await bounded(() => transport.treeClosed!);
        return transport.lostContact?.() === undefined;
      }
      while (Date.now() < deadline) {
        const alive = await bounded(() => transport.isAlive());
        if (transport.lostContact?.() !== undefined) return false;
        if (!alive) return true;
        if (stopFailed) return false; // a fresh exact receipt may discharge this on retry
        await delay(Math.min(transport.livenessPollIntervalMs ?? AGENT_STATUS_POLL_INTERVAL_MS, deadline - Date.now()));
      }
    } catch { /* failed or hung liveness never authorizes deletion */ }
    return false;
  }

  /** Publish the join before calling stop: a settled result and worker absence
   * cannot erase the outstanding Windows tree-helper obligation. */
  #stopManagedTransport(managed: ManagedAgent): Promise<void> {
    if (managed.transport.kind !== "process") return managed.transport.stop();
    // A stop can synchronously report native debt/close before the monitor
    // observes terminal status. Claim its normal terminal join before that work.
    this.#fenceNativeTerminalAdmission(managed);
    if (managed.processStop) return managed.processStop;
    managed.processStopPending = true;
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    managed.processStop = new Promise<void>((done, fail) => { resolve = done; reject = fail; });
    // Install the promise before stop can synchronously emit native events.
    void (async () => {
      const deadline = Date.now() + TRANSPORT_EXIT_GRACE_MS * 7;
      try {
        await managed.transport.stop();
        // A stop acknowledgement is not the captured native-close receipt.
        // Use the same deadline: do not add a second grace after native timeout.
        const remaining = deadline - Date.now();
        if (managed.transport.closed && remaining > 0) {
          let timer: ReturnType<typeof setTimeout> | undefined;
          try {
            await Promise.race([managed.transport.closed, new Promise<void>(done => { timer = setTimeout(done, remaining); })]);
          } finally { if (timer) clearTimeout(timer); }
        }
        // Joining a hook after proven exit must not erase a later failed
        // release observation. That marker is a separate retention obligation.
        if (!managed.executionExited) await this.#noteUnconfirmedExit(managed, false, true);
        else {
          const lost = managed.transport.lostContact?.();
          if (lost !== undefined) this.#markLost(managed, lost);
        }
        managed.processStopPending = false;
        this.#persistActorWorkerStopProof(managed);
        this.#retentionRevision++;
        resolve();
      } catch (error) {
        this.#markLost(managed, error instanceof Error ? error.message : String(error));
        managed.processStopPending = false;
        this.#retentionRevision++;
        delete managed.processStop; // retry exact transient custody, never immutable transport debt
        reject(error);
      }
    })();
    return managed.processStop;
  }

  // After a stop: a worker whose exit is not confirmed (lost contact, or still reported
  // alive) may keep using its files, so the run is marked unresolved (never cleaned up).
  async #noteUnconfirmedExit(managed: ManagedAgent, exitObserved = false, stopJoined = false, check?: () => void): Promise<void> {
    const transport = managed.transport;
    // Passive absence/close must not release custody through an outstanding
    // stop helper. The stop owner calls back only after its exact join returns.
    if (managed.processStopPending && !stopJoined) {
      await managed.processStop;
      return;
    }
    const lost = uncheckedExternalExit(managed.transport) ? "external transport has no checked exit contract" : managed.transport.lostContact?.();
    const deadline = Date.now() + TRANSPORT_EXIT_GRACE_MS * 7;
    const alive = lost === undefined && !exitObserved && await this.#transportAliveUntil(managed.transport, deadline).catch(() => true);
    const nativeClosed = lost === undefined && !alive && await this.#transportClosedUntil(managed.transport, deadline);
    // A stale release checkpoint must not certify, release, or mark a resumed worker lost.
    check?.();
    if (lost === undefined && !alive && nativeClosed) {
      managed.executionExited = true;
      managed.actorExecutionExit = transport;
      if (managed.observation) delete managed.observation.failure;
      this.#retentionRevision++;
      this.#scheduleManagedPlacementTerminal(managed);
      // Only this exact transport's positive exit probe discharges a transient
      // manager mark. Unknown/lost transport identity never reaches this branch.
      delete managed.lostContact;
      fs.rmSync(path.join(managed.runDirectory, "unresolved-worker.json"), { force: true });
      managed.executionRelease?.();
      delete managed.executionRelease;
      this.#persistActorWorkerStopProof(managed);
      return;
    }
    this.#markLost(managed, lost ?? "the worker did not confirm its exit after it was stopped");
  }

  #hasNativeStopDebt(managed: ManagedAgent): boolean {
    const debt = managed.transport.stopDebt?.();
    return managed.transport.kind === "process" && debt !== undefined &&
      debt === managed.transport.lostContact?.() && !managed.launchCancelled &&
      (!managed.actorId || process.platform === "win32");
  }

  async #drainExecution(managed: ManagedAgent): Promise<void> {
    // Capture the existing bounded drain before joining stop: otherwise two
    // callers can each spend a grace when the first drain expires during join.
    if (managed.executionDrain) return managed.executionDrain;
    if (managed.processStop) await managed.processStop;
    if (managed.executionExited && (!managed.actorId || managed.actorExecutionExit === managed.transport)) {
      if (!managed.processStopPending && managed.lostContact === undefined && managed.transport.lostContact?.() === undefined) {
        this.#releaseHeldPermit(managed);
      }
      return;
    }
    if (managed.executionDrain) return managed.executionDrain;
    const execution = managed.transport;
    const pending = (async () => {
      // Receipt-bound publication precedes native discard ACKs. Give the worker
      // its EOF drain before a destructive transport stop (especially Windows).
      if (managed.finalAnswer) await this.#waitForTransportExit(managed, Date.now() + TRANSPORT_EXIT_GRACE_MS * 5);
      // The same bounded stop/probe contract covers launches promoted solely
      // for custody. A hung liveness RPC must not make public stop hang forever.
      // Native transports own a finite close/tree deadline. Do not race that
      // join against the generic RPC grace: its escalation can start at the
      // grace boundary, and the captured child must still be reaped afterwards.
      if (managed.transport.stopDebt && managed.transport.waitForClose &&
          (managed.transport.cgroup !== undefined || managed.transport.lostContact?.() === undefined)) {
        // A capped scope must still join its actual subtree after a prior watcher
        // failure. Do not let immutable observation debt swallow a typed PID stop
        // failure or substitute logical stop for the live boundary's teardown.
        try { await this.#stopManagedTransport(managed); }
        catch (error) {
          // smarty-dev#8257: keep core's typed capped-cgroup stop failure (and its code) visible at agents.stop.
          if ((error as { name?: unknown } | null)?.name === "TaskCgroupStopUnconfirmedError") throw error;
          throw new Error(`Agent ${managed.id} execution exit unconfirmed; custody retained: ${managed.lostContact}`);
        }
      }
      const transport = managed.transport.kind === "process"
        ? { ...managed.transport, stop: () => this.#stopManagedTransport(managed) }
        : managed.transport;
      if (transport.lostContact?.() !== undefined || !await this.#stopUnregisteredTransport(transport)) {
        this.#markLost(managed, managed.transport.lostContact?.() ?? "worker execution exit unconfirmed; custody retained");
        // An exact bounded native stop receipt can end the logical attempt, but
        // #settle preserves explicit stopped/timed_out only, never success,
        // while holding the execution permit and persisted uncertainty fence.
        if (this.#hasNativeStopDebt(managed)) return;
        throw new Error(`Agent ${managed.id} execution exit unconfirmed; custody retained: ${managed.lostContact}`);
      }
      managed.executionExited = true;
      managed.actorExecutionExit = execution;
      if (managed.observation) delete managed.observation.failure;
      delete managed.lostContact;
      this.#scheduleManagedPlacementTerminal(managed);
      fs.rmSync(path.join(managed.runDirectory, "unresolved-worker.json"), { force: true });
      if (!this.#releaseHeldPermit(managed)) {
        this.#retentionRevision++;
        managed.executionRelease?.();
      }
      delete managed.executionRelease;
      this.#persistActorWorkerStopProof(managed);
    })();
    managed.executionDrain = pending;
    try { await pending; } finally { delete managed.executionDrain; }
  }

  #markLost(managed: ManagedAgent, reason: string): void {
    // A manager-side failure must not erase a normal terminal join's ownership.
    this.#fenceNativeTerminalAdmission(managed);
    managed.lostContact = reason;
    try {
      markUnresolvedWorker(managed.runDirectory, reason, {
        runId: managed.id,
        transport: managed.transport.kind,
        ...(managed.transport.sessionId ? { sessionId: managed.transport.sessionId } : {}),
      });
    } catch { /* the in-memory mark still guards this manager */ }
    // Monitor failures can stop before #settle, whose actor publication fence
    // also precedes normal held-permit registration. Keep the raw admission
    // visible here, without substituting result settlement for native custody.
    if (managed.actorId && managed.transport.kind === "process" && managed.admissionRelease) {
      managed.heldPermit ??= managed.admissionRelease;
      this.#releaseProvenGone();
      this.#checkHeldPermits();
    }
  }

  async #transportClosedUntil(transport: AgentTransportHandle, deadline: number): Promise<boolean> {
    if (!transport.closed) return true; // legacy/custom adapters own their exit contract
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([transport.closed.then(() => true, () => false), new Promise<boolean>(resolve => {
        timer = setTimeout(() => resolve(false), Math.max(0, deadline - Date.now()));
      })]);
    } finally { clearTimeout(timer); }
  }

  async #transportAliveUntil(transport: AgentTransportHandle, deadline: number): Promise<boolean> {
    const remaining = deadline - Date.now();
    if (remaining <= 0) throw new Error("Worker exit observation deadline expired");
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([transport.isAlive(), new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("Worker exit observation timed out")), remaining);
      })]);
    } finally { if (timer) clearTimeout(timer); }
  }

  async #waitForTransportExit(managed: ManagedAgent, outerDeadline = Infinity, check?: () => void, livenessOnly = false): Promise<void> {
    // Retries keep main's bounded liveness observation. A retry must not wait
    // on a passive close promise that belongs to the replaced attempt.
    if (managed.actorId || livenessOnly) {
      if (uncheckedExternalExit(managed.transport)) return;
      const deadline = Math.min(outerDeadline, Date.now() + TRANSPORT_EXIT_GRACE_MS * 7);
      const pollIntervalMs = managed.transport.livenessPollIntervalMs ?? AGENT_STATUS_POLL_INTERVAL_MS;
      try {
        check?.();
        while (Date.now() < deadline) {
          const alive = await this.#transportAliveUntil(managed.transport, deadline);
          check?.();
          if (!alive) break;
          await delay(Math.min(pollIntervalMs, Math.max(0, deadline - Date.now())));
          check?.();
        }
      } catch (error) {
        check?.();
        this.#markLost(managed, error instanceof Error ? error.message : String(error));
      }
      return;
    }
    // Native notifications drive finishing. The existing bounded grace is the
    // only safety timer; a worker close alone never certifies a scoped tree.
    if (managed.executionExited || uncheckedExternalExit(managed.transport) ||
        managed.transport.lostContact?.() !== undefined) return;
    const transport = managed.transport;
    const deadline = transport.kind === "process" && transport.closed && Number.isFinite(outerDeadline)
      ? outerDeadline : Math.min(outerDeadline, Date.now() + TRANSPORT_EXIT_GRACE_MS * 7);
    if (transport.kind === "process" && transport.closed) {
      // Legacy POSIX adapters capture descendant births in isAlive(). Seed
      // custody while the leader can attest parentage, before waiting for close.
      // Windows has no descendant capture; never probe before its native close.
      if (!transport.treeClosed && process.platform !== "win32") {
        await this.#transportAliveUntil(transport, deadline).catch(() => true);
        check?.();
      }
      const receipt = transport.treeClosed
        ? Promise.all([transport.closed, transport.treeClosed]).then(() => undefined)
        : transport.closed;
      const closed = await this.#transportClosedUntil({ ...transport, closed: receipt }, deadline);
      // A stale release checkpoint must not certify or release a resumed tree.
      check?.();
      if (!closed) return;
      // The stop owner joins/retries its exact hook. Passive close must not
      // inherit a transient rejection and freeze it as a terminal failure.
      if (managed.processStopPending) return;
      if (transport.treeClosed) {
        if (transport.lostContact?.() !== undefined) return;
        managed.executionExited = true;
        managed.actorExecutionExit = transport;
        this.#retentionRevision++;
        delete managed.lostContact;
        fs.rmSync(path.join(managed.runDirectory, "unresolved-worker.json"), { force: true });
        managed.executionRelease?.();
        delete managed.executionRelease;
        this.#persistActorWorkerStopProof(managed);
      } else {
        // Legacy close has no descendant notification. Inspect once on close,
        // then once at the existing absolute grace if a descendant remains.
        // No recurring membership/status timer runs between these checks.
        const alive = await this.#transportAliveUntil(transport, deadline).catch(() => true);
        check?.();
        if (alive && transport.lostContact?.() === undefined && Date.now() < deadline) {
          await delay(deadline - Date.now());
          check?.();
          await this.#noteUnconfirmedExit(managed, false, false, check);
        } else {
          await this.#noteUnconfirmedExit(managed, !alive, false, check);
        }
      }
      return;
    }
    if (transport.kind === "process") {
      // Older/placed adapters lack native notifications. Preserve their checked
      // exit contract with one existing grace deadline, never a finishing poll.
      const alive = await this.#transportAliveUntil(transport, deadline).catch(() => true);
      check?.();
      if (alive && transport.lostContact?.() === undefined && Date.now() < deadline) {
        await delay(deadline - Date.now());
        check?.();
        await this.#noteUnconfirmedExit(managed, false, false, check);
      } else {
        await this.#noteUnconfirmedExit(managed, !alive, false, check);
      }
      return;
    }
    const pollIntervalMs = managed.transport.livenessPollIntervalMs ?? AGENT_STATUS_POLL_INTERVAL_MS;
    try {
      check?.();
      while (Date.now() < deadline) {
        const alive = await this.#transportAliveUntil(managed.transport, deadline);
        check?.();
        if (!alive) break;
        await delay(Math.min(pollIntervalMs, Math.max(0, deadline - Date.now())));
        check?.();
      }
    } catch (error) {
      check?.(); // a stale checkpoint must not mark a resumed worker lost
      this.#markLost(managed, error instanceof Error ? error.message : String(error));
    }
  }

  async #retryStartup(
    managed: ManagedAgent,
    record: AgentRunRecord,
    deadline: number,
  ): Promise<boolean> {
    if (
      this.#actorWorkerGone(managed) ||
      managed.launch.workerArguments.includes("--judgment") ||
      managed.transport.relaunchable === false ||
      managed.hosted ||
      // A custom worker that already made progress is never re-run blind.
      (!BUILT_IN_RUNNER_IDS.has(managed.runner) && this.#observedWork(managed)) ||
      managed.startupAttempts >= AGENT_STARTUP_MAX_ATTEMPTS ||
      managed.settled ||
      this.#closing ||
      managed.stopRequested ||
      readRunStopIntent(managed.runDirectory) !== undefined ||
      managed.abortSignal?.aborted ||
      managed.abandoned ||
      record.status !== "failed" ||
      // Window admission is terminal even when stderr also contains an auth
      // miss or transport-death diagnostic. Never launch a second Pi for it.
      // (Text here only suppresses a relaunch: a false match fails safe.)
      record.errorCode === "CONTEXT_OVERFLOW" || /Context exceeds window:/i.test(record.error ?? "") ||
      !(
        ((managed.runner === "pi" || managed.runner === "pi-durable") && retryablePiStartupError(record.error)) ||
        transportExitedWithoutResult(record.error)
      ) ||
      record.turns !== 0 ||
      record.toolCalls !== 0 ||
      record.usage.input !== 0 ||
      record.usage.output !== 0 ||
      record.usage.cacheRead !== 0 ||
      record.usage.cacheWrite !== 0
    ) {
      return false;
    }
    const retryDelayMs =
      AGENT_STARTUP_RETRY_BASE_DELAY_MS * 2 ** (managed.startupAttempts - 1);
    while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
    if (Date.now() + retryDelayMs >= deadline) return false;
    await this.#waitForTransportExit(managed, Infinity, undefined, true);
    while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
    await delay(retryDelayMs);
    while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
    if (managed.settled || this.#closing || managed.stopRequested || managed.abortSignal?.aborted || managed.abandoned || Date.now() >= deadline) return false;
    managed.startupAttempts++;
    return this.#relaunch(managed, record, undefined, deadline);
  }

  /**
   * An unexpected mid-run stop — the worker caught a signal, or its transport
   * died with work already done — is recoverable. Relaunch the same run in the
   * same directory, seeded with the cumulative prefix of the attempt it lost, so
   * a long participant finishes instead of reporting a terminal stop that throws
   * away hours of work. Explicit stops, timeouts, and spent deadlines stay
   * terminal; AGENT_RESUME_MAX_ATTEMPTS bounds the retries.
   */
  async #resumeStopped(
    managed: ManagedAgent,
    record: AgentRunRecord,
    deadline: number,
  ): Promise<boolean> {
    if (
      this.#actorWorkerGone(managed) ||
      managed.launch.workerArguments.includes("--judgment") ||
      managed.transport.relaunchable === false ||
      // Fabric never re-prompts a hosted run, and only its own worker
      // understands the continuation task and --carry-over prefix.
      managed.hosted ||
      !BUILT_IN_RUNNER_IDS.has(managed.runner) ||
      managed.settled ||
      this.#closing ||
      managed.stopRequested ||
      readRunStopIntent(managed.runDirectory) !== undefined ||
      managed.abandoned ||
      managed.resumeAttempts >= AGENT_RESUME_MAX_ATTEMPTS ||
      !this.#observedWork(managed) ||
      record.errorCode === "CONTEXT_OVERFLOW" || /Context exceeds window:/i.test(record.error ?? "") ||
      !recoverableStop(record)
    ) {
      return false;
    }
    const retryDelayMs = AGENT_RESUME_RETRY_BASE_DELAY_MS * 2 ** managed.resumeAttempts;
    while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
    if (Date.now() + retryDelayMs >= deadline) return false;
    await this.#waitForTransportExit(managed, Infinity, undefined, true);
    while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
    await delay(retryDelayMs);
    while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
    if (managed.settled || this.#closing || managed.stopRequested || managed.abandoned || Date.now() >= deadline) return false;
    managed.resumeAttempts += 1;
    const { turns, toolCalls, usage } = managed.observedProgress;
    return this.#relaunch(managed, record, {
      // Durable recovery reopens the same journal, not a fresh conversation.
      // Changing its prompt breaks recorded-result identity after completion.
      task: managed.runner === "pi-durable"
        ? managed.task
        : resumeTask(managed.task, record, { turns, toolCalls }, managed.runDirectory),
      carryOver: { turns, toolCalls, usage: { ...usage } },
    }, deadline);
  }

  /**
   * Relaunch the same worker run in place. Shared by the startup retry (a child
   * that died before producing a result) and the mid-run resume, which differ
   * only in the task the child is handed and the cumulative prefix its fresh
   * record starts from.
   */
  async #relaunch(
    managed: ManagedAgent,
    record: AgentRunRecord,
    resume?: { task: string; carryOver: AgentRunCarryOver },
    deadline = Infinity,
  ): Promise<boolean> {
    // Publish the join before preparation or stop can re-enter public stop().
    const pending = Promise.resolve().then(() => this.#relaunchAttempt(managed, record, resume, deadline));
    managed.relaunchPending = pending;
    try { return await pending; }
    finally {
      delete managed.relaunchPending;
      // Actor retry completion is an event, not a poll: a retry refused before
      // launch can now release its old proven-dead attempt. Launch rejections
      // retain the existing missing-ownProcess fence below.
      if (managed.actorId) this.#releaseProvenGone();
    }
  }

  async #relaunchAttempt(
    managed: ManagedAgent,
    record: AgentRunRecord,
    resume?: { task: string; carryOver: AgentRunCarryOver },
    deadline = Infinity,
  ): Promise<boolean> {
    let presenceAttempted = false;
    let nativeLaunchReturned = false;
    let statusTraceRenameFailed = false;
    try {
      const policyRole = managed.actorName ? `actor:${managed.actorName}` : "task";
      const cancelled = () => this.#actorWorkerGone(managed) || managed.settled || this.#closing || managed.stopRequested || managed.abandoned || Date.now() >= deadline;
      while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
      if (cancelled()) return false;
      let admission: AgentModelAdmission;
      if (managed.runner !== "pi" && managed.runner !== "pi-durable") {
        admission = await this.prepareModelWithReason(managed.model, managed.modelReason, managed.runner, { modelSource: "explicit",
          thinking: record.thinking ?? managed.thinking, requiredPin: true, role: policyRole,
          ...(managed.actorName && managed.exceptionLane ? { persistedLane: managed.exceptionLane } : {}) });
        while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
        if (cancelled()) return false;
      } else {
        // A retry cannot silently retarget an already launched session. Re-admit
        // its concrete selector as explicit; refuse a newly protected alias/default.
        admission = await this.prepareModelWithReason(managed.routePin?.model ?? managed.model, managed.modelReason,
          managed.runner, { modelSource: "explicit", thinking: managed.routePin?.effort ?? record.thinking ?? managed.thinking, requiredPin: true,
            role: policyRole, ...(managed.actorName && managed.exceptionLane ? { persistedLane: managed.exceptionLane } : {}) });
        while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
        if (cancelled()) return false;
        const model = admission.model;
        if (managed.routePin) setWorkerArgument(managed.launch.workerArguments, "thinking", managed.routePin.effort);
        const modelIndex = managed.launch.workerArguments.indexOf("--model");
        if (model) {
          if (modelIndex >= 0) managed.launch.workerArguments[modelIndex + 1] = model;
          else managed.launch.workerArguments.push("--model", model);
          managed.model = model;
        } else if (modelIndex >= 0) {
          managed.launch.workerArguments.splice(modelIndex, 2);
          delete managed.model;
        }
      }
      // A relaunch is another worker launch: the same class row must still admit this model and
      // effort now (an expired exception or a changed table refuses the retry or resume).
      const classAdmission = this.config.modelPolicy?.classTablePath === undefined ||
        managed.launch.workerArguments.includes("--resident-startup-probe") ? undefined
        : await this.admitModelClass(managed.policyClass, admission.model ?? managed.model,
          managed.routePin?.effort ?? managed.thinking ?? record.thinking, managed.runner);
      if (cancelled()) return false;
      if (classAdmission) {
        // The table may have changed since the first attempt: stamp the replacement separately.
        const receipt = modelPolicyReceiptPath(managed.runDirectory);
        writeJsonAtomic(receipt, classAdmission);
        managed.modelPolicy = classAdmission;
        setWorkerArgument(managed.launch.workerArguments, "model-policy-receipt", receipt);
        setWorkerArgument(managed.launch.workerArguments, "model-admission", "strict");
      }
      const attemptKind = resume ? "resume" : "startup-retry";
      const attemptNumber = resume ? managed.resumeAttempts : managed.startupAttempts;
      const supersedeTrace = (file: string): void => {
        for (let collision = 0; ; collision++) {
          const target = `${file}.attempt-${attemptNumber}-${attemptKind}${collision ? `-${collision}` : ""}`;
          try { fs.lstatSync(target); continue; }
          catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
          try { fs.renameSync(file, target); return; }
          catch (error) {
            const code = (error as NodeJS.ErrnoException).code;
            if (code === "ENOENT") return;
            if (code === "EEXIST" || code === "ENOTEMPTY") continue;
            throw error;
          }
        }
      };
      if (resume) {
        // A continuation rewrites the run's input in place. The prompt metadata
        // stays bound to the original spawn brief; it is never recomputed from
        // this same-run continuation (smarty-dev#11663).
        const currentInput = promptMetadata(resume.task, managed.promptPath ?? path.join(managed.runDirectory, "task.txt"));
        managed.inputSha256 = currentInput.inputSha256;
        managed.inputBytes = currentInput.inputBytes;
        // Preserve the previous worker's bytes before publishing the continuation's identity.
        try { supersedeTrace(managed.statusFile); }
        catch (error) { statusTraceRenameFailed = true; throw error; }
        // Publish the new input identity before replacing the bytes. A host death
        // between these writes leaves a detectable mismatch, never a false match.
        writeRecord(managed.statusFile, this.#withTransportMetadata(record, managed, false));
        writePrivateFileAtomic(path.join(managed.runDirectory, "task.txt"), Buffer.from(resume.task, "utf8"));
        setWorkerArgument(managed.launch.workerArguments, "input-sha256", currentInput.inputSha256);
        setWorkerArgument(managed.launch.workerArguments, "input-bytes", String(currentInput.inputBytes));
        setWorkerArgument(
          managed.launch.workerArguments,
          "carry-over",
          JSON.stringify(resume.carryOver),
        );
      }
      // Never run two workers for one run (smarty-dev#347): stop the previous
      // transport and wait for it to exit before starting the next. After a real
      // exit this is a no-op; if liveness was misjudged (a dropped transport call),
      // it ends the old worker instead of racing it on the same task.
      // ponytail: the stop is unconditional because a misjudged liveness check is the
      // case it exists for. A process worker that really exited is not signalled: its
      // transport saw the exit and never signals a numeric id that may be reused.
      const previousSession = managed.transport.sessionId;
      while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
      if (cancelled()) return false;
      await this.#stopManagedTransport(managed).catch(() => undefined);
      while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
      if (cancelled()) return false;
      await this.#waitForTransportExit(managed);
      while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
      if (cancelled()) return false;
      // Relaunch only when the previous worker is gone for certain. A worker that did
      // not stop, or whose transport cannot say, fails the run instead of running twice.
      const previousAlive = await managed.transport.isAlive().catch(() => true);
      while (this.#releasePaused) await this.#waitForRelease(managed.abortSignal);
      if (cancelled()) return false;
      if (managed.lostContact || managed.transport.lostContact?.() !== undefined || previousAlive) {
        const reason = `the previous worker ${previousSession ? `(${previousSession}) ` : ""}did not stop, so it was not relaunched`;
        this.#markLost(managed, reason);                       // it may still use its files
        throw new Error(reason);
      }
      // Keep an append-only record of every relaunch; the status and lifecycle
      // files below are replaced by the new attempt.
      fs.appendFileSync(
        path.join(managed.runDirectory, "relaunches.jsonl"),
        `${JSON.stringify({
          at: Date.now(),
          kind: attemptKind,
          startupAttempts: managed.startupAttempts,
          resumeAttempts: managed.resumeAttempts,
          previousStatus: record.status,
          ...(record.error ? { previousError: record.error.slice(0, 500) } : {}),
          ...(previousSession ? { previousTransportSession: previousSession } : {}),
        })}\n`,
        { encoding: "utf8", mode: 0o600 },
      );
      // The relaunched child owns a fresh status/lifecycle pair, so drain what
      // the previous attempt published (token usage above all) before discarding
      // the journal it landed in.
      this.#drainLifecycle(managed);
      // Once this attempt is superseded, a supervisor crash must not promote its old failure
      // while the already-launched retry is still running. The previous worker has exited.
      if (this.#meshRoot) discardWorkerCompletion(this.#meshRoot, managed.id);

      if (managed.runner === "pi") {
        // status.json must be absent to fence the new attempt from the old
        // terminal verdict. Hand off its native-session joins separately, after
        // confirmed exit so the previous worker's final observations are included.
        const ids = [record, managed.latestRecord, readRecord(managed.statusFile)]
          .filter((prior): prior is AgentRunRecord => prior?.id === managed.id)
          .flatMap(prior => [...(Array.isArray(prior.runnerSessionIds) ? prior.runnerSessionIds : []), prior.runnerSessionId])
          .filter((id): id is string => typeof id === "string" && Boolean(id.trim()));
        if (ids.length) {
          setWorkerArgument(managed.launch.workerArguments, "runner-session-ids", JSON.stringify([...new Set(ids)]));
        }
      }

      try { supersedeTrace(managed.statusFile); }
      catch (error) { statusTraceRenameFailed = true; throw error; }
      // Reset the superseded journal before launching its replacement. A launch
      // already accepted before PREPARE may finish without deleting new output.
      managed.lifecycleOffset = 0;
      managed.lifecycleRemainder = Buffer.alloc(0);
      supersedeTrace(managed.lifecycleFile);
      if (cancelled()) return false;
      if (this.#meshTransport?.transport === "nats") {
        presenceAttempted = true;
        // A replacement is another native launch. The helper must reconcile
        // our existing KV record, not blindly require another create-only win.
        await this.#publishTaskBeforeLaunch({ ...this.#withTransportMetadata(record, managed, false),
          status: "running", updatedAt: Date.now() });
        if (cancelled()) { await this.#withdrawTaskPresence(managed.id); return false; }
      }
      // pi-fabric#939 round 3: the old attempt's pid proves nothing about the replacement. No attempt's pid is known
      // until the launch resolves, so nothing can be proven gone in between (or ever, if the launch is unknown).
      delete managed.ownProcess;
      // Audit this attempt's actual approval, never a ref reparsed from its reason.
      // A safe inherited fallback has no approvedRef; its initial null-ref switch row remains authoritative.
      if (admission.approvedGrant && isClaudeModel(admission.model, managed.runner, this.config.veda.backend) &&
          this.#validModelReason(managed.modelReason)) {
        const warning = appendOpusPolicyLog({ role: policyRole, model: admission.approvedGrant.model,
          ref: admission.approvedGrant.issue, reason: managed.modelReason, grant: admission.approvedGrant,
          thinking: admission.thinking, runId: managed.id, laneSource: this.admittedExceptionLane(admission.approvedGrant)?.source });
        if (warning) (managed.modelPolicyWarnings ??= []).push(warning);
      }
      const transport = await this.#launchTransport(managed.adapter, managed.launch);
      nativeLaunchReturned = true;
      // Stop/death receipts belong to one transport attempt, not the run id.
      // Install the replacement and invalidate old proof without yielding.
      managed.transport = transport;
      delete managed.workerGone;
      delete managed.workerGoneBeforeStop;
      const owned = transport.kind === "process" ? ownedProcess(transport.sessionId) : undefined;
      if (owned) managed.ownProcess = owned;
      // A stop can land AFTER status removal while launch is pending. Publish only
      // this resolved replacement's identity; the superseded pid proves nothing.
      const stopIntent = readRunStopIntent(managed.runDirectory);
      if (stopIntent) this.#persistStopIntent(managed, stopIntent.reason, true,
        stopIntent.by && stopIntent.path ? { by: stopIntent.by, path: stopIntent.path } : undefined);
      managed.executionExited = false;
      delete managed.processStop;
      delete managed.processStopPending;
      this.#unregisteredTransports.delete(transport);
      // A later launch succeeded: an earlier relaunch failure no longer describes this run.
      delete managed.relaunchFailure;
      delete managed.statusTraceRenameFailed;
      if (managed.settled || this.#closing || managed.stopRequested || managed.abandoned) {
        // A stop (or an abandonment, #2184 8b) landed while the relaunch was in flight.
        // Release the child we just started so it cannot outlive the monitor and the
        // stop path can publish its terminal record.
        await this.#drainExecution(managed);
        return false;
      }
      delete managed.latestRecord;
      delete managed.latestUiRecord;
      managed.lastLivenessCheckAt = 0;
      if (resume) {
        this.#emitLifecycle(managed, "run.resumed", Date.now(), {
          data: {
            attempt: managed.resumeAttempts,
            attemptsAllowed: AGENT_RESUME_MAX_ATTEMPTS,
            previousStatus: record.status,
            ...(record.error ? { previousError: record.error } : {}),
            carriedTurns: resume.carryOver.turns,
            carriedToolCalls: resume.carryOver.toolCalls,
          },
        });
      }
      this.#invalidateUiList();
      return true;
    } catch (error) {
      if (presenceAttempted && !nativeLaunchReturned && (error as { launchOutcome?: string } | undefined)?.launchOutcome !== "unknown") {
        // Previous native execution was confirmed gone before the KV attempt;
        // a known-unlaunched replacement leaves no runnable task to advertise.
        await this.#withdrawTaskPresence(managed.id);
      }
      while (this.#releasePaused && !this.#closing && !managed.abortSignal?.aborted) await this.#waitForRelease(managed.abortSignal);
      const retryError = error instanceof Error ? error.message : String(error);
      try {
        fs.appendFileSync(
          path.join(managed.runDirectory, "relaunches.jsonl"),
          `${JSON.stringify({ at: Date.now(), kind: "relaunch-failed", error: retryError.slice(0, 500) })}\n`,
          { encoding: "utf8", mode: 0o600 },
        );
      } catch {
        // The status record below still carries the failure.
      }
      const failed = this.#withTransportMetadata({
        ...record,
        // Keep the run's real progress: the relaunch failed, not the attempt.
        turns: Math.max(record.turns, managed.observedProgress.turns),
        toolCalls: Math.max(record.toolCalls, managed.observedProgress.toolCalls),
        error: `${record.error ?? "Agent run failed"} · relaunch failed: ${retryError}`,
      }, managed, false);
      managed.statusTraceRenameFailed = statusTraceRenameFailed;
      if (!statusTraceRenameFailed) writeRecord(managed.statusFile, failed);
      managed.latestRecord = compactUiRecord(failed);
      managed.relaunchFailure = failed;
      return false;
    }
  }

  /** Read the immutable worker boundary, never infer finality from streamed prose. */
  #observeFinalAnswer(managed: ManagedAgent): boolean {
    if (managed.actorId || managed.runner !== "pi" || managed.transport.kind !== "process") return false;
    if (managed.finalAnswer) return true;
    // Settlement already authenticated its outcome; a later worker receipt
    // cannot create a new answer or replace that terminal boundary.
    if (managed.settled) return false;
    const receipt = readFinalAnswerReceipt(managed.runDirectory, managed.id);
    if (!receipt) return false;
    managed.finalAnswer = { ...receipt, text: "" }; // Fence ingress; the receipt's full text stays on disk.
    this.#noteAdmissionProgress(managed.id);
    managed.finalAnswerCompletion = (async () => {
      let snapshot = readRecord(managed.statusFile) ?? managed.latestRecord;
      {
        // The native receipt is the input fence; its associated validated worker
        // snapshot is the result boundary for ALL tasks, not native process exit.
        // Draining sooner can kill the receipt frame before queued refusals land.
        const deadline = Date.now() + TRANSPORT_EXIT_GRACE_MS * 7;
        while ((!snapshot || snapshot.id !== managed.id || !terminalStatuses.has(snapshot.status) || snapshot.finalAnswerReceipt?.id !== receipt.id) && Date.now() < deadline) {
          if ((snapshot?.status === "finishing" || (snapshot?.status === "running" && snapshot.finishingAt !== undefined)) &&
              snapshot.finalAnswerReceipt?.id === receipt.id) {
            await this.#waitForTransportExit(managed, deadline);
            snapshot = readRecord(managed.statusFile);
            break;
          }
          await delay(AGENT_STATUS_POLL_INTERVAL_MS);
          snapshot = readRecord(managed.statusFile);
        }
        if (!snapshot || snapshot.id !== managed.id || !terminalStatuses.has(snapshot.status) || snapshot.finalAnswerReceipt?.id !== receipt.id) {
          snapshot = failedRecord(managed, "failed", "Final answer has no associated validated worker status");
        }
      }
      let record: AgentRunResult | undefined = { ...(snapshot ?? failedRecord(managed, "failed", "Final answer has no worker status")),
        finalAnswerReceipt: { id: receipt.id, recordedAt: receipt.recordedAt },
        finishedAt: receipt.recordedAt,
      } as AgentRunResult;
      if (record.status === "completed") record.text = receipt.text;
      // Native-close continuations share this receipt's lexical context. They
      // need its identity, not a second full answer while custody is pending.
      receipt.text = "";
      const schemaIndex = managed.launch.workerArguments.indexOf("--schema-file");
      if (schemaIndex >= 0 && record.status === "completed") {
        if (managed.launch.workerArguments.includes("--reply-tool") &&
            (record.replyVia !== "tool" || record.value === undefined)) {
          record.status = "failed";
          record.error = "Structured agent output was invalid: missing fabric_reply tool result";
        } else {
          const schema = JSON.parse(fs.readFileSync(managed.launch.workerArguments[schemaIndex + 1]!, "utf8"));
          const { validateAgentResult } = await import("./result.js");
          validateAgentResult(record, schema);
        }
      }
      // The receipt freezes the validated answer and rejects late controls.
      // Public terminal publication still joins captured execution-tree exit.
      if (record.status === "completed") record.exitCode = 0;
      // Freeze the host-validated answer through main's authenticated file seam,
      // without publishing settlement or retaining its full payload until close.
      const resultFile = path.join(managed.runDirectory, MANAGER_RESULT_FILE);
      try {
        managed.resultFingerprint = writePrivateJsonAtomic(resultFile, this.#withTransportMetadata(record, managed, false));
        managed.settledResultFile = resultFile;
      } catch (error) {
        // Storage failure retains the original validated payload for retry, as
        // main's terminal publication does; it is not native-exit uncertainty.
        managed.settlementSaveFailure = {
          result: structuredClone(record),
          warning: `Terminal result save failed; run retained: ${error instanceof Error ? error.message : String(error)}`,
        };
      }
      managed.finalAnswerStatus = record.status;
      this.#observePresence(managed, record);
      managed.latestRecord = compactUiRecord(record);
      managed.latestUiRecord = managed.latestRecord;
      snapshot = undefined;
      record = undefined;
      this.#invalidateUiList();
      // The receipt closes input now, not result custody. Route admitted sender
      // refusals without waiting for the execution tree to empty.
      this.#drainLifecycle(managed);
      this.#refuseUnreadTerminalControls(managed);
      this.#routeTerminalNotices(managed);
      await this.#waitForTransportExit(managed, Date.now() + (managed.transport.finishingGraceMs ?? TRANSPORT_EXIT_GRACE_MS) * 2);
      await this.#drainExecution(managed);
      // Demand-load the exact authenticated answer only after native close.
      record = this.#readResult(managed) as AgentRunResult;
      // Cleanup may append diagnostics after the answer snapshot was sealed.
      // Only the same receipt's worker record can supplement its warnings.
      const drained = readRecord(managed.statusFile);
      if (drained?.finalAnswerReceipt?.id === receipt.id && drained.warnings) {
        record.warnings = [...new Set([...(record.warnings ?? []), ...drained.warnings])];
      }
      await this.#captureWorktree(managed);
      this.#settle(managed, record);
    })().catch(error => {
      const record = { ...failedRecord(managed, "failed", `Final answer validation failed: ${String(error)}`),
        finalAnswerReceipt: { id: receipt.id, recordedAt: receipt.recordedAt } };
      this.#markLost(managed, String(error));
      managed.finalAnswerStatus = record.status;
      this.#settle(managed, record);
    });
    // Observation from status/late ingress can settle outside the monitor. It
    // still owns this exact transport until checked native/tree close.
    void managed.finalAnswerCompletion.then(async () => {
      // Locked non-forwarding proofs and existing discard ACKs need no native
      // close. Route them now; forwarded uncertainty stays pending through EOF.
      this.#refuseUnreadTerminalControls(managed);
      this.#routeTerminalNotices(managed);
      await this.#drainExecution(managed);
      this.#drainLifecycle(managed);
      this.#refuseUnreadTerminalControls(managed);
      this.#routeTerminalNotices(managed);
    }).catch(error => this.#markLost(managed, String(error)));
    return true;
  }

  #retainTerminalNotice(managed: ManagedAgent, value: unknown): void {
    if (!value || typeof value !== "object" || managed.actorId) return;
    const notice = value as AgentTerminalNotice;
    const receipt = managed.finalAnswer ?? readFinalAnswerReceipt(managed.runDirectory, managed.id);
    if (notice.code !== "FABRIC_TARGET_TERMINAL" || notice.targetId !== managed.id ||
        !receipt || notice.finalAnswerReceiptId !== receipt.id || typeof notice.messageId !== "string" ||
        !/^[a-zA-Z0-9_-]{1,200}$/.test(notice.messageId) || !["steer", "followUp"].includes(notice.delivery)) return;
    if (managed.terminalNoticeSeen?.has(notice.messageId)) return;
    const admission = readTerminalAdmission(managed.runDirectory, notice.messageId);
    if (!admission || admission.delivery !== notice.delivery) return;
    if (!terminalControlRefusalProven(managed.runDirectory, admission, managed.id)) return;
    // Worker event fields cannot select the recipient. Verify supplied attribution
    // against the original trusted admission, then route only that admitted sender.
    if (notice.sender !== undefined && !terminalSenderMatches(notice.sender, admission.sender)) return;
    const attributed: AgentTerminalNotice = { code: "FABRIC_TARGET_TERMINAL", targetId: managed.id,
      finalAnswerReceiptId: receipt.id, messageId: notice.messageId, delivery: admission.delivery,
      ...(admission.sender ? { sender: admission.sender } : {}) };
    // Save BEFORE routing: a failed sender route cannot erase the refusal.
    this.#terminalNoticeOutbox.retain(managed.runDirectory, attributed);
    if (admission.delivery === "followUp" && /^[0-9a-f-]{36}$/.test(notice.messageId)) {
      const file = followUpFile(managed.runDirectory, notice.messageId);
      if (fs.existsSync(file)) {
        const state = settleFollowUp(file, "cancelled");
        releaseFollowUpPayload(file);
        const delivery = this.#followUps.get(managed.id)?.get(notice.messageId);
        if (delivery) delivery.state = state;
        this.#clearFollowUpTimer(notice.messageId);
      }
    }
    (managed.terminalNoticeSeen ??= new Set()).add(notice.messageId);
  }

  #refuseUnreadTerminalControls(managed: ManagedAgent): void {
    if (!managed.finalAnswer || managed.actorId) return;
    let lines: string[];
    try { lines = fs.readFileSync(path.join(managed.runDirectory, "steer.jsonl"), "utf8").split("\n"); }
    catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return; throw error; }
    for (const line of lines) {
      if (!line.trim()) continue;
      const entry = JSON.parse(line) as AgentSteerEntry;
      if ((entry.type !== "steer" && entry.type !== "follow_up") || !/^[a-zA-Z0-9_-]{1,200}$/.test(entry.id)) continue;
      const admission = readTerminalAdmission(managed.runDirectory, entry.id);
      if (!admission) continue;
      if (!terminalControlRefusalProven(managed.runDirectory, admission, managed.id)) continue;
      // Close does not prove non-consumption. Only child discard ACKs and locked
      // unforwarded/absent-row proofs qualify; ambiguous forwarded rows survive.
      this.#retainTerminalNotice(managed, {
        code: "FABRIC_TARGET_TERMINAL", targetId: managed.id, messageId: entry.id,
        delivery: admission.delivery,
        finalAnswerReceiptId: managed.finalAnswer.id, ...(admission.sender ? { sender: admission.sender } : {}),
      });
    }
  }

  #routeTerminalNotices(managed: ManagedAgent): void {
    this.#terminalNoticeOutbox.route(this.#ownedRunDirectory(managed));
  }

  #actorWorkerGone(managed: ManagedAgent, recheck = false): boolean {
    if (!managed.actorId || managed.hosted || managed.transport.kind !== "process" || !managed.ownProcess) return false;
    // ownProcess is absent throughout replacement creation, and stays absent
    // after an UNKNOWN launch. Even cached old proof has no authority in that gap.
    const transport = managed.transport;
    const identity = this.#workerIdentities.get(transport);
    if (!identity || managed.ownProcess.pid !== identity.pid || !Number.isSafeInteger(identity.pid) || identity.pid <= 1 || identity.pid === process.pid) return false;
    // A proof collected before native reconciliation cannot discharge its join.
    if (recheck) delete managed.workerGone;
    if (managed.workerGone === transport) return true;
    try { process.kill(identity.pid, 0); }
    catch (error) {
      // EPERM and every other probe error are unknown, not permission to compare births.
      if ((error as NodeJS.ErrnoException).code === "ESRCH") managed.workerGone = transport;
      return managed.workerGone === transport;
    }
    const current = processStartTime(identity.pid);
    if (identity.startTime?.trim() && current?.trim() && current !== identity.startTime) managed.workerGone = transport;
    return managed.workerGone === transport;
  }

  /** Transfer normal Windows terminal admission before ANY primary-death release scan. */
  #fenceNativeTerminalAdmission(managed: ManagedAgent, record?: AgentRunRecord): boolean {
    if (managed.finalAnswer || managed.transport.kind !== "process" || process.platform !== "win32" ||
        !managed.transport.waitForClose || managed.launchCancelled || managed.transport.lostContact?.() || managed.lostContact) return false;
    const candidate = record ?? readRecord(managed.statusFile);
    if (candidate?.id !== managed.id || !terminalWorkerResult(candidate)) return false;
    // Existing lost-worker/debt custody keeps its intentional RUN-only proof
    // path. A normal terminal path stays fenced until the captured close/stop
    // joins or a rejected/bounded join is reconciled with fresh host proof.
    managed.nativeAdmissionFenced = true;
    return true;
  }

  /** A leader's death forbids replay, but never substitutes for the whole native/tree join. */
  async #settleGoneActorWorker(managed: ManagedAgent, record: AgentRunRecord | undefined): Promise<boolean> {
    // A recorded stop or teardown owns local settlement even when host identity also proves death,
    // except an actor that abandoned this run: its live descendant may finish after actor.stop,
    // but a later primary/whole-tree exit must still settle the unresumable run as lost.
    if (readRunStopIntent(managed.runDirectory) !== undefined && !managed.abandoned) return false;
    // An unattributed lifecycle close/abort still cannot manufacture a pre-existing actor-loss verdict.
    if ((managed.stopRequested && managed.workerGoneBeforeStop !== managed.transport) || !this.#actorWorkerGone(managed)) return false;
    // Preserve genuine terminal results; only missing/recoverable transport outcomes become loss.
    // Like #retryStartup, a window refusal outranks incidental auth/transport diagnostics.
    if (this.#fenceNativeTerminalAdmission(managed, record)) return false;
    // Nonterminal primary loss releases only RUN, even while its tree remains live.
    this.#releaseProvenGone();
    // Primary loss is not a stop request: descendants may still own the native
    // session, including after actor abandonment. Observe their voluntary exit
    // before joining; #drainExecution would otherwise actively kill that tree.
    // The existing close wake/status monitor retries this bounded observation.
    try {
      if (!managed.executionExited &&
          await this.#transportAliveUntil(managed.transport, Date.now() + TRANSPORT_EXIT_GRACE_MS)) return true;
      if (terminalWorkerResult(record)) return false;
      await this.#drainExecution(managed);
    } catch { return true; }
    if (!managed.executionExited) return true;
    await this.#captureWorktree(managed);
    if (managed.settled) return true;
    // Stop or teardown intent may arrive while the loss observer joins the tree.
    // Recheck after the last await, before publishing a synthetic loss verdict. An actor's
    // abandoned run remains eligible for this loss settlement: it cannot be resumed.
    if (readRunStopIntent(managed.runDirectory) !== undefined && !managed.abandoned) return false;
    // Final publication may race the join. Do not replace a committed success (or
    // genuine worker failure) with the earlier running/missing snapshot's loss.
    const joined = readRecord(managed.statusFile);
    const result = joined && terminalWorkerResult(joined)
      ? this.#withTransportMetadata(joined, managed) as AgentRunResult
      : { ...failedRecord(managed, "failed", "Actor worker is proven gone; execution was lost and will not be automatically relaunched"),
        startedAt: joined?.startedAt ?? record?.startedAt ?? Date.now() };
    if (!terminalWorkerResult(joined)) {
      // Synchronous host checkpoint, before status/result publication on BOTH
      // the monitor and fallback paths. A failed barrier leaves the same joined
      // execution pending for the next observation; never publish then fence.
      try { if (managed.onActorRunLost?.() === false) return true; }
      catch { return true; }
      managed.actorRunLost = true;
      if (!managed.statusTraceRenameFailed) writeRecord(managed.statusFile, result);
    }
    this.#settle(managed, result);
    return true;
  }

  async #monitor(managed: ManagedAgent, timeoutMs: number, deadline = Date.now() + timeoutMs + TRANSPORT_EXIT_GRACE_MS): Promise<void> {
    // Process retries share admission's absolute deadline, not a fresh post-launch budget.
    let firstObservedDeadAt: number | undefined;
    let finishingDeadline: number | undefined;
    let watchedTransport: AgentTransportHandle | undefined;
    let nativeClosePending = false;
    let wake: (() => void) | undefined;
    while (!managed.settled) {
      // A detached durable hosted run is re-attached by the next host.
      if (managed.hosted?.detached) return;
      if (managed.transport !== watchedTransport) {
        const transport = watchedTransport = managed.transport;
        nativeClosePending = false;
        void transport.closed?.then(() => {
          if (managed.transport !== transport) return;
          // An earlier monitor failure may have left only lost-contact custody.
          // This exact current close is an event to recheck host PID/birth proof,
          // never proof by itself and never permission to publish an actor result.
          if (managed.actorId) this.#releaseProvenGone();
          if (managed.settled) return;
          nativeClosePending = true;
          wake?.();
        }, () => { /* notification is not exit proof */ });
      }
      if (managed.launchCancelled) {
        // Cancellation owns the verdict. Keep observing the SAME handle after
        // a refused bounded stop, rather than running retries/deadline verdicts
        // or turning a failed stop acknowledgement into terminal failure.
        try {
          const lost = uncheckedExternalExit(managed.transport)
            ? "external transport has no checked exit contract" : managed.transport.lostContact?.();
          if (lost !== undefined) {
            this.#markLost(managed, lost);
            this.#failCancelledObservation(managed);
            return;
          }
          if (!await this.#transportAliveUntil(managed.transport, Date.now() + TRANSPORT_EXIT_GRACE_MS * 7)) {
            // False liveness is only a reason to retry the checked stop/drain;
            // its exact close/tree contract still owns exit and settlement.
            await this.#stop(managed.id, false, false);
            if (managed.settled) return;
          }
        } catch (error) {
          this.#markLost(managed, error instanceof Error ? error.message : String(error));
          this.#failCancelledObservation(managed, error);
        }
        await delay(managed.transport.livenessPollIntervalMs ?? AGENT_STATUS_POLL_INTERVAL_MS);
        continue;
      }
      this.#drainLifecycle(managed);
      if (this.#observeFinalAnswer(managed)) {
        // The receipt freezes input; result observers still join the owned-tree
        // drain before settlement, completion callbacks, and permit release.
        await managed.finalAnswerCompletion;
        await this.#drainExecution(managed);
        this.#drainLifecycle(managed);
        this.#refuseUnreadTerminalControls(managed);
        this.#routeTerminalNotices(managed);
        return;
      }
      const snapshot = readRecord(managed.statusFile);
      const record = !managed.actorId && snapshot?.status === "running" && snapshot.finishingAt !== undefined
        ? { ...snapshot, status: "finishing" as const } : snapshot;
      this.#checkFollowUps(managed, record);
      if (record) {
        this.#observeProgress(managed, record);
        // Compare with the published UI projection: status() may already have
        // refreshed latestRecord from the same disk record.
        const previous = managed.latestUiRecord;
        managed.latestRecord = compactUiRecord(record);
        if (
          !previous ||
          previous.updatedAt !== record.updatedAt ||
          previous.status !== record.status ||
          previous.runnerSessionId !== record.runnerSessionId ||
          previous.currentTool !== record.currentTool
        ) {
          managed.latestUiRecord = managed.latestRecord;
          this.#invalidateUiList();
        }
      }
      if (await this.#settleGoneActorWorker(managed, record)) {
        if (managed.settled) return;
        await delay(AGENT_STATUS_POLL_INTERVAL_MS);
        continue;
      }
      if (managed.recursive) this.#nestedAgents(managed);
      this.#pruneRetainedUiRecords();
      if (record?.runnerSessionId) {
        managed.runnerSessionId = record.runnerSessionId;
      }
      if (record && terminalStatuses.has(record.status)) {
        // A terminal file can race an explicit stop or its tree-helper outcome.
        // Join the bounded stop before settlement can transfer native admission.
        if (managed.stopRequested && managed.transport.kind === "process") await this.#stopManagedTransport(managed);
        if (await this.#resumeStopped(managed, record, deadline)) continue;
        // A relaunch that failed is terminal: no fallback launch may run after it.
        if (!managed.relaunchFailure && await this.#retryStartup(managed, record, deadline)) continue;
        // A stop can cancel an already-launched retry: never publish its predecessor's stale record.
        if (managed.transport !== watchedTransport) continue;
        if (await this.#settleGoneActorWorker(managed, record)) {
          if (managed.settled) return;
          await delay(AGENT_STATUS_POLL_INTERVAL_MS);
          continue;
        }
        // Terminal publication may precede a worker's final native-session flush.
        // Give normal process exit a bounded observation window before stop():
        // on Windows SIGTERM is destructive, not a cooperative flush request.
        const nativeWindowsClose = managed.transport.kind === "process" && process.platform === "win32" &&
          managed.transport.waitForClose && !managed.launchCancelled &&
          !managed.transport.lostContact?.() && !managed.lostContact;
        if (managed.actorId) {
          // Actor settlement is main's early terminal/native-join contract:
          // publish the result before a Windows close helper joins.
          if (managed.transport.kind === "process" && !nativeWindowsClose) {
            await this.#waitForTransportExit(managed, Date.now() + TRANSPORT_EXIT_GRACE_MS);
          }
        } else {
          if (managed.transport.kind === "process" && !nativeWindowsClose) {
            const graceMs = record.status === "completed"
              ? managed.transport.finishingGraceMs ?? TRANSPORT_EXIT_GRACE_MS : TRANSPORT_EXIT_GRACE_MS;
            await this.#waitForTransportExit(managed, Date.now() + graceMs);
          }
          if (nativeWindowsClose) {
            // A live worker gets natural grace, then exact stop before the close
            // bound starts. Captured primary exit instead starts that bound now:
            // it is not close/tree proof and never bypasses an explicit stop join.
            const graceMs = record.status === "completed"
              ? managed.transport.finishingGraceMs ?? TRANSPORT_EXIT_GRACE_MS : TRANSPORT_EXIT_GRACE_MS;
            const transport = managed.transport;
            const exitedOrClosed = await this.#transportClosedUntil({
              ...transport,
              ...(transport.primaryExit && transport.closed
                ? { closed: Promise.race([transport.closed, transport.primaryExit]) } : {}),
            }, Date.now() + graceMs);
            if (!exitedOrClosed) await this.#stopManagedTransport(managed);
            await managed.transport.waitForClose!();
            await managed.processStop;
            if (!managed.executionExited) await this.#noteUnconfirmedExit(managed);
          }
        }
        if (!(managed.actorId && nativeWindowsClose)) await this.#drainExecution(managed);
        await this.#captureWorktree(managed);
        this.#settle(managed, this.#withTransportMetadata(managed.relaunchFailure ?? record, managed) as AgentRunResult);
        return;
      }
      // Do not run the monitor's periodic status/liveness timer in finishing.
      // Worker close (plus the verified tree receipt when available) wakes us;
      // the existing finite cleanup grace is the sole safety check.
      if (!managed.actorId && record?.status === "finishing" && managed.transport.kind === "process") {
        finishingDeadline ??= Date.now() + (managed.transport.finishingGraceMs ?? TRANSPORT_EXIT_GRACE_MS) * 2;
        await this.#waitForTransportExit(managed, finishingDeadline);
        const candidate = readRecord(managed.statusFile);
        if (candidate && terminalStatuses.has(candidate.status)) continue;
        // A worker can die after journaling native completion but before its
        // status write. Proven exit still takes the existing durable recovery
        // path; finishing is not a terminal result or a reason to skip it.
        if (managed.executionExited && !managed.stopRequested) {
          const failed = failedRecord(managed, "failed", "Agent transport exited without a result");
          if (await this.#resumeStopped(managed, failed, deadline)) { finishingDeadline = undefined; continue; }
          if (!managed.relaunchFailure && await this.#retryStartup(managed, failed, deadline)) {
            managed.lastRetriedTransportFailure = failed;
            finishingDeadline = undefined;
            continue;
          }
        }
        this.#markLost(managed, "finishing ended without a terminal worker outcome and execution-tree exit proof");
        this.#settle(managed, { ...record, status: "failed" });
        await this.#drainExecution(managed).catch(() => undefined);
        return;
      }
      if (!managed.actorId && record?.status === "finishing") {
        finishingDeadline ??= Date.now() + (managed.transport.finishingGraceMs ?? TRANSPORT_EXIT_GRACE_MS) * 2;
      }
      if (Date.now() >= (finishingDeadline ?? deadline)) {
        if (!managed.actorId && record?.status === "finishing") {
          // Publish before attempting another drain: even a hung/lost cleanup
          // cannot hide the terminal cause behind a perpetual finishing state.
          this.#markLost(managed, "finishing cleanup deadline expired without execution-tree exit proof");
          this.#settle(managed, { ...record, status: "failed" });
          await this.#drainExecution(managed).catch(() => undefined);
          return;
        }
        const caller = this.#stopIntentCaller("deadline");
        this.#persistStopIntent(managed, STOP_REASON_BY_PATH[caller.path], !managed.relaunchPending, caller);
        managed.stopRequested = true;
        await this.#stopWorkerRunner(managed);
        await this.#stopManagedTransport(managed);
        await this.#waitForTransportExit(managed);
        await this.#noteUnconfirmedExit(managed);
        const completed = readRecord(managed.statusFile);
        if (
          completed &&
          terminalStatuses.has(completed.status) &&
          completed.status !== "stopped"
        ) {
          await this.#captureWorktree(managed);
          this.#settle(
            managed,
            this.#withTransportMetadata(completed, managed) as AgentRunResult,
          );
          return;
        }
        if (managed.lastRetriedTransportFailure) {
          // The deadline fired mid-retry: the root cause is the dead transport
          // we were recovering from, not runaway wall time. Report that failure.
          await this.#captureWorktree(managed);
          this.#settle(
            managed,
            this.#withTransportMetadata(
              managed.lastRetriedTransportFailure,
              managed,
            ) as AgentRunResult,
          );
          return;
        }
        const timedOut = failedRecord(
          managed,
          "timed_out",
          `Agent timed out after ${timeoutMs}ms`,
        );
        // Deadline cancellation can publish a confirmed stopped receipt before
        // we synthesize the timeout verdict. Retain its native exit code only.
        if (completed?.status === "stopped" && completed.exitCode !== undefined) {
          timedOut.exitCode = completed.exitCode;
        }
        writeTimedOutStatusTrace(managed, timedOut);
        await this.#captureWorktree(managed);
        this.#settle(managed, timedOut);
        return;
      }
      const livenessPollIntervalMs =
        managed.transport.livenessPollIntervalMs ?? AGENT_STATUS_POLL_INTERVAL_MS;
      const livenessCheckedAt = Date.now();
      if (livenessCheckedAt - managed.lastLivenessCheckAt >= livenessPollIntervalMs) {
        managed.lastLivenessCheckAt = livenessCheckedAt;
        const alive = managed.actorId
          ? await managed.transport.isAlive()
          : await this.#transportAliveUntil(managed.transport, finishingDeadline ?? deadline);
        // A fallback may have joined and settled this exact execution while a
        // liveness RPC was blocked. Its late continuation owns no second verdict.
        if (managed.settled) return;
        if (!alive) {
          firstObservedDeadAt ??= livenessCheckedAt;
          if (livenessCheckedAt - firstObservedDeadAt >= TRANSPORT_EXIT_GRACE_MS) {
            if (managed.hosted) {
              if (managed.hosted.detached) return;
              const lost = managed.hosted.settleLost();
              this.#drainLifecycle(managed);
              await this.#captureWorktree(managed);
              this.#settle(managed, this.#withTransportMetadata(lost, managed) as AgentRunResult);
              return;
            }
            // Worker exit can precede the tree-helper/native-close join. The
            // explicit stop owns the no-result terminal status; joining it is
            // still mandatory, but absence during teardown is not run failure.
            if (managed.stopRequested && managed.transport.kind === "process") {
              await this.#stopManagedTransport(managed);
              managed.monitorYieldedToStop = true;
              // A stop that failed before this yield skipped publication; rerun
              // its exact drain so it settles stopped or failed, never hangs.
              if (managed.stopDrainFailure !== undefined && !managed.settled) void this.#stop(managed.id, false, managed.explicitStopRequested === true).catch(() => undefined);
              return;
            }
            const lost = managed.transport.lostContact?.();
            if (lost) {
              // Not an exit: never relaunched, retried or cleaned up automatically.
              this.#markLost(managed, lost);
              const failed = failedRecord(
                managed,
                "failed",
                `Lost track of the worker: ${lost}. Fabric does not relaunch it or delete its files.`,
              );
              writeLostContactStatusTrace(managed, failed);
              this.#settle(managed, failed);
              return;
            }
            const logSummary = summarizeRunLog(managed.runDirectory, 8);
            const stderr = (await managed.transport.readStderr?.())?.trim();
            const diagnostic = [logSummary ? `last run log: ${logSummary}` : undefined, stderr ? `worker stderr: ${stderr}` : undefined]
              .filter(Boolean).join("; ");
            const failed = failedRecord(
              managed,
              "failed",
              diagnostic
                ? `Agent transport exited without a result; ${diagnostic}`
                : "Agent transport exited without a result",
            );
            if (await this.#settleGoneActorWorker(managed, failed)) {
              if (managed.settled) return;
              await delay(AGENT_STATUS_POLL_INTERVAL_MS);
              continue;
            }
            if (await this.#resumeStopped(managed, failed, deadline)) continue;
            if (!managed.relaunchFailure && await this.#retryStartup(managed, failed, deadline)) {
              managed.lastRetriedTransportFailure = failed;
              continue;
            }
            if (managed.transport !== watchedTransport) continue;
            await this.#noteUnconfirmedExit(managed);
            const settled = (managed.relaunchFailure ?? failed) as AgentRunResult;
            if (!managed.statusTraceRenameFailed) writeRecord(managed.statusFile, settled);
            await this.#captureWorktree(managed);
            this.#settle(managed, settled);
            return;
          }
        } else {
          firstObservedDeadAt = undefined;
        }
      }
      if (nativeClosePending) { nativeClosePending = false; continue; }
      await new Promise<void>(resolve => {
        const timer = setTimeout(() => { wake = undefined; resolve(); }, AGENT_STATUS_POLL_INTERVAL_MS);
        wake = () => { clearTimeout(timer); wake = undefined; nativeClosePending = false; resolve(); };
      });
    }
  }

  /** Bounded worktree diff, captured once before settlement. */
  async #captureWorktree(managed: ManagedAgent): Promise<void> {
    if (!managed.worktree || managed.worktreeResult || managed.settled) return;
    // summarize() reports git failures as diffError; anything else leaves the result unset.
    const summary = await this.#worktrees.summarize(managed.id).catch(() => undefined);
    if (summary) managed.worktreeResult = summary;
  }

  #settle(managed: ManagedAgent, result: AgentRunResult): void {
    if (managed.settled) return;
    Object.assign(result, managed.launch.attribution);
    this.#fenceNativeTerminalAdmission(managed, result);
    if (managed.worktreeResult) result.worktreeResult = managed.worktreeResult;
    // Every terminal path (including explicit stop and lost transport) gets a
    // final unthrottled read before freezing the nested status tree.
    const nested = this.#nestedAgents(managed, true);
    if (nested.length > 0) result.nestedAgents = reconcileNestedAgents(nested, result);
    this.#retentionRevision++;
    // A cancelled registration never takes the ordinary custody-failure or
    // Windows early-publication path. Observation failure cannot settle it.
    if (managed.launchCancelled && !managed.executionExited) {
      const lost = managed.transport.lostContact?.() ?? managed.lostContact;
      if (lost !== undefined) this.#markLost(managed, lost);
      this.#failCancelledObservation(managed);
      return;
    }
    // An actor result resumes its same-session activation drain. Holding only
    // a parent concurrency permit would not fence that writer when capacity >1.
    if (managed.actorId && !managed.executionExited &&
        !(managed.transport.kind === "process" && process.platform === "win32" &&
          managed.transport.waitForClose && !managed.launchCancelled &&
          (!managed.transport.lostContact?.() || this.#hasNativeStopDebt(managed)))) {
      const lost = managed.transport.lostContact?.() ?? managed.lostContact;
      if (lost) this.#markLost(managed, lost);
      return;
    }
    // #722's custody-unconfirmed terminal outcome is an ordinary-task
    // supervisor result. Actors retain main's same-session publication fence.
    if (!managed.actorId) {
      const boundedStop = (result.status === "stopped" || result.status === "timed_out") && this.#hasNativeStopDebt(managed);
      if (!boundedStop && (managed.transport.kind === "process" && (!managed.executionExited || managed.processStopPending ||
          managed.lostContact || managed.transport.lostContact?.()))) {
        const reason = managed.lostContact ?? managed.transport.lostContact?.() ?? "owned execution exit was not confirmed";
        this.#markLost(managed, reason);
        let descendantsMayRemain = 1; // no census is not evidence of an empty tree
        try {
          const remaining = managed.transport.remainingDescendantCount?.();
          if (remaining !== undefined && Number.isSafeInteger(remaining) && remaining >= 0) descendantsMayRemain = Math.max(1, remaining);
        } catch { /* retain unknown census */ }
        const error = `custody unconfirmed: ${descendantsMayRemain} descendants may remain`;
        const now = Date.now();
        result = { ...result, status: "failed", error: `${error}; ${result.error ?? reason}`,
          errorCode: "CUSTODY_UNCONFIRMED",
          executionCustody: { state: "unconfirmed", descendantsMayRemain, reason },
          updatedAt: now, finishedAt: now };
      }
    }
    this.#drainLifecycle(managed);
    const lost = managed.transport.lostContact?.();
    if (lost) this.#markLost(managed, lost);
    const forcedCleanup = managed.actorId ? 0 : managed.transport.forcedCleanupCount?.() ?? 0;
    if (!managed.actorId && forcedCleanup > 0) {
      result.warnings = [...(result.warnings ?? []), `finished with forced cleanup of ${forcedCleanup} descendants`];
    }
    if (!managed.actorId && result.errorCode === "CUSTODY_UNCONFIRMED") {
      // The still-live worker owns status.json. Keep the immutable supervisor
      // outcome separately so a late finishing/completed write cannot revive it.
      writeRecord(path.join(managed.runDirectory, "custody-failure.json"), result);
    }
    if (!managed.actorId && managed.transport.kind === "process") {
      // Keep the worker's complete original record when its outcome agrees.
      // Supervisor-only attribution must not mutate the last retained result
      // when archival fails. Persist only a changed outcome or cleanup warning.
      const current = readRecord(managed.statusFile);
      if (!managed.statusTraceRenameFailed && (!current || current.status !== result.status || result.errorCode === "CUSTODY_UNCONFIRMED")) {
        writeRecord(managed.statusFile, result);
      } else if (!managed.statusTraceRenameFailed && current && forcedCleanup > 0) {
        writeRecord(managed.statusFile, { ...current, warnings: result.warnings ?? [] });
      }
    }
    if (managed.transport.kind === "process" && managed.lostContact &&
        (!managed.actorId || managed.admissionRelease)) {
      // Reporting a terminal result is allowed; releasing native admission is not.
      // An uncertain Windows tree can still contain untracked native descendants.
      // smarty-dev#9855: the permit is held, not lost: a later proof of exit releases it once.
      managed.heldPermit ??= once(managed.release);
      managed.release = () => {};
      this.#checkHeldPermits();
      queueMicrotask(() => this.#releaseProvenGone()); // after settlement completes below: deliver, then release
      // Event-driven (round 3): the current attempt's own close event re-checks; its pid record matches this transport.
      const transport = managed.transport;
      void transport.closed?.then(() => this.#releaseProvenGone(), () => this.#releaseProvenGone());
    }
    if (!managed.executionExited && !managed.finalAnswer && managed.transport.kind === "process" && process.platform === "win32" &&
        managed.transport.waitForClose && !managed.lostContact && !managed.launchCancelled) {
      // A completed host drain already joined and proved exit; do not reopen its release fence.
      // The logical result can precede native close. An existing stop is also
      // an ownership obligation, not a reason to omit the native release join.
      // This ownership outlives nativeReleasePending when close is unconfirmed.
      managed.nativeAdmissionFenced = true;
      const transport = managed.transport;
      const processStop = managed.processStop;
      const release = managed.release;
      managed.release = () => {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const pending = Promise.resolve().then(async () => {
          // Native events drive the normal path. One safety-net deadline uses
          // the existing stop/close budget; a hung join cannot hide RUN forever.
          const joined = await Promise.race([
            (async () => {
              await transport.waitForClose!();
              await processStop;
              if (managed.transport !== transport) return false;
              // Stop may have begun after settlement, while native close was pending.
              await managed.processStop;
              return managed.transport === transport;
            })(),
            new Promise<never>((_, reject) => {
              timer = setTimeout(() => reject(new Error("Worker exit confirmation timed out")), TRANSPORT_EXIT_GRACE_MS * 7);
            }),
          ]);
          if (timer) clearTimeout(timer);
          if (!joined) return;
          await this.#noteUnconfirmedExit(managed);
          if (managed.transport === transport && !managed.lostContact) {
            fs.rmSync(path.join(managed.runDirectory, "images.json"), { force: true });
            release();
          }
        }).catch(error => {
          if (managed.transport === transport) {
            // Eligibility is not proof. #markLost scans the same host PID/birth
            // path now, and subsequent admission/native events retry if alive.
            managed.nativeAdmissionReconcile = transport;
            this.#markLost(managed, error instanceof Error ? error.message : String(error));
          }
        }).finally(() => {
          if (timer) clearTimeout(timer);
          if (managed.nativeReleasePending === pending) delete managed.nativeReleasePending;
          this.#persistActorWorkerStopProof(managed);
          this.#retentionRevision++;
        });
        managed.nativeReleasePending = pending;
      };
    }
    if (!beginAgentSettlement(managed)) return;
    managed.questions?.abort(new Error("Agent run settled"));
    delete managed.taskCustodyIndex;
    managed.hosted?.close();
    // Images are transport inputs, not retained run artifacts. Startup retries
    // have finished by settlement, so remove the owner-only handoff file for
    // every terminal outcome even when retainRuns keeps the rest of the run.
    if (managed.executionExited || (!managed.finalAnswer && managed.actorId && process.platform === "win32" &&
        managed.transport.waitForClose && !managed.launchCancelled && !managed.transport.lostContact?.() && !managed.lostContact)) {
      fs.rmSync(path.join(managed.runDirectory, "images.json"), { force: true });
    }
    this.#emitLifecycle(managed, `run.${result.status}`, result.finishedAt ?? Date.now(), {
      status: result.status,
      data: {
        ...(result.runnerSessionId ? { runnerSessionId: result.runnerSessionId } : {}),
        ...(this.#fabricSessionId ? { fabricSessionId: this.#fabricSessionId } : {}),
      },
    });

    if (this.#budget) {
      this.#settleBudgetGap(managed, result);
      const summary = this.#budgetSummary();
      if (summary) result.budget = summary;
    }
    this.#observePresence(managed, result);
    const compactResult = compactUiRecord(result);
    managed.latestRecord = compactResult;
    managed.latestUiRecord = compactResult;
    if (result.nestedAgents) {
      managed.nestedSnapshot = result.nestedAgents.map((record) => compactUiRecord(record));
    }
    const stopIntent = readRunStopIntent(managed.runDirectory);
    if (stopIntent) result.stopIntent = stopIntent;
    if (this.#saveSettledResult(managed, result) && !managed.statusTraceRenameFailed) {
      try {
        // A native deadline receipt can settle before worker exit. Keep its fence
        // until both terminal status and native execution custody are resolved.
        writeJsonAtomic(managed.statusFile, result, { space: 2, durable: true });
        if (managed.executionExited) clearRunStopIntent(managed.runDirectory);
      } catch { /* retain stop intent and archive custody for the next recovery */ }
    }
    this.#pruneRetainedUiRecords();
    this.#invalidateUiList();
    const reported = this.#withTransportMetadata(result, managed) as AgentRunResult;
    finishAgentSettlement(managed, reported);
    delete managed.observation;
    this.#scheduleManagedPlacementTerminal(managed);
    managed.task = "";
    delete managed.lastRetriedTransportFailure;
    delete managed.relaunchFailure;
    this.#notifyBackgroundComplete(managed, reported);
  }

  #stageArchive(directory: string, result: AgentRunResult, kind: PendingRunArchive["kind"], recipient?: CompletionRecipient, actorOnly = true): void {
    const actorSessionFile = process.env.PI_FABRIC_ACTOR_SESSION_FILE;
    stageRunArchive(directory, { format: 1, kind, result, routePending: !actorOnly, ...(recipient ? { recipient } : {}),
      ...(actorSessionFile && result.spawner?.kind === "actor" ? { actorSessionFile, notify: this.config.notifyOnComplete, actorOnly } : {}) });
    if (actorSessionFile && result.spawner?.kind === "actor") new ActorChildCompletionStore(actorSessionFile).trackArchiveSource(result.id, directory);
  }

  #commitArchive(directory: string, result: AgentRunResult, kind: PendingRunArchive["kind"] = "settlement"): void {
    commitRunArchive(directory, kind);
    const sessionFile = process.env.PI_FABRIC_ACTOR_SESSION_FILE;
    if (sessionFile && result.spawner?.kind === "actor" && !fs.existsSync(path.join(directory, ARCHIVE_PENDING_FILE))) new ActorChildCompletionStore(sessionFile).releaseArchiveSource(result.id);
  }

  /** Retry retained full outcomes after the original manager exited. No worker is relaunched. */
  recoverPendingArchives(runDirectory?: string, expired: () => boolean = () => false): number {
    if (!retentionV2Enabled()) return this.#mainRecoverPendingArchives(runDirectory);
    if (this.#closing) return 0;
    const root = runDirectory ?? this.#runRoot;
    let walk = this.#archiveRecovery.get(root);
    if (!walk) {
      walk = this.#walkPendingArchives(root, !runDirectory);
      this.#archiveRecovery.set(root, walk);
    }
    let recovered = 0;
    // A yield is one directory entry, 64-KiB input chunk, or sink. Preserve
    // the DFS stack and input offset across both count and time interruptions.
    for (let entries = 0; entries < 128 && !expired(); entries++) {
      const step = walk.next();
      recovered += step.value ?? 0;
      if (step.done) { this.#archiveRecovery.delete(root); break; }
    }
    if (recovered) this.#invalidateUiList();
    return recovered;
  }

  // Windows scope cut: verbatim main 9387af87 implementation.
  #mainRecoverPendingArchives(runDirectory?: string): number {
    let recovered = 0;
    const visit = (directory: string, depth: number): void => {
      if (depth > 32 || !ownedStat(directory)?.isDirectory()) return;
      this.#terminalNoticeOutbox.recover(directory);
      const file = path.join(directory, ARCHIVE_PENDING_FILE);
      const ageReference = ownedStat(directory);
      if (ownedStat(file)?.isFile()) {
        try {
          for (const archive of readPendingRunArchives(directory)) {
            if (archive.routePending || archive.result?.id !== path.basename(directory)) continue;
            if (archive.actorSessionFile && archive.actorOnly && archive.result.spawner?.kind === "actor") {
              new ActorChildCompletionStore(archive.actorSessionFile).enqueue(archive.result, archive.result.spawner, archive.notify);
            } else if (archive.kind === "shutdown" && this.#onStoppedAtClose) this.#onStoppedAtClose([archive.result]);
            else if (archive.kind === "settlement" && this.#onSettled) this.#onSettled(archive.result, archive.recipient);
            else continue;
            commitRunArchive(directory, archive.kind);
            // Replaying an old result is not new worker activity. Removing its
            // custody marker must not reset the source's retention age and make
            // an already expired, durably archived run uncollectible at startup.
            const current = ownedStat(directory);
            if (ageReference && current?.dev === ageReference.dev && current.ino === ageReference.ino) {
              fs.utimesSync(directory, ageReference.atime, ageReference.mtime);
            }
            recovered++;
          }
        } catch { /* The persisted veto remains for the next recovery attempt. */ }
      }
      const nested = path.join(directory, "nested");
      if (ownedStat(nested)?.isDirectory()) for (const name of fs.readdirSync(nested)) visit(path.join(nested, name), depth + 1);
    };
    if (runDirectory) visit(runDirectory, 0);
    else if (ownedStat(this.#runRoot)?.isDirectory()) for (const name of fs.readdirSync(this.#runRoot)) visit(path.join(this.#runRoot, name), 0);
    return recovered;
  }


  *#walkPendingArchives(root: string, children: boolean): Generator<number> {
    const manager = this;
    function* visitChildren(directory: string, depth: number): Generator<number> {
      if (depth > 32 || !ownedStat(directory)?.isDirectory()) return;
      let cursor: fs.Dir | undefined;
      try {
        cursor = fs.opendirSync(directory);
        let entry: fs.Dirent | null;
        while ((entry = cursor.readSync())) {
          yield 0;
          if (entry.isDirectory()) yield* visit(path.join(directory, entry.name), depth);
        }
      } catch { /* Unknown sources retain their custody marker. */ }
      finally { try { cursor?.closeSync(); } catch { /* retry next sweep */ } }
    }
    function* recover(directory: string): Generator<number> {
      manager.#terminalNoticeOutbox.recover(directory);
      const file = path.join(directory, ARCHIVE_PENDING_FILE);
      const ageReference = ownedStat(directory), pending = ownedStat(file);
      if (pending?.isFile()) {
        let fd: number | undefined;
        try {
          fd = fs.openSync(file, fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0));
          const identity = fs.fstatSync(fd);
          if (identity.dev !== pending.dev || identity.ino !== pending.ino) return;
          const chunks: Buffer[] = [];
          // Read at most the snapshotted length. A growing writer cannot
          // turn this slow-path record into an endless input stream.
          for (let offset = 0; offset < pending.size;) {
            const chunk = Buffer.allocUnsafe(Math.min(64 * 1024, pending.size - offset));
            const bytes = fs.readSync(fd, chunk, 0, chunk.length, offset);
            if (!bytes) return;
            chunks.push(chunk.subarray(0, bytes)); offset += bytes;
            yield 0;
          }
          fs.closeSync(fd); fd = undefined;
          const current = ownedStat(file);
          if (!current || current.dev !== pending.dev || current.ino !== pending.ino ||
              current.size !== pending.size || current.mtimeMs !== pending.mtimeMs || current.ctimeMs !== pending.ctimeMs) return;
          // Protocol records have no byte limit. Reading is chunked; parsing and
          // atomic sink discharge are one slow-path unit, never a permanent skip.
          const archives = parsePendingRunArchives(Buffer.concat(chunks).toString("utf8"));
          let expected: fs.Stats | undefined = current;
          const unchanged = () => {
            const stat = ownedStat(file);
            return stat && expected && stat.dev === expected.dev && stat.ino === expected.ino && stat.size === expected.size &&
              stat.mtimeMs === expected.mtimeMs && stat.ctimeMs === expected.ctimeMs;
          };
          for (const archive of archives) {
            yield 0;
            if (!unchanged()) break;
            try {
              if (archive.routePending || archive.result?.id !== path.basename(directory)) continue;
              if (archive.actorSessionFile && archive.actorOnly && archive.result.spawner?.kind === "actor") {
                new ActorChildCompletionStore(archive.actorSessionFile).enqueue(archive.result, archive.result.spawner, archive.notify);
              } else if (archive.kind === "shutdown" && manager.#onStoppedAtClose) manager.#onStoppedAtClose([archive.result]);
              else if (archive.kind === "settlement" && manager.#onSettled) manager.#onSettled(archive.result, archive.recipient);
              else continue;
              if (!unchanged()) break;
              commitRunArchive(directory, archive.kind);
              expected = ownedStat(file);
              const current = ownedStat(directory);
              if (ageReference && current?.dev === ageReference.dev && current.ino === ageReference.ino) fs.utimesSync(directory, ageReference.atime, ageReference.mtime);
              yield 1;
            } catch { /* One failed sink cannot discharge or starve the other. */ }
          }
        } catch { /* The persisted veto remains for the next recovery attempt. */ }
        finally { if (fd !== undefined) fs.closeSync(fd); }
      }
    }
    function* visit(directory: string, depth: number): Generator<number> {
      if (depth > 32 || !ownedStat(directory)?.isDirectory()) return;
      yield* recover(directory);
      // A changed/malformed ancestor record does not starve its descendants.
      yield* visitChildren(path.join(directory, "nested"), depth + 1);
    }
    if (children) yield* visitChildren(root, 0); else yield* visit(root, 0);
  }

  #saveSettledResult(managed: ManagedAgent, result: AgentRunResult): boolean {
    this.#observePresence(managed, result);
    try {
      const full = this.#withTransportMetadata(result, managed, false) as AgentRunResult;
      // The worker can still rewrite status.json during native teardown. Publish
      // our exact validated outcome to a manager-only file before dropping full
      // completion caches; a failed save retains the full retry/custody debt.
      const resultFile = path.join(managed.runDirectory, MANAGER_RESULT_FILE);
      const fingerprint = writePrivateJsonAtomic(resultFile, full);
      managed.settledResultFile = resultFile;
      managed.resultFingerprint = fingerprint;
      delete managed.resultCollected;
      if (managed.routeOutcome || this.#onSettled) this.#stageArchive(managed.runDirectory, full, "settlement", undefined, !managed.routeOutcome);
      managed.routeOutcome?.(result);
      this.#onSettled?.(full);
      if (managed.routeOutcome || this.#onSettled) this.#commitArchive(managed.runDirectory, full);
      else if (this.#onStoppedAtClose && !this.#closing) commitRunArchive(managed.runDirectory);
      if (managed.settlementSaveFailure) this.#retentionRevision++;
      delete managed.settlementSaveFailure;
      managed.settledSummary = {
        status: full.status, startedAt: full.startedAt, updatedAt: full.updatedAt, turns: full.turns, toolCalls: full.toolCalls,
        usage: { ...full.usage },
        ...(full.finishedAt !== undefined ? { finishedAt: full.finishedAt } : {}),
        ...(full.exitCode !== undefined ? { exitCode: full.exitCode } : {}),
        ...(full.error !== undefined ? { error: uiText(full.error, SETTLED_SUMMARY_ERROR_CHARS) } : {}),
      };
      // Main's terminal refusal reports the associated validated status; keep only that scalar.
      if (managed.finalAnswer) managed.finalAnswerStatus = full.status;
      this.#persistActorWorkerStopProof(managed);
      return true;
    } catch (error) {
      managed.settlementSaveFailure = {
        result: structuredClone(result),
        warning: `Terminal result save failed; run retained: ${error instanceof Error ? error.message : String(error)}`,
      };
      return false;
    } finally {
      this.#invalidateUiList();
    }
  }

  /** The manager's own exact terminal result file (no replacement/mutation/symlink). */
  #exactResultPresent(managed: ManagedAgent): boolean {
    const file = this.#ownedResultFile(managed);
    if (!file) return false;
    const result = readAuthenticatedRecord(file, file, managed.resultFingerprint);
    return result?.id === managed.id && terminalStatuses.has(result.status);
  }

  #canCollect(managed: ManagedAgent): boolean {
    if (!managed.executionExited || managed.processStopPending || (managed.actorId && managed.nativeReleasePending) ||
        this.#terminalNoticeOutbox.hasPending(this.#ownedRunDirectory(managed)) || managed.lostContact || hasUnresolvedWorker(this.#ownedRunDirectory(managed))) return false;
    if (uncheckedExternalExit(managed.transport)) return false;
    // Retry the durable full archive before asking its pending-marker collection veto.
    // Settlement compacts UI caches. Retry only the original full result, never those caches.
    if (managed.settlementSaveFailure &&
        !this.#saveSettledResult(managed, managed.settlementSaveFailure.result)) return false;
    return this.#exactResultPresent(managed) && !runTreeExitVeto(this.#ownedRunDirectory(managed), 0, undefined, true);
  }

  #notifyBackgroundComplete(managed: ManagedAgent, result: AgentRunResult): void {
    if (
      managed.background &&
      !managed.completionNotified &&
      !this.#closing &&
      this.config.notifyOnComplete &&
      this.#onBackgroundComplete
    ) {
      managed.completionNotified = true;
      try {
        this.#onBackgroundComplete(result);
      } catch { /* completion callback must not break the manager */ }
    }
  }

  #drainLifecycle(managed: ManagedAgent): void {
    let content: Buffer;
    try {
      content = fs.readFileSync(managed.lifecycleFile);
    } catch {
      return;
    }
    if (content.length < managed.lifecycleOffset) {
      managed.lifecycleOffset = 0;
      managed.lifecycleRemainder = Buffer.alloc(0);
    }
    if (content.length === managed.lifecycleOffset) return;
    const appended = content.subarray(managed.lifecycleOffset);
    managed.lifecycleOffset = content.length;
    const combined = Buffer.concat([managed.lifecycleRemainder, appended]);
    const finalNewline = combined.lastIndexOf(0x0a);
    if (finalNewline < 0) {
      managed.lifecycleRemainder = combined.length <= 64 * 1024 ? combined : Buffer.alloc(0);
      return;
    }
    managed.lifecycleRemainder = combined.subarray(finalNewline + 1);
    const complete = combined.subarray(0, finalNewline).toString("utf8");
    for (const line of complete.split("\n")) {
      if (!line.trim()) continue;
      try {
        const parsed = JSON.parse(line) as Record<string, unknown>;
        if (parsed.version !== 1 || typeof parsed.occurredAt !== "number") continue;
        if (parsed.event === "message.refused") {
          this.#noteAdmissionProgress(managed.id);
          this.#retainTerminalNotice(managed, parsed.data);
          continue;
        }
        if (parsed.event === "question") {
          this.#noteAdmissionProgress(managed.id);
          this.#routeChildQuestion(managed, parsed.data);
          continue;
        }
        if (parsed.event === "tokens.usage") {
          if (!Object.prototype.hasOwnProperty.call(parsed, "data")) continue;
          const usage = tokenUsagePayloadFromValue(parsed.data);
          if (usage) {
            this.#noteAdmissionProgress(managed.id);
            this.#onTokenUsage(managed, usage, parsed.occurredAt);
          }
          continue;
        }
        if (
          !isFabricLifecycleEventType(parsed.event) ||
          !parsed.event.startsWith("pi.")
        ) continue;
        this.#noteAdmissionProgress(managed.id);
        this.#emitLifecycle(
          managed,
          parsed.event,
          parsed.occurredAt,
          Object.prototype.hasOwnProperty.call(parsed, "data") ? { data: parsed.data } : {},
        );
      } catch {
        // Ignore malformed worker lifecycle records; status monitoring remains authoritative.
      }
    }
  }

  // Answer one routed child dialog through the steer channel. Without a router
  // (or on any router failure) the child gets a cancelled response.
  #routeChildQuestion(managed: ManagedAgent, data: unknown): void {
    if (typeof data !== "object" || data === null || typeof (data as { requestId?: unknown }).requestId !== "string") return;
    const question = data as Record<string, unknown>;
    const respond = (response: AgentChildQuestionResponse): void => {
      try {
        fs.appendFileSync(
          path.join(managed.runDirectory, "steer.jsonl"),
          `${JSON.stringify({ type: "ui_response", requestId: question.requestId, ...response, id: randomUUID(), ts: Date.now() })}\n`,
          { encoding: "utf8", mode: 0o600 },
        );
      } catch {
        // The worker's own deadline cancels the dialog if this write is lost.
      }
    };
    if (!managed.runnerAdapter.capabilities.questions) {
      respond({ cancelled: true });
      return;
    }
    void this.#askParent(managed, question).then((response) => {
      if (!managed.settled) respond(response);
    });
  }

  /** One routed dialog for a worker or hosted run; any failure cancels it. */
  #askParent(managed: ManagedAgent, question: Record<string, unknown>): Promise<AgentChildQuestionResponse> {
    if (!this.#onChildQuestion || managed.settled) return Promise.resolve({ cancelled: true });
    managed.questions ??= new AbortController();
    return this.#onChildQuestion({
      runId: managed.id,
      name: managed.actorName ?? managed.name,
      ...(managed.actorId ? { actorId: managed.actorId } : {}),
      question,
      signal: managed.questions.signal,
      onDecision: (decisionId) => {
        managed.questionDecisionId = decisionId;
        this.#invalidateUiList();
      },
    }).catch((): AgentChildQuestionResponse => ({ cancelled: true })).then((response) => {
      delete managed.questionDecisionId;
      this.#invalidateUiList();
      return response;
    });
  }

  #appendAttributedBudgetLedger(
    managed: ManagedAgent,
    tokens: number,
    cost: number,
  ): void {
    if (!this.#budget || (tokens <= 0 && cost <= 0)) return;
    appendBudgetLedger(this.#budget.file, {
      id: managed.id,
      depth: this.#currentDepth + 1,
      runner: managed.runner,
      ...(managed.actorId ? { actorId: managed.actorId } : {}),
      ...(managed.actorName ? { actorName: managed.actorName } : {}),
      cost,
      tokens,
      ts: Date.now(),
    });
    this.#budgetSummaryCache = undefined;
  }

  #onTokenUsage(
    managed: ManagedAgent,
    usage: FabricTokenUsagePayload,
    occurredAt: number,
  ): void {
    managed.usageEmitted.input += usage.input;
    managed.usageEmitted.output += usage.output;
    managed.usageEmitted.cacheRead += usage.cacheRead;
    managed.usageEmitted.cacheWrite += usage.cacheWrite;
    managed.usageEmitted.cost += usage.cost;
    this.#appendAttributedBudgetLedger(managed, usage.input + usage.output + usage.cacheRead + usage.cacheWrite, usage.cost);
    this.#emitLifecycle(managed, "tokens.usage", occurredAt, { data: usage });
  }

  #settleBudgetGap(managed: ManagedAgent, result: AgentRunResult): void {
    const total = result.usage;
    const residual = {
      input: Math.max(0, total.input - managed.usageEmitted.input),
      output: Math.max(0, total.output - managed.usageEmitted.output),
      cacheRead: Math.max(0, total.cacheRead - managed.usageEmitted.cacheRead),
      cacheWrite: Math.max(0, total.cacheWrite - managed.usageEmitted.cacheWrite),
      cost: Math.max(0, total.cost - managed.usageEmitted.cost),
    };
    const residualTokens =
      residual.input + residual.output + residual.cacheRead + residual.cacheWrite;
    this.#appendAttributedBudgetLedger(managed, residualTokens, residual.cost);
  }

  #emitLifecycle(
    managed: Pick<ManagedAgent, "id" | "name" | "actorId" | "actorName" | "runner">,
    event: FabricLifecycleEventType,
    occurredAt: number,
    options: { status?: string; data?: unknown } = {},
  ): void {
    if (event === "run.spawned" || event === "run.resumed") this.#noteAdmissionProgress(managed.id);
    if (!this.#onLifecycle) return;
    try {
      this.#onLifecycle({
        source: {
          id: managed.actorId ?? managed.id,
          name: managed.actorName ?? managed.name,
          kind: managed.actorId ? "actor" : "agent",
          rootId: this.#mainAgentId ?? managed.id,
          runner: managed.runner,
          ...(this.#hostId ? { ownerHostId: this.#hostId } : {}),
          ...(this.#identityId ? { ownerIdentityId: this.#identityId } : {}),
        },
        event,
        occurredAt,
        runId: managed.id,
        ...(options.status ? { status: options.status } : {}),
        ...(options.data === undefined ? {} : { data: options.data }),
      });
    } catch {
      // Lifecycle observers must not interrupt child execution or settlement.
    }
  }

  readonly #inheritedToolAllowlist = readChildToolAllowlist();

  #childTools(request: AgentRunRequest, runner: FabricRunnerAdapter, requiresFabricKernel = false): string[] {
    const tools = [...(request.tools ?? this.config.defaultTools)].filter(
      (tool) => tool !== "fabric_exec" &&
        (this.#inheritedToolAllowlist === undefined || this.#inheritedToolAllowlist.has(tool)),
    );
    const extensions = request.recursive === true
      ? true
      : (request.extensions ?? this.config.extensions);
    if (
      runner.capabilities.recursiveFabric &&
      (request.recursive || ((this.#fullCodeMode || requiresFabricKernel) && extensions))
    ) {
      tools.push("fabric_exec");
    }
    return [...new Set(tools)];
  }

  #budgetSummary(): FabricBudgetSummary | undefined {
    if (!this.#budget) return undefined;
    const now = Date.now();
    if (this.#budgetSummaryCache && now - this.#budgetSummaryCache.at < AGENT_STATUS_POLL_INTERVAL_MS) {
      return this.#budgetSummaryCache.value;
    }
    const { cost, tokens } = readBudgetLedger(this.#budget.file);
    const value = {
      limit: this.#budget.budget,
      spent: cost,
      remaining: Math.max(0, this.#budget.budget - cost),
      tokens,
    };
    this.#budgetSummaryCache = { at: now, value };
    return value;
  }

  async #resolveTransport(requested: FabricAgentTransport): Promise<AgentTransportAdapter> {
    // Session removal is not an execution-exit receipt for the separately
    // detached group. Until those adapters retain birth-safe outer custody,
    // fail closed rather than reintroducing a forced-session cleanup bypass.
    // Follow-up: smarty-dev#2566 (execution custody for session transports).
    if (requested !== "auto" && requested !== "process" && requested !== "sandbox") {
      throw new Error(`Fabric agent transport ${requested} is disabled: detached execution custody is not confirmed; use process`);
    }
    if (requested !== "auto") {
      const adapter = this.#transports.get(requested);
      if (!adapter || !(await adapter.available())) {
        throw new Error(`Fabric agent transport is unavailable: ${requested}`);
      }
      return adapter;
    }
    for (const kind of ["process"] as const) {
      const adapter = this.#transports.get(kind);
      if (adapter && (await adapter.available())) return adapter;
    }
    throw new Error("No Fabric agent transport is available");
  }

  #pruneRetainedUiRecords(): void {
    const settled = [...this.#runs.values()].filter((managed) => managed.settled);
    let handlesChanged = false;
    for (const managed of settled.slice(0, -MAX_RETAINED_RUN_HANDLES)) {
      if (managed.executionExited && !managed.settlementSaveFailure && !managed.processStopPending &&
          !this.#cleanupFinalizationPending.has(managed.id) && !this.#cleanupRunCustody.has(managed.runDirectory) && !this.#cleanupDeferred.has(managed.id) &&
          !(managed.actorId && managed.nativeReleasePending) && !managed.lostContact && !hasUnresolvedWorker(this.#ownedRunDirectory(managed)) &&
          !this.#terminalNoticeOutbox.hasPending(this.#ownedRunDirectory(managed)) &&
          !this.#pendingAbandonment.has(managed.id) && !this.#actorStopProofCustody(managed) &&
          (!this.#foregroundPrepared.has(managed.id) || this.#foregroundDelivered.has(managed.id))) {
        this.#runs.delete(managed.id);
        this.#forgetRunMetadata(managed.id);
        handlesChanged = true;
      }
    }
    const runs = [...this.#runs.values()];
    const recent = [
      ...runs.filter(managed => !managed.settled).reverse(),
      ...runs.filter(managed => managed.settled).reverse(),
    ];
    let bytes = 0, count = 0;
    for (const managed of recent) {
      const snapshots = new Set<object>([managed.latestRecord, managed.latestUiRecord, managed.nestedSnapshot]
        .filter((value): value is AgentRunRecord | AgentRunRecord[] => value !== undefined));
      const size = [...snapshots].reduce((total, record) => total + uiPayloadBytes(record), 0);
      if (size > 0 && count < MAX_RETAINED_UI_RUNS && bytes + size <= MAX_RETAINED_UI_SNAPSHOT_BYTES) {
        bytes += size;
        count++;
        continue;
      }
      // Legacy nested workers can remove their source directories. Preserve
      // that historical tree on disk before evicting its last cached copy.
      if (managed.nestedSnapshot && !managed.settledResultFile) {
        try {
          writeJsonAtomic(path.join(managed.runDirectory, MANAGER_NESTED_FILE),
            { id: managed.id, nestedAgents: managed.nestedSnapshot }, { durable: true });
          managed.nestedSnapshotSaved = true;
        } catch {
          // A failed preservation is a data/custody debt, not eviction authority.
          delete managed.latestRecord;
          delete managed.latestUiRecord;
          continue;
        }
      }
      // Snapshot eviction is not handle/execution eviction. API reads reload
      // disk records; admission, receipt fences and save/teardown debts stay owned.
      delete managed.latestRecord;
      delete managed.latestUiRecord;
      delete managed.nestedSnapshot;
      delete managed.nestedSnapshotAt;
    }
    if (handlesChanged) this.#invalidateUiList();
  }

  #invalidateUiList(): void {
    this.#uiListRevision++;
    this.#uiListCache = undefined;
    for (const listener of this.#uiListeners) {
      try {
        listener();
      } catch {
        // UI observers must not interrupt agent state transitions.
      }
    }
  }

  #requireRun(id: string): ManagedAgent {
    const managed = this.#runs.get(id);
    if (!managed) {
      const previous = this.#previousRuns.get(id)?.summary;
      if (previous) {
        throw new Error(`Fabric agent ${previous.name} (${id}) is ${previous.status}: ${previous.error ?? "no error"}; it has no running target`);
      }
      throw new Error(`Unknown Fabric agent: ${id}`);
    }
    return managed;
  }

  #observePresence(managed: ManagedAgent, record: AgentRunRecord): void {
    // Retain only fixed-size observed counters, even when the detailed preview is
    // evicted. Status and settlement observations also close gaps between polls.
    const seen = managed.observedProgress;
    if (record.turns > seen.turns) seen.turns = record.turns;
    if (record.toolCalls > seen.toolCalls) seen.toolCalls = record.toolCalls;
    for (const key of ["input", "output", "cacheRead", "cacheWrite", "cost"] as const) {
      if (record.usage[key] > seen.usage[key]) seen.usage[key] = record.usage[key];
    }
    const model = record.model ?? managed.presence.model;
    const thinking = record.thinking ?? managed.presence.thinking;
    const runnerSessionId = record.runnerSessionId ?? managed.presence.runnerSessionId;
    managed.presence = {
      status: record.status,
      // A supervisor-synthesized stop/failure or a retry must not restart the presence clock.
      startedAt: Math.min(managed.presence.startedAt, record.startedAt), updatedAt: record.updatedAt,
      ...(record.finishedAt !== undefined ? { finishedAt: record.finishedAt } : {}),
      ...(record.finishingAt !== undefined ? { finishingAt: record.finishingAt } : {}),
      ...(model ? { model } : {}),
      ...(thinking ? { thinking } : {}),
      ...(runnerSessionId ? { runnerSessionId } : {}),
      ...(record.currentTool ? { currentTool: uiText(record.currentTool, 256) } : {}),
    };
  }

  /** Explicit whitelist: adding a result/diagnostic field to a handle must not enlarge presence. */
  #presenceMetadata(info: AgentHandleInfo): Omit<AgentPresenceInfo, "startedAt" | "updatedAt" | "turns" | "toolCalls" | "usage"> {
    return {
      id: info.id, name: info.name, status: info.status, runner: info.runner, transport: info.transport, cwd: info.cwd,
      ...(info.kernel ? { kernel: info.kernel } : {}),
      ...(info.model ? { model: info.model } : {}),
      ...(info.thinking ? { thinking: info.thinking } : {}),
      ...(info.actorId ? { actorId: info.actorId } : {}),
      ...(info.actorName ? { actorName: info.actorName } : {}),
      ...(info.spawner ? { spawner: info.spawner } : {}),
      ...(info.capabilityRequirements ? { capabilityRequirements: [...info.capabilityRequirements] } : {}),
      ...(info.capabilityDigest ? { capabilityDigest: info.capabilityDigest } : {}),
      ...(info.recursive ? { recursive: true } : {}),
      ...(info.residency ? { residency: info.residency } : {}),
      ...(info.sessionId ? { sessionId: info.sessionId } : {}),
      ...(info.runnerSessionId ? { runnerSessionId: info.runnerSessionId } : {}),
      ...(info.attachCommand ? { attachCommand: info.attachCommand } : {}),
      ...(info.branch ? { branch: info.branch } : {}),
      ...(info.worktree ? { worktree: info.worktree } : {}),
      ...(info.finalAnswerReceipt ? { finalAnswerReceipt: { ...info.finalAnswerReceipt } } : {}),
    };
  }

  #presenceInfo(managed: ManagedAgent): AgentPresenceInfo {
    const observed = managed.presence;
    const finishing = !managed.settled && !managed.actorId && managed.transport.kind === "process" &&
      (managed.finalAnswer !== undefined || terminalStatuses.has(observed.status) ||
        (observed.status === "running" && observed.finishingAt !== undefined));
    // Worker terminal time is not supervisor settlement time while native close is owed.
    const { finishedAt: _finishedAt, ...pending } = observed;
    return {
      id: managed.id, name: managed.name, runner: managed.runner, transport: managed.transport.kind, cwd: managed.cwd,
      ...(managed.kernel ? { kernel: managed.kernel } : {}),
      residency: managed.residency,
      ...(managed.model ? { model: managed.model } : {}),
      ...(managed.thinking ? { thinking: managed.thinking } : {}),
      ...(managed.actorId ? { actorId: managed.actorId } : {}),
      ...(managed.actorName ? { actorName: managed.actorName } : {}),
      ...(managed.spawner ? { spawner: managed.spawner } : {}),
      ...(managed.capabilityRequirements ? { capabilityRequirements: [...managed.capabilityRequirements] } : {}),
      ...(managed.capabilityDigest ? { capabilityDigest: managed.capabilityDigest } : {}),
      ...(managed.recursive ? { recursive: true } : {}),
      ...(managed.runnerSessionId ? { runnerSessionId: managed.runnerSessionId } : {}),
      ...(managed.transport.sessionId ? { sessionId: managed.transport.sessionId } : {}),
      ...(managed.transport.attachCommand ? { attachCommand: managed.transport.attachCommand } : {}),
      ...(managed.branch ? { branch: managed.branch } : {}),
      ...(managed.worktree ? { worktree: managed.worktree } : {}),
      ...(finishing ? { ...pending, status: "finishing" as const } : observed),
      turns: managed.observedProgress.turns, toolCalls: managed.observedProgress.toolCalls,
      usage: { ...managed.observedProgress.usage },
      ...(managed.finalAnswer ? { finalAnswerReceipt: { id: managed.finalAnswer.id, recordedAt: managed.finalAnswer.recordedAt } } : {}),
      ...(managed.mainAgentId ? { mainAgentId: managed.mainAgentId } : {}),
      ...(managed.fabricSessionId ? { fabricSessionId: managed.fabricSessionId } : {}),
      ...(managed.launch.placementAdmission ? {
        placementRunId: managed.launch.placementAdmission.placementRunId,
        placementKind: managed.launch.placementAdmission.placementKind,
        placementHost: managed.launch.placementAdmission.placementHost,
        expectedSeconds: managed.launch.placementAdmission.expectedSeconds,
      } : {}),
    };
  }

  #handleInfo(managed: ManagedAgent, status: AgentHandleInfo["status"]): AgentHandleInfo {
    const model = managed.latestRecord?.model ?? managed.model;
    const thinking = managed.latestRecord?.thinking ?? managed.thinking;
    const info: AgentHandleInfo = {
      ...managed.runRoute,
      ...managed.launch.attribution,
      ...(managed.timeoutNote ? { timeoutNote: managed.timeoutNote } : {}),
      ...((managed.modelPolicyWarnings?.length || managed.transport.warnings?.length)
        ? { warnings: [...new Set([...(managed.modelPolicyWarnings ?? []), ...(managed.transport.warnings ?? [])])] }
        : {}),
      id: managed.id,
      name: managed.name,
      ...(managed.promptSha256 ? { promptSha256: managed.promptSha256 } : {}),
      ...(managed.promptBytes !== undefined ? { promptBytes: managed.promptBytes } : {}),
      ...(managed.promptPath ? { promptPath: managed.promptPath } : {}),
      ...(managed.inputSha256 ? { inputSha256: managed.inputSha256 } : {}),
      ...(managed.inputBytes !== undefined ? { inputBytes: managed.inputBytes } : {}),
      status,
      runner: managed.runner,
      ...(managed.kernel ? { kernel: managed.kernel } : {}),
      transport: managed.transport.kind,
      ...(managed.transport.fabricRelease ? { fabricRelease: managed.transport.fabricRelease } : {}),
      ...(managed.transport.cgroup ? { cgroup: managed.transport.cgroup } : {}),
      cwd: managed.cwd,
      ...(managed.residency === "durable" ? { residency: "durable" as const } : {}),
      ...(model ? { model } : {}),
      ...(managed.modelReason !== undefined ? { modelReason: managed.modelReason } : {}),
      ...policyRecordFields(managed.latestRecord?.modelPolicy ?? managed.modelPolicy),
      ...(thinking ? { thinking } : {}),
      ...(managed.requestedThinking ? { requestedThinking: managed.requestedThinking } : {}),
      ...(managed.actorId ? { actorId: managed.actorId } : {}),
      ...(managed.actorName ? { actorName: managed.actorName } : {}),
      ...(managed.spawner ? { spawner: managed.spawner } : {}),
      ...(managed.capabilityRequirements
        ? { capabilityRequirements: [...managed.capabilityRequirements] }
        : {}),
      ...(managed.capabilityDigest ? { capabilityDigest: managed.capabilityDigest } : {}),
      ...(managed.recursive ? { recursive: true } : {}),
      ...(managed.runnerSessionId ? { runnerSessionId: managed.runnerSessionId } : {}),
      ...(managed.transport.sessionId ? { sessionId: managed.transport.sessionId } : {}),
      ...(managed.transport.attachCommand
        ? { attachCommand: managed.transport.attachCommand }
        : {}),
      ...(managed.branch ? { branch: managed.branch } : {}),
      ...(managed.worktree ? { worktree: managed.worktree } : {}),
    };
    return this.#withCleanupStatus(managed.id, info);
  }

  // Retain a bounded tree even when legacy workers removed their nested run
  // directories. Terminal-owner reconciliation prevents cached active ghosts.
  #nestedAgents(managed: ManagedAgent, force = false): AgentRunRecord[] {
    if (managed.nestedSnapshot === undefined && managed.nestedSnapshotSaved) {
      const saved = managed.settledResultFile
        ? this.#readResult(managed)
        : readRecord(path.join(managed.runDirectory, MANAGER_NESTED_FILE));
      if (saved?.id === managed.id && Array.isArray(saved.nestedAgents) && saved.nestedAgents.length > 0) {
        managed.nestedSnapshot = saved.nestedAgents.map(record => compactUiRecord(record));
      }
    }
    const now = Date.now();
    const needsInitialDiscovery =
      managed.nestedSnapshot === undefined &&
      fs.existsSync(path.join(managed.runDirectory, "nested"));
    if (
      !force &&
      !needsInitialDiscovery &&
      managed.nestedSnapshotAt !== undefined &&
      now - managed.nestedSnapshotAt < NESTED_SNAPSHOT_POLL_MS
    ) {
      const snapshot = managed.nestedSnapshot;
      this.#pruneRetainedUiRecords();
      return snapshot ? structuredClone(snapshot) : [];
    }
    managed.nestedSnapshotAt = now;
    const discovered = readNestedAgents(managed.runDirectory);
    if (discovered.length > 0) {
      managed.nestedSnapshot = discovered;
      this.#invalidateUiList();
    }
    const snapshot = managed.nestedSnapshot;
    this.#pruneRetainedUiRecords();
    return snapshot ? structuredClone(snapshot) : [];
  }

  /** Public terminal status is a supervisor outcome, never a worker candidate. */
  #publicRecord(record: AgentRunRecord, managed: ManagedAgent): AgentRunRecord {
    if (managed.actorId || managed.transport.kind !== "process" || managed.settled ||
        !(terminalStatuses.has(record.status) || (record.status === "running" && record.finishingAt !== undefined))) return record;
    const { finishedAt: _finishedAt, ...pending } = record;
    return { ...pending, status: "finishing" };
  }

  #withTransportMetadata(record: AgentRunRecord, managed: ManagedAgent, includeSaveFailure = true): AgentRunRecord {
    // Settlement freezes the authenticated nested tree. Later worker snapshots
    // cannot enrich it, and collected summaries deliberately carry no tree.
    const observedNested = managed.settled ? [] : this.#nestedAgents(managed,
      terminalStatuses.has(record.status));
    const nestedAgents = reconcileNestedAgents(observedNested.length > 0 ? observedNested : record.nestedAgents ?? [], record);
    const budget = this.#budgetSummary();
    const { logFile: _logFile, nestedAgents: _nestedAgents, ...safeRecord } = record;
    const model = record.model ?? managed.model;
    const thinking = record.thinking ?? managed.thinking;
    const runnerSessionId = record.runnerSessionId ?? managed.runnerSessionId;
    return {
      ...safeRecord,
      ...managed.launch.attribution,
      ...(managed.timeoutNote ? { timeoutNote: managed.timeoutNote } : {}),
      ...(managed.finalAnswer ? { finalAnswerReceipt: { id: managed.finalAnswer.id, recordedAt: managed.finalAnswer.recordedAt } } : {}),
      ...managed.runRoute,
      ...(managed.lostContact ? { lostContact: managed.lostContact } : {}),
      ...((record.warnings?.length || managed.modelPolicyWarnings?.length || managed.transport.warnings?.length || (includeSaveFailure && managed.settlementSaveFailure))
        ? { warnings: [...new Set([...(record.warnings ?? []), ...(managed.modelPolicyWarnings ?? []), ...(managed.transport.warnings ?? []),
          ...(includeSaveFailure && managed.settlementSaveFailure ? [managed.settlementSaveFailure.warning] : [])])] }
        : {}),
      ...(managed.promptSha256 ?? record.promptSha256 ? { promptSha256: managed.promptSha256 ?? record.promptSha256 } : {}),
      ...((managed.promptBytes ?? record.promptBytes) !== undefined
        ? { promptBytes: managed.promptBytes ?? record.promptBytes } : {}),
      ...(managed.promptPath ?? record.promptPath ? { promptPath: managed.promptPath ?? record.promptPath } : {}),
      ...(managed.inputSha256 ?? record.inputSha256 ? { inputSha256: managed.inputSha256 ?? record.inputSha256 } : {}),
      ...((managed.inputBytes ?? record.inputBytes) !== undefined
        ? { inputBytes: managed.inputBytes ?? record.inputBytes } : {}),
      ...((managed.promptRetentionDropped || record.promptRetentionDropped)
        ? { promptRetentionDropped: true } : {}),
      ...((managed.promptRetentionMismatch || record.promptRetentionMismatch)
        ? { promptRetentionMismatch: true } : {}),
      cwd: managed.cwd,
      ...(managed.launch.placementAdmission ? {
        placementRunId: managed.launch.placementAdmission.placementRunId,
        placementKind: managed.launch.placementAdmission.placementKind,
        placementHost: managed.launch.placementAdmission.placementHost,
        expectedSeconds: managed.launch.placementAdmission.expectedSeconds,
      } : {}),
      runner: managed.runner,
      ...(managed.kernel ? { kernel: managed.kernel } : {}),
      ...(managed.transport.fabricRelease ? { fabricRelease: managed.transport.fabricRelease } : {}),
      ...(managed.transport.cgroup ? { cgroup: managed.transport.cgroup } : {}),
      ...(managed.residency === "durable" ? { residency: "durable" as const } : {}),
      ...(managed.temporaryDirectory ? { temporaryDirectory: managed.temporaryDirectory } : {}),
      logFile: path.join(managed.runDirectory, "events.jsonl"),
      ...(nestedAgents.length > 0 ? { nestedAgents } : {}),
      ...(budget ? { budget } : {}),
      ...(model ? { model } : {}),
      ...(managed.modelReason !== undefined ? { modelReason: managed.modelReason } : {}),
      ...policyRecordFields(record.modelPolicy ?? managed.modelPolicy),
      ...(thinking ? { thinking } : {}),
      ...(managed.requestedThinking ? { requestedThinking: managed.requestedThinking } : {}),
      ...(managed.actorId ? { actorId: managed.actorId } : {}),
      ...(managed.actorName ? { actorName: managed.actorName } : {}),
      ...(managed.spawner ? { spawner: managed.spawner } : {}),
      ...(managed.capabilityRequirements
        ? { capabilityRequirements: [...managed.capabilityRequirements] }
        : {}),
      ...(managed.capabilityDigest ? { capabilityDigest: managed.capabilityDigest } : {}),
      ...(managed.recursive ? { recursive: true } : {}),
      ...(runnerSessionId ? { runnerSessionId } : {}),
      ...(this.#mainAgentId ? { mainAgentId: this.#mainAgentId } : {}),
      ...(this.#fabricSessionId ? { fabricSessionId: this.#fabricSessionId } : {}),
      ...(managed.transport.sessionId ? { sessionId: managed.transport.sessionId } : {}),
      ...(managed.transport.attachCommand
        ? { attachCommand: managed.transport.attachCommand }
        : {}),
      ...(managed.branch ? { branch: managed.branch } : {}),
      ...(managed.worktree ? { worktree: managed.worktree } : {}),
      ...(managed.worktreeResult ? { worktreeResult: managed.worktreeResult } : {}),
      ...(record.blockedOn && managed.questionDecisionId
        ? { blockedOn: { ...record.blockedOn, decisionId: managed.questionDecisionId } }
        : {}),
    };
  }
}
