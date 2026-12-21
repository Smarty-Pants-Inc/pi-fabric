import { copyFabricPrincipal, type FabricPrincipal } from "../fabric-provenance.js";
import type { FabricMessageSender } from "../protocol.js";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { writeFileAtomic, syncPathNamespace, requireNamespaceBarrier, syncPathNamespaceDurable, namespaceKey, syncDirectoryChain } from "../core/atomic-write.js";
import { meshEventsNotDurable } from "./not-durable.js";
import { FabricIdempotencyKeyReusedError } from "./control-idempotency.js";
import { readJsonlPage } from "../log-tail.js";
import { diagnostics } from "../core/diagnostics.js";
import { ensureDefaultMeshArchive, MeshArchive, MeshArchiveLookupUnavailableError, MeshArchiveRecoveryChanged, MESH_ARCHIVE_CONFIG, type MeshArchiveEntry, type MeshArchiveRecoveryPlan } from "./archive.js";
import { createKeyedGroupHoldTiming, type MarkFencePhase, type StateFenceCallback } from "./sqlite-holds.js";
import { consumeInitialMeshLockAdmission, initialMeshLockAdmissionActive, withInitialMeshLockAcquisition, delay, errorCode, type MeshLock, type MeshStoreContext } from "./mesh-lock.js";
import type { LockTimingContext } from "./commit-stats.js";
import { jsonClone } from "./state-file.js";
import { RecoveryReader, type RecoveryHint, type RecoveryReadCost } from "./recovery-reader.js";
import { verifiedRemove } from "../storage/verified-remove.js";
import { prepareKeyedPublishNamespace, prepareReceiptNamespace, receiptDirectoryBarrier, type ReceiptNamespace, type KeyedPublishPrefix, type LiveNamespaceBarrier } from "./receipt-namespace.js";

// Mesh events (smarty-dev#6477 L0): publish, publishBatch, dedupe receipts, the live log, its
// compaction, archive coupling and recovery, and cursor reads.

// smarty-dev#10391: stop a catch-up prefix at either bound so other writers can interleave.
// Check elapsed time between events: one synchronous append/fsync or scheduler stall cannot
// be preempted. SQLite ownership fences already release per event; these cap the outer .lock.
export const BRIDGE_BATCH_MAX_EVENTS = 32;
export const BRIDGE_BATCH_MAX_MS = 50;

// Keyed group commit: the fairness cap on one hold. At most this many queued keyed publishes join
// one hold, and no further one is admitted once admission has run this long. Each event still pays
// its own file barriers, so the cap bounds how long other processes wait for `.lock`.
export const KEYED_GROUP_MAX_EVENTS = 8;
export const KEYED_GROUP_MAX_ADMIT_MS = 250;

export interface MeshIdentity {
  id: string;
  name: string;
  kind: "main" | "actor" | "agent";
  sessionId?: string;
  /** Set only by the admitting mesh bridge, after its sender/ownership checks. */
  verified?: "bridge";
}

export interface MeshEvent {
  /** Runtime-captured originating principal; not an event.data field. */
  principal?: FabricPrincipal | undefined;
  /** Recorded at publication, never reconstructed from retained event payloads. */
  verification?: "mesh" | "bridge";
  id: string;
  sequence: number;
  /** Host-only once-publication identity; the provider namespaces trusted component keys. */
  dedupeKey?: string;
  /** Host-computed semantic body hash; never authority supplied by the wire. */
  dedupeFingerprint?: string;
  topic: string;
  kind: string;
  from: MeshIdentity;
  to?: string;
  text?: string;
  data?: unknown;
  /** Set on events appended through a scoped external grant (`pi-fabric mesh post`). */
  origin?: "external";
  untrusted?: true;
  grantId?: string;
  /** Set on events released from a pending schedule; the event id is the schedule id. */
  scheduled?: { dueAt: number; key?: string };
  /** Host-stamped authority of the publishing process; absent from older builds and grant posts. */
  sender?: FabricMessageSender;
  createdAt: number;
}

export interface MeshPublishInput {
  /** Host-internal fixed event id (a released schedule keeps its schedule id). */
  id?: string;
  /** Host-internal provenance fields (upstream grants, schedules and sender stamps). */
  origin?: "external";
  untrusted?: true;
  grantId?: string;
  scheduled?: { dueAt: number; key?: string };
  sender?: FabricMessageSender;
  /** A tighter per-event byte ceiling than the store's own. */
  maxEventBytes?: number;
  topic: string;
  /** Host-only durable publication receipt; model-authored provider calls cannot supply it. */
  dedupeKey?: string;
  /** Host-computed body hash for a keyed publication; exactly 64 lowercase hex characters. */
  dedupeFingerprint?: string;
  /** Host-only durability fence; batches share this barrier across their prefix. */
  durable?: boolean;
  kind?: string;
  from: MeshIdentity;
  to?: string;
  text?: string;
  /** Checked under the lock before admission. */
  signal?: AbortSignal | undefined;
  /** Host-only relay metadata. */
  principal?: FabricPrincipal | undefined;
  /** A function receives commit time under the lock. Fixed data is encoded before the lock. */
  data?: unknown;
  /**
   * Host-only admission check (smarty-dev#6729): runs under `.lock`, inside `fence`, where a
   * `data` stamp runs, before anything is written; a throw refuses the event. It lets a caller
   * whose data does not depend on commit time keep a commit-time check and still have its
   * envelope encoded before the lock.
   */
  admit?: () => void;
  /**
   * Host-only (smarty-dev#6477 R20): runs the commit step, from the `data` stamp through the live
   * append, inside a caller's synchronous fence (the bridge's state write fence), under `.lock`.
   * A fence that throws before running it leaves nothing appended.
   */
  fence?: <T>(commit: StateFenceCallback<T>) => T;
}

export interface MeshTailResult {
  events: MeshEvent[];
  nextOffset: number;
  /** The cursor just past each event, from the same read (so a reader can stop at any event). */
  cursors?: number[];
}

interface EventReadInput {
  after?: number;
  topic?: string;
  to?: string;
  limit?: number;
}

const TOPIC_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$/;
const DEFAULT_MAX_EVENT_LOG_BYTES = 64 * 1024 * 1024;
const DEFAULT_RETAINED_EVENT_LOG_BYTES = 16 * 1024 * 1024;
const DEFAULT_DEDUPE_RECEIPT_TTL_MS = 7 * 24 * 60 * 60 * 1000;
const DEFAULT_MAX_DEDUPE_RECEIPTS = 100_000;
const DEDUPE_CAPACITY_HEADROOM_SLACK = 10_000;
/** Admission eviction frees this share of the cap (1/20: a 95% low-water mark), not one slot: a full
 * receipt scan then buys room for the next ~5% of new keys instead of being paid by every publish at the cap. */
const DEDUPE_EVICTION_BATCH_DIVISOR = 20;
/** Capacity eviction removes at most this many receipts per `.lock` hold: candidates are judged
 * off-lock, then each hold re-validates and removes a bounded prefix, so no hold scales with the store. */
const DEDUPE_EVICTION_SLICE = 256;
/** Deferred admissions one publish may run before it is refused as full: a defensive bound for a store that
 * other writers keep refilling, or whose removals do not take. Each round otherwise frees room or finds it. */
const DEDUPE_RELIEF_MAX_ROUNDS = 8;
const DEDUPE_RECEIPT_NAME = /^[a-f0-9]{64}\.json$/;
const DEDUPE_INTENT_NAME = /^[a-f0-9]{64}\.pending\.json$/;
/** One slot per key, receipt and intent alike; `settled` are the receipts with no intent (eviction candidates). */
const dedupeNames = (names: readonly string[]): { count: number; settled: string[] } => {
  const keys = new Set(names.filter(name => DEDUPE_INTENT_NAME.test(name)).map(name => name.slice(0, -".pending.json".length)));
  const pending = keys.size;
  const settled = names.filter(name => DEDUPE_RECEIPT_NAME.test(name) && !keys.has(name.slice(0, -".json".length)));
  return { count: pending + settled.length, settled };
};
/** A receipt judged off-lock: its identity was captured before its age was read. */
interface DedupeEvictionCandidate { file: string; key: string; stat: fs.Stats; createdAt: number; sequence: number }
/** The same inode, unchanged since it was judged: a replaced or refreshed receipt is never removed. */
const sameJudgedReceipt = (current: fs.Stats, judged: fs.Stats): boolean => current.isFile() &&
  current.dev === judged.dev && current.ino === judged.ino && current.size === judged.size &&
  current.mtimeMs === judged.mtimeMs && current.ctimeMs === judged.ctimeMs;
/** Thrown under `.lock` by a full admission BEFORE this publish has written anything (no sequence, no intent):
 * the publish releases `.lock`, runs the bounded eviction and admits again. Never escapes a publish. */
class DedupeCapacityDeferred extends Error {
  constructor() { super("Mesh dedupe admission deferred to bounded eviction"); this.name = "DedupeCapacityDeferred"; }
}
/** A capacity pass's outcome: receipts it removed, and whether its last count left room for a key. */
interface DedupeRelief { removed: number; room: boolean }
/** One capacity pass per root (and bounds) in this process; deferred publishers join it. */
const dedupeRelief = new Map<string, Promise<DedupeRelief>>();
/** Replays in this process answered from a receipt and not confirmed yet, by receipt path (any store, any root). */
const replaysAwaitingConfirmation = new Map<string, Set<() => boolean>>();
/** The last locked listing's count, beside (never inside) `event-receipts`. */
const DEDUPE_CENSUS_FILE = "dedupe-census.json";
/** One locked listing admits new keys without another for at most this many reserved sequences. It is also
 * the most that can be admitted after a change no writer made (a restore) before the next real count. */
const DEDUPE_CENSUS_CREDIT = 256;
const EVENT_READ_PAGE_BYTES = 4 * 1024 * 1024;
const EVENT_READ_CHUNK_BYTES = 64 * 1024;
/** First read of the live log's last line (see #readLastEventSequence). */
const LAST_LINE_PROBE_BYTES = 16 * 1024;

const EVENT_LOG_SHORT_READ = "FABRIC_MESH_EVENT_LOG_SHORT_READ";
/** A window at the live log's end could not be read in full: the file ended before it, so its
 * size moved after it was sampled. Nothing is concluded from such a window, and nothing is cut. */
const eventLogShortRead = (): Error => Object.assign(
  new Error("Mesh event log ended before a sampled window could be read; nothing was truncated"),
  { code: EVENT_LOG_SHORT_READ });
// Line ends remembered from recent read({ after }) scans: enough for every reader near the log head.
const READ_HINT_LINES = 128;
const CURSOR_OFFSET_BASE = 2 ** 32;
/** A tail cursor's live-log generation: it changes when the log is rewritten. */
export const meshCursorGeneration = (cursor: number): number => Math.floor(cursor / CURSOR_OFFSET_BASE);
/** The cursor at the start of a generation's log. */
export const meshCursorAtStart = (generation: number): number => generation * CURSOR_OFFSET_BASE;

interface PreparedLiveCatchUp {
  dir: string;
  after: number;
  identity: string;
  entries: MeshArchiveEntry[];
}

const atomicWrite = (filePath: string, value: unknown, maxBytes = Number.POSITIVE_INFINITY): void => {
  // Compact: the file is rewritten under the mesh lock on every write, and indenting made it 22%
  // larger and slower to serialize (smarty-dev#2004).
  const serialized = JSON.stringify(value);
  if (Buffer.byteLength(serialized, "utf8") > maxBytes) {
    throw new Error(`Fabric mesh state exceeds ${maxBytes} bytes`);
  }
  writeFileAtomic(filePath, serialized);
};

/** A transport-owned outbox, staged durably before append and settled before compaction.
 * Ready rows own their event bytes independently of the retained live log. */
interface MeshEventOutboxRow {
  format: 1;
  scope: string;
  event: MeshEvent;
  liveOffset?: number;
  generation?: number;
  archiveDir?: string;
}

const outboxDirectory = (root: string, scope: string): string =>
  path.join(root, "event-outbox", createHash("sha256").update(scope).digest("hex"));
const outboxName = (event: MeshEvent): string => `${String(event.sequence).padStart(24, "0")}.json`;
const OUTBOX_NAME = /^\d{24}\.json$/;

interface MeshDedupeIntent {
  dedupeKey: string;
  reservedSequence: number;
  eventId: string;
  /** Byte offset captured before the live append; it makes recovery a direct read. */
  liveOffset: number;
  /** Captured before append: removing/changing archive configuration cannot authorize retry. */
  archiveDir?: string;
}

/** Durability work a single publish runs AFTER `.lock` is released and before it resolves
 * (smarty-dev#6477 E1). Set by the committed hold only; a failed attempt never sets it. */
interface AfterUnlock {
  finish?: (() => Promise<void> | void) | undefined;
  /** Set with `finish` when `finish` is the live barrier followed by this receipt step: a batch
   * runs one barrier for all its events, then each receipt step in order (smarty-dev#6729). */
  receipt?: (() => Promise<void> | void) | undefined;
  /** Keyed publication: the receipt namespace prepared before `.lock` (fresh leaf barriers inside). */
  namespace?: ReceiptNamespace | undefined;
}

/**
 * A keyed append's stage boundaries (group commit). Alone, a commit runs straight through them with
 * each barrier paid in place. In a group the driver stops every member at each boundary and pays the
 * directory barrier the stage owes ONCE for all of them, before any member starts the next stage:
 *   anchor   negative index entries renamed; next: their shard barrier, then the intents
 *   intent   intents renamed; next: the `event-receipts` barrier (the crash fence), then the archive
 *   appended archived, address durable, live line appended and archive committed; next: one live barrier
 *   receipt  receipt renamed; next: the `event-receipts` barrier, then the intent unlink
 *   unlinked intent unlinked; next: the `event-receipts` barrier
 */
type KeyedStage =
  | { stage: "anchor"; bytes: number }
  | { stage: "intent" }
  | { stage: "appended"; live: LiveNamespaceBarrier | undefined }
  | { stage: "receipt" }
  | { stage: "unlinked" };
/** A commit's steps. A group passes each member its planned live offset when it resumes from `anchor`. */
type CommitSteps<T> = Generator<KeyedStage, T, number | undefined>;

/** Runs a commit straight through, every barrier paid in place: the ungrouped publish path. */
const runSteps = <T>(steps: CommitSteps<T>): T => {
  for (let next = steps.next(); ; next = steps.next()) if (next.done) return next.value;
};

/** A keyed publish waiting for, or committed by, a group hold (see EventLog.#commitGroup). */
interface KeyedGroupMember {
  input: MeshPublishInput;
  after: AfterUnlock;
  start: StateFenceCallback<CommitSteps<MeshEvent>>;
  steps?: CommitSteps<MeshEvent>;
  at?: KeyedStage["stage"] | undefined;
  /** The live line's bytes (with its newline), known once the member reaches `anchor`. */
  bytes: number;
  live?: LiveNamespaceBarrier | undefined;
  deadline: number;
  outcome?: { event: MeshEvent } | { error: unknown };
  lead: boolean;
  turn: Promise<void>;
  wake: () => void;
}

/** One group hold's shared state. Members record the directory barriers they owe in a stage; the
 * driver pays each directory once, and a failed barrier fails exactly the members that owed it. */
interface KeyedGroup {
  prefixScope?: KeyedPublishPrefix | undefined;
  prefixArchiveDir?: string | undefined;
  /** Members admitted in this hold whose intents are not written yet (capacity counting). */
  uncounted: number;
  /** Receipts this hold's replays answered from, by path, still to be confirmed after release. The hold's
   * compaction confirms one first (true), or keeps it when that fails its replay (false). */
  replays: Map<string, () => boolean>;
  current?: KeyedGroupMember | undefined;
  owed: Map<string, { pay: () => void; members: Set<KeyedGroupMember> }>;
}

/** Thrown to a member that a failure earlier in its group's archive stage left unappended: its
 * planned live offset no longer holds, so it settles its own intent and starts again. */
class KeyedGroupRetry extends Error {
  constructor(cause: unknown) { super("Keyed group member is retried after an earlier member failed", { cause }); }
}

/** Linux only, and off with PI_FABRIC_KEYED_GROUP_COMMIT=0 (or off/false/no): every keyed publish
 * then commits alone, exactly as before. */
const keyedGroupCommitEnabled = (): boolean => process.platform === "linux" &&
  !["0", "off", "false", "no"].includes((process.env.PI_FABRIC_KEYED_GROUP_COMMIT ?? "").trim().toLowerCase());

/** The kernel's boot id, or undefined: never an estimate (two boots must never share a census). Without
 * it no census is read or written, and every new key takes the locked listing. */
const dedupeCensusBootId = (): string | undefined => {
  try {
    const boot = fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
    return /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(boot) ? boot : undefined;
  } catch { return undefined; }
};
/** Linux, and off with PI_FABRIC_DEDUPE_CENSUS=0 (or off/false/no). On any other platform, and with it off,
 * every admission keeps the off-lock grant and the locked listing, exactly as before. */
const dedupeCensusEnabled = (): boolean => process.platform === "linux" &&
  !["0", "off", "false", "no"].includes((process.env.PI_FABRIC_DEDUPE_CENSUS ?? "").trim().toLowerCase());

/** One off-lock observation, usable only in its initial publication hold. */
interface DedupeCapacityHeadroom {
  allowed: boolean;
  validate: () => void;
  invalidate: () => void;
  close: () => void;
}

// One live-log barrier per root, shared by every confirmation queued before it STARTS. A
// later append enqueues a new barrier, even while an earlier one is running (pi-fabric#550).
const eventBarriers = new Map<string, Promise<void>>();

/**
 * Test-only (smarty-dev#9313), off unless PI_FABRIC_TEST_PAUSE_AFTER_RESERVE names a file: a
 * publisher that has reserved its sequence writes `<file>.reserved` (the sequence) and then blocks,
 * still under `.lock` and before its append, until `<file>.go` exists (30 s at most). Production
 * never sets it; it opens the reservation-to-append window for a cross-process race test.
 */
const pauseAfterReserveForTest = (file: string, sequence: number): void => {
  fs.writeFileSync(`${file}.reserved`, String(sequence));
  const sleeper = new Int32Array(new SharedArrayBuffer(4));
  const deadline = Date.now() + 30_000;
  while (!fs.existsSync(`${file}.go`)) {
    if (Date.now() > deadline) throw new Error("PI_FABRIC_TEST_PAUSE_AFTER_RESERVE timed out");
    Atomics.wait(sleeper, 0, 0, 5);
  }
};

export class MeshDedupeRecoveryError extends Error {
  readonly retryable = true;
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "MeshDedupeRecoveryError";
  }
}

/** New keyed publication cannot fit without losing protected recovery evidence. */
export class MeshDedupeStoreFullError extends Error {
  readonly code = "FABRIC_MESH_DEDUPE_STORE_FULL";
  readonly retryable = true;
  constructor(readonly maxDedupeReceipts: number) {
    super(`Mesh dedupe store is full (${maxDedupeReceipts} keys); settle pending intents before publishing a new key`);
    this.name = "MeshDedupeStoreFullError";
  }
}

export interface EventLogOptions {
  maxEventLogBytes?: number;
  retainedEventLogBytes?: number;
  /** Receipt lifetime from publication; enforced at compaction/capacity pressure. Default 7 days. */
  dedupeReceiptTtlMs?: number;
  /** Hard cap on receipt/intent keys; protected pending intents can refuse new keys. Default 100,000. */
  maxDedupeReceipts?: number;
}

export class EventLog {
  readonly root: string;
  readonly maxEventBytes: number;
  readonly maxReadEvents: number;
  readonly #lock: MeshLock;
  readonly #eventsPath: string;
  readonly #counterPath: string;
  readonly #generationPath: string;
  readonly #maxEventLogBytes: number;
  readonly #retainedEventLogBytes: number;
  readonly #dedupeReceiptTtlMs: number;
  readonly #maxDedupeReceipts: number;
  readonly #censusPath: string;
  /** Highest reservation this store has read or written, including appends that left only an intent. */
  #reservationHighWater = 0;
  /**
   * Line ends (sequence, offset) that recent read({ after }) scans passed, by rising sequence. A
   * read starts at the last one at or below its cursor. One remembered point was not enough:
   * several readers at one cursor (a host's lifecycle subscriptions after a new event) moved it
   * past each other, and all but the first scanned the whole log again (smarty-dev#557).
   */
  #readHints: {
    generation: number; inode: number;
    lines: Array<{ sequence: number; offset: number }>;
    /** LRU boundaries of readers paused behind the recent-line window (e.g. steer grace). */
    anchors: Map<number, { sequence: number; offset: number }>;
  } | undefined;
  #oldestLive: { identity: string; sequence: number | undefined } | undefined;
  #preparedLiveCatchUp: PreparedLiveCatchUp | undefined;
  #outbox: { scope: string; committed: () => void; validate?: (event: MeshEvent) => void } | undefined;
  /** Keyed publishes of this store waiting for a group hold, oldest first; the head leads the next one. */
  readonly #groupQueue: KeyedGroupMember[] = [];
  #groupLeading = false;
  readonly #group: KeyedGroup = { uncounted: 0, owed: new Map(), replays: new Map() };
  #groupTiming?: ReturnType<typeof createKeyedGroupHoldTiming>;

  /** Host-only. Configure before opening any producers; detaching the transport never discards rows. */
  enableOutbox(scope: string, committed: () => void, validate?: (event: MeshEvent) => void): void {
    if (!scope || this.#outbox) throw new Error("Mesh event outbox is already configured or has no scope");
    this.#outbox = { scope, committed, ...(validate ? { validate } : {}) };
  }

  eventOutboxDirectory(scope: string): string { return outboxDirectory(this.root, scope); }

  #readOutbox(file: string, scope: string): MeshEventOutboxRow | undefined {
    let row: MeshEventOutboxRow;
    try { row = JSON.parse(fs.readFileSync(file, "utf8")) as MeshEventOutboxRow; }
    catch (error) { if (errorCode(error) === "ENOENT") return undefined; throw error; }
    if (row?.format !== 1 || row.scope !== scope || !row.event || typeof row.event.id !== "string" ||
      !Number.isSafeInteger(row.event.sequence) || row.event.sequence < 1 ||
      (row.liveOffset !== undefined && (!Number.isSafeInteger(row.liveOffset) || row.liveOffset < 0 ||
        !Number.isSafeInteger(row.generation) || row.generation! < 0)) ||
      (row.archiveDir !== undefined && (typeof row.archiveDir !== "string" || !path.isAbsolute(row.archiveDir))) ||
      file !== path.join(outboxDirectory(this.root, scope), outboxName(row.event))) {
      throw new Error("Invalid mesh event outbox row; retained for reconciliation");
    }
    return row;
  }

  #settleOutbox(file: string, row: MeshEventOutboxRow, archive?: MeshArchive): MeshEventOutboxRow | undefined {
    if (row.liveOffset === undefined) return row;
    const event = row.event;
    let live = false;
    const sameGeneration = row.generation === this.#readGeneration();
    let fd: number | undefined;
    try {
      if (!sameGeneration) throw new MeshDedupeRecoveryError("Mesh event outbox live anchor was rewritten; reconciliation required");
      fd = fs.openSync(this.#eventsPath, "r");
      // Another store (or a reload) may have a smaller maxEventBytes. The staged event, not
      // today's configured bound, determines its exact read window; never discard an older large event.
      const bytes = Buffer.allocUnsafe(Buffer.byteLength(JSON.stringify(event), "utf8") + 1);
      const count = fs.readSync(fd, bytes, 0, bytes.length, row.liveOffset);
      const end = bytes.subarray(0, count).indexOf(0x0a);
      if (end >= 0) {
        const found = JSON.parse(bytes.subarray(0, end).toString("utf8")) as MeshEvent;
        live = found.id === event.id && found.sequence === event.sequence;
        if (live && JSON.stringify(found) !== JSON.stringify(event)) {
          throw new MeshDedupeRecoveryError("Mesh event outbox envelope conflicts with its local commit");
        }
      }
    } catch (error) { if (errorCode(error) !== "ENOENT" && !(error instanceof SyntaxError)) throw error; }
    finally { if (fd !== undefined) fs.closeSync(fd); }
    if (live) this.#confirmEventFile(this.#eventsPath);
    else if (row.archiveDir !== undefined) {
      if (archive?.dir !== row.archiveDir) throw new MeshDedupeRecoveryError("Mesh event outbox archive is unavailable");
      const entry = archive.lookupEntry(event.sequence);
      if (entry?.event.id === event.id) {
        // A pending archive append is not proof of local publication. Ordinary reboot recovery
        // runs before this check; an overtaken/ambiguous append stays fenced, never sent speculatively.
        if (!entry.committed) throw new MeshDedupeRecoveryError(`Mesh event outbox ${event.id} requires archive reconciliation`);
        live = true;
      }
    }
    if (!live) {
      // Under .lock: the exact staged reservation has no complete live or committed archive event.
      // It never committed (or was not durable across a power loss); do not send a phantom event.
      fs.rmSync(file, { force: true });
      syncPathNamespace(path.dirname(file));
      return undefined;
    }
    const ready: MeshEventOutboxRow = { format: 1, scope: row.scope, event };
    writeFileAtomic(file, JSON.stringify(ready), { durable: true });
    return ready;
  }

  /** Before a live-log rewrite, settle EVERY scope, including rows left by another/closed store. */
  #settleOutboxes(archive?: MeshArchive): void {
    const directory = path.join(this.root, "event-outbox");
    let scopes: string[];
    try { scopes = fs.readdirSync(directory).filter(name => /^[a-f0-9]{64}$/.test(name)); }
    catch (error) { if (errorCode(error) === "ENOENT") return; throw error; }
    for (const name of scopes) {
      for (const entry of fs.readdirSync(path.join(directory, name)).filter(file => OUTBOX_NAME.test(file)).sort()) {
        const file = path.join(directory, name, entry);
        let scope: string;
        try { scope = (JSON.parse(fs.readFileSync(file, "utf8")) as MeshEventOutboxRow).scope; }
        catch (error) { if (errorCode(error) === "ENOENT") continue; throw error; }
        const row = this.#readOutbox(file, scope);
        if (row) this.#settleOutbox(file, row, archive);
      }
    }
  }

  /** One committed row in local sequence order. Network publication must run AFTER this releases .lock. */
  async nextOutboxEvent(scope: string): Promise<MeshEvent | undefined> {
    const directory = outboxDirectory(this.root, scope);
    const deadline = Date.now() + this.#lock.lockTimeoutMs;
    for (;;) {
      let names: string[];
      try { names = fs.readdirSync(directory).filter(name => OUTBOX_NAME.test(name)).sort(); }
      catch (error) { if (errorCode(error) === "ENOENT") return undefined; throw error; }
      if (!names.length) return undefined;
      const file = path.join(directory, names[0]!);
      const row = this.#readOutbox(file, scope);
      if (!row) continue;
      if (row.liveOffset === undefined) return jsonClone(row.event);
      // Prepare archive recovery off-lock, exactly as a normal append does. A reboot can promote
      // synced archive bytes whose live append was lost; never mistake them for an absent reservation.
      const archive = MeshArchive.fromRoot(this.root);
      const prepared = archive?.prepareRecovery(this.#readLastEventSequence());
      const catchUp = archive && this.#prepareLiveCatchUp(archive);
      try {
        const ready = await this.#lock.withLock(() => {
          if (archive && (archive.head()?.sequence ?? 0) < this.#readLastEventSequence() &&
            (!catchUp || catchUp.identity !== this.#liveLogIdentity())) throw new MeshArchiveRecoveryChanged();
          this.#repairEventLog();
          if (archive) this.#recoverArchive(archive, false, prepared, catchUp);
          const current = this.#readOutbox(file, scope);
          return current && this.#settleOutbox(file, current, archive);
        }, undefined, "publish");
        if (ready) return jsonClone(ready.event);
      } catch (error) {
        if (!(error instanceof MeshArchiveRecoveryChanged) || Date.now() >= deadline) throw error;
        await delay(0);
      }
    }
  }

  /** The scope's delivery-custody holder retires only an acknowledged immutable ready row. */
  ackOutboxEvent(scope: string, event: MeshEvent): void {
    const file = path.join(outboxDirectory(this.root, scope), outboxName(event));
    const row = this.#readOutbox(file, scope);
    if (!row) return;
    if (row.liveOffset !== undefined || row.event.id !== event.id) throw new Error("Mesh event outbox acknowledgement mismatch");
    // A confirmed transport publication, not an age/liveness judgment; .delivery custody owns retirement.
    fs.rmSync(file, { force: true });
    syncPathNamespace(path.dirname(file));
  }

  constructor(context: MeshStoreContext, options: EventLogOptions,
    readonly indexDeliveryBeforeAppend?: (event: MeshEvent) => void) {
    const { root, maxEventBytes } = context;
    this.root = root;
    this.maxEventBytes = maxEventBytes;
    this.maxReadEvents = context.maxReadEvents;
    this.#lock = context.lock;
    this.#eventsPath = path.join(root, "events.jsonl");
    this.#counterPath = path.join(root, "sequence");
    this.#generationPath = path.join(root, "generation");
    this.#censusPath = path.join(root, DEDUPE_CENSUS_FILE);
    this.#dedupeReceiptTtlMs = options.dedupeReceiptTtlMs ?? DEFAULT_DEDUPE_RECEIPT_TTL_MS;
    this.#maxDedupeReceipts = options.maxDedupeReceipts ?? DEFAULT_MAX_DEDUPE_RECEIPTS;
    if (!Number.isSafeInteger(this.#dedupeReceiptTtlMs) || this.#dedupeReceiptTtlMs < 1) {
      throw new Error("dedupeReceiptTtlMs must be a positive safe integer");
    }
    if (!Number.isSafeInteger(this.#maxDedupeReceipts) || this.#maxDedupeReceipts < 1) {
      throw new Error("maxDedupeReceipts must be a positive safe integer");
    }
    this.#maxEventLogBytes = Math.min(
      CURSOR_OFFSET_BASE - 1,
      Math.max(maxEventBytes + 2, Math.floor(options.maxEventLogBytes ?? DEFAULT_MAX_EVENT_LOG_BYTES)),
    );
    this.#retainedEventLogBytes = Math.min(
      this.#maxEventLogBytes - 1,
      Math.max(
        maxEventBytes + 1,
        Math.floor(options.retainedEventLogBytes ?? DEFAULT_RETAINED_EVENT_LOG_BYTES),
      ),
    );
  }

  #dedupePath(dedupeKey: string, suffix: string): string {
    return path.join(this.root, "event-receipts", createHash("sha256").update(dedupeKey).digest("hex") + suffix);
  }

  /** `durable`: the mesh.sync barrier, whose namespace step fails closed where there is none (win32). */
  #confirmEventFile(file: string, durable = false, syncNamespace?: LiveNamespaceBarrier): void {
    const fd = fs.openSync(file, process.platform === "win32" ? "r+" : "r");
    try {
      fs.fsyncSync(fd);
      const receipt = fs.fstatSync(fd);
      if (durable) syncPathNamespaceDurable(file, receipt, meshEventsNotDurable);
      else if (syncNamespace) syncNamespace(file, fd, receipt);
      else syncPathNamespace(file, receipt);
    } finally { fs.closeSync(fd); }
  }

  /** Fsync the live log and its namespace outside `.lock`. Group commit: callers whose append
   * completed before the barrier starts share one fsync (the jbd2 commit is the cost). A durable
   * caller joining a queued publish barrier gets the same barrier: the variants differ only where
   * sync() already refused, before any I/O. */
  #confirmEventsAfterRelease(durable = false): Promise<void> {
    const file = this.#eventsPath;
    const queued = eventBarriers.get(file);
    if (queued) return queued;
    const barrier = new Promise<void>((resolve, reject) => {
      setImmediate(() => {
        eventBarriers.delete(file);
        try { this.#confirmEventFile(file, durable); resolve(); }
        catch (error) { reject(error); }
      });
    });
    eventBarriers.set(file, barrier);
    return barrier;
  }

  /**
   * Durability barrier for events (smarty-dev#9313): resolves once every event committed to the
   * live log before the call, by any process on this root, is on disk. It is the same group-commit
   * barrier a durable publish uses: one fsync of events.jsonl and its namespace, outside `.lock`
   * (a queued barrier that has not started yet covers this call too). Archived events need nothing
   * more: each archive line is fdatasynced before its event goes live. No live log, no event.
   *
   * Resolves with `through`: the highest sequence COMMITTED to the live log (on a complete line)
   * when the barrier was requested, read before its fsync starts, so the fsync covers that line and
   * every line before it. Never the reservation counter (latestSequence): a publisher advances that
   * under `.lock` before it appends, so a reserved sequence may not be in the log yet
   * (pi-fabric#894). Zero when the live log holds no complete event. Undefined when that sequence
   * is unknown: the log shrank under this unlocked read (a repair cut a torn suffix in place). The
   * barrier still runs; a caller keeps its cursor and asks again.
   *
   * Fails closed with MeshEventsNotDurableError on a platform with no namespace barrier (win32),
   * before any I/O: neither the live log's renames nor the archive's new segments can be confirmed
   * there (pi-fabric#894 CODE_REVIEW), so no claim is made, even for an empty root.
   */
  async sync(): Promise<number | undefined> {
    requireNamespaceBarrier(meshEventsNotDurable);
    if (!fs.existsSync(this.#eventsPath)) return 0;
    // Sample first, then queue the barrier: a queued barrier has not started (it runs in a later
    // setImmediate), so its fsync begins after this read in every case.
    const through = this.#readCommittedSequence();
    await this.#confirmEventsAfterRelease(true);
    return through;
  }

  /** The live barrier stays after release. Receipt installation/removal reacquires .lock
   * and compares the intent identity: compaction or a retry may already have settled and
   * evicted it, or a new publication may now own this same key. Never resurrect a receipt. */
  #finishLiveReceipt(after: AfterUnlock, event: MeshEvent, intentPath: string, receiptPath: string): void {
    const finalizeReceipt = (): void => {
      let intent: MeshDedupeIntent;
      try { intent = JSON.parse(fs.readFileSync(intentPath, "utf8")) as MeshDedupeIntent; }
      catch (error) { if (errorCode(error) === "ENOENT") return; throw error; }
      if (intent.dedupeKey !== event.dedupeKey || intent.eventId !== event.id ||
          intent.reservedSequence !== event.sequence) return;
      // Unprepared (e.g. win32): exactly the previous writeFileAtomic + syncPathNamespace barriers.
      const syncDirectory = after.namespace && receiptDirectoryBarrier(after.namespace);
      writeFileAtomic(receiptPath, JSON.stringify(event), { durable: true, ...(syncDirectory ? { syncDirectory } : {}) });
      this.#removeDedupeIntent(intentPath, syncDirectory);
    };
    const receipt = (): Promise<void> => this.#lock.withLock(finalizeReceipt, undefined, "publish");
    after.receipt = receipt;
    after.finish = async () => {
      await this.#confirmEventsAfterRelease();
      await receipt();
    };
  }

  /** Pin the checked receipt through its file barrier; a legacy off-lock writer can still
   * replace either pathname during this CAS hold. Any mismatch preserves the recovery fence.
   * Windows needs the same file barrier, not an unsupported directory-fsync assumption. */
  #cleanupReceiptIntent(event: MeshEvent, intentPath: string): Promise<void> {
    return this.#lock.withLock(() => {
      const sameInode = (left: fs.Stats, right: fs.Stats): boolean =>
        left.dev === right.dev && left.ino === right.ino;
      try {
        const intentIdentity = fs.lstatSync(intentPath);
        if (!intentIdentity.isFile()) return;
        const intentText = fs.readFileSync(intentPath, "utf8");
        if (!sameInode(intentIdentity, fs.lstatSync(intentPath))) return;
        const intent = JSON.parse(intentText) as MeshDedupeIntent;
        if (intent.dedupeKey !== event.dedupeKey || intent.eventId !== event.id ||
            intent.reservedSequence !== event.sequence) return;
        const receiptPath = this.#dedupePath(intent.dedupeKey, ".json");
        const receiptIdentity = fs.lstatSync(receiptPath);
        if (!receiptIdentity.isFile()) return;
        // Open only once: validation and fsync must refer to this exact inode, never a
        // second pathname lookup's descriptor. A replaced receipt is never fsynced here.
        const fd = fs.openSync(receiptPath, process.platform === "win32" ? "r+" : "r");
        try {
          const sameReceipt = (stat: fs.Stats): boolean => stat.isFile() &&
            sameInode(receiptIdentity, stat) && stat.size === receiptIdentity.size;
          if (!sameReceipt(fs.fstatSync(fd))) return;
          const text = fs.readFileSync(fd, "utf8");
          const current = JSON.parse(text) as MeshEvent;
          if (current.dedupeKey !== intent.dedupeKey || current.id !== event.id ||
              current.sequence !== event.sequence || Buffer.byteLength(text, "utf8") !== receiptIdentity.size) return;
          // Size alone cannot detect an in-place rewrite. Reread at offset zero on the
          // pinned descriptor, and also check that its pathname still names that inode.
          const unchanged = (): boolean => {
            if (!sameReceipt(fs.fstatSync(fd))) return false;
            const bytes = Buffer.allocUnsafe(receiptIdentity.size);
            return fs.readSync(fd, bytes, 0, bytes.length, 0) === bytes.length &&
              bytes.equals(Buffer.from(text, "utf8")) && sameReceipt(fs.fstatSync(fd)) &&
              sameReceipt(fs.lstatSync(receiptPath));
          };
          if (!unchanged()) return;
          fs.fsyncSync(fd);
          if (!unchanged()) return;
          syncPathNamespace(receiptPath, receiptIdentity);
        } finally { fs.closeSync(fd); }
        // Close before unlink (Windows delete semantics). Recheck after that close too:
        // neither a replacement receipt nor a replacement reservation authorizes cleanup.
        const namedReceipt = fs.lstatSync(receiptPath);
        if (!sameInode(receiptIdentity, namedReceipt) || namedReceipt.size !== receiptIdentity.size ||
            fs.readFileSync(intentPath, "utf8") !== intentText) return;
        const namedIntent = fs.lstatSync(intentPath);
        if (!sameInode(intentIdentity, namedIntent)) return;
        this.#removeDedupeIntent(intentPath);
      } catch (error) { if (errorCode(error) !== "ENOENT") throw error; }
    }, undefined, "publish");
  }

  #readDedupeReceipt(dedupeKey: string, confirm = true): MeshEvent | undefined {
    const file = this.#dedupePath(dedupeKey, ".json");
    let text: string;
    try { text = fs.readFileSync(file, "utf8"); }
    catch (error) { if (errorCode(error) === "ENOENT") return undefined; throw error; }
    const event = JSON.parse(text) as MeshEvent;
    if (event.dedupeKey !== dedupeKey || typeof event.id !== "string" || !Number.isSafeInteger(event.sequence)) {
      throw new Error("Invalid event publication receipt");
    }
    // A visible rename whose final barrier failed is not yet a durable receipt.
    if (confirm) this.#confirmEventFile(file);
    return event;
  }

  /** A replay answered from a visible receipt confirms it after release, then cleans up its intent.
   * In a group hold, the hold's compaction may evict that receipt before then (admission never evicts:
   * it defers): the eviction confirms it first, under `.lock` (#pruneDedupeReceipts), and the
   * replay does not confirm it again. A failed confirmation there fails the replay instead.
   * Until it confirms, the replay also waits in replaysAwaitingConfirmation: a capacity eviction slice of this
   * process, in a later hold, confirms it before it removes that receipt, or keeps the receipt if that fails. */
  #confirmReplayAfterRelease(after: AfterUnlock, prior: MeshEvent, receiptPath: string, intentPath: string, group?: KeyedGroup): void {
    let confirmed = false;
    const confirm = (): void => {
      if (confirmed) return;
      this.#confirmEventFile(receiptPath);
      confirmed = true;
    };
    const member = group?.current;
    if (member) {
      group!.replays.set(receiptPath, () => {
        try { confirm(); return true; }
        catch (error) { member.outcome = { error }; return false; }
      });
    }
    const early = (): boolean => { try { confirm(); return true; } catch { return false; } };
    let waiting = replaysAwaitingConfirmation.get(receiptPath);
    if (!waiting) replaysAwaitingConfirmation.set(receiptPath, waiting = new Set());
    waiting.add(early);
    const settled = (): void => {
      waiting.delete(early);
      if (!waiting.size && replaysAwaitingConfirmation.get(receiptPath) === waiting) replaysAwaitingConfirmation.delete(receiptPath);
    };
    after.receipt = undefined;
    after.finish = async () => {
      try { confirm(); } finally { settled(); }
      await this.#cleanupReceiptIntent(prior, intentPath);
    };
  }

  /** Called under the mesh lock before any fingerprinted retry can reuse a receipt. */
  #assertDedupeFingerprint(event: MeshEvent, fingerprint?: string): void {
    // Generic keyed publishers retain their historical key-only behavior. A fingerprinted
    // retry cannot treat a legacy receipt without a fingerprint as proof of matching input.
    if (fingerprint !== undefined && event.dedupeFingerprint !== fingerprint) {
      throw new FabricIdempotencyKeyReusedError(event.dedupeKey);
    }
  }

  #removeDedupeIntent(file: string, syncDirectory: ((directory: string) => void) | undefined = syncPathNamespace): void {
    fs.rmSync(file, { force: true });
    (syncDirectory ?? syncPathNamespace)(path.dirname(file));
  }

  /** Read the exact live line named by an intent; archive fallback is a separate direct lookup. */
  #readEventAtIntent(intent: MeshDedupeIntent): MeshEvent | undefined {
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const stat = fs.fstatSync(descriptor);
      if (intent.liveOffset >= stat.size) return undefined;
      const bytes = Buffer.allocUnsafe(Math.min(this.maxEventBytes + 1, stat.size - intent.liveOffset));
      const count = fs.readSync(descriptor, bytes, 0, bytes.length, intent.liveOffset);
      const newline = bytes.subarray(0, count).indexOf(0x0a);
      if (newline < 0) return undefined; // A partial append never committed.
      const event = JSON.parse(bytes.subarray(0, newline).toString("utf8")) as MeshEvent;
      return event.sequence === intent.reservedSequence && event.id === intent.eventId &&
        event.dedupeKey === intent.dedupeKey ? event : undefined;
    } catch (error) {
      if (errorCode(error) === "ENOENT" || error instanceof SyntaxError) return undefined;
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  #settleDedupeIntent(file: string, dedupeKey?: string, archive?: MeshArchive, after?: AfterUnlock,
    fingerprint?: string, capacityHeadroom?: DedupeCapacityHeadroom, group?: KeyedGroup): MeshEvent | undefined {
    let text: string;
    try { text = fs.readFileSync(file, "utf8"); }
    catch (error) { if (errorCode(error) === "ENOENT") return undefined; throw error; }
    // An existing intent may restore a live/archive append or settle durable metadata.
    capacityHeadroom?.invalidate();
    consumeInitialMeshLockAdmission(this.root);
    const intent = JSON.parse(text) as MeshDedupeIntent;
    if (typeof intent.dedupeKey !== "string" || !intent.dedupeKey ||
        (dedupeKey !== undefined && intent.dedupeKey !== dedupeKey) ||
        !Number.isSafeInteger(intent.reservedSequence) || intent.reservedSequence < 1 ||
        typeof intent.eventId !== "string" || !intent.eventId ||
        !Number.isSafeInteger(intent.liveOffset) || intent.liveOffset < 0 ||
        (intent.archiveDir !== undefined && (typeof intent.archiveDir !== "string" || !path.isAbsolute(intent.archiveDir))) ||
        file !== this.#dedupePath(intent.dedupeKey, ".pending.json")) {
      throw new Error("Invalid event publication intent");
    }
    // A crash may also leave both the receipt and its intent. Never replace a receipt.
    const prior = this.#readDedupeReceipt(intent.dedupeKey, !after);
    if (prior) this.#assertDedupeFingerprint(prior, fingerprint);
    if (prior && after) {
      // The receipt became visible after the first lookup (including a legacy off-lock
      // writer). This confirmation-only path does not install a new receipt.
      this.#confirmReplayAfterRelease(after, prior, this.#dedupePath(intent.dedupeKey, ".json"), file, group);
      return prior;
    }
    const live = prior ? undefined : this.#readEventAtIntent(intent);
    let event = prior ?? live;
    if (live) this.#assertDedupeFingerprint(live, fingerprint);
    if (!event && intent.archiveDir !== undefined && archive?.dir !== intent.archiveDir) {
      throw new MeshDedupeRecoveryError(`Cannot recover dedupe intent ${intent.dedupeKey}: event archive configuration is unavailable`);
    }
    if (!event && !prior && archive) {
      let entry: (MeshArchiveEntry & { committed: boolean }) | undefined;
      try { entry = archive.lookupEntry(intent.reservedSequence); }
      catch (error) {
        if (error instanceof MeshArchiveLookupUnavailableError) {
          throw new MeshDedupeRecoveryError(`Cannot recover dedupe intent ${intent.dedupeKey}: event archive lookup is unavailable`, { cause: error });
        }
        throw error;
      }
      const archived = entry?.event;
      if (archived?.id === intent.eventId && archived.dedupeKey !== intent.dedupeKey) {
        throw new MeshDedupeRecoveryError(`Cannot recover dedupe intent ${intent.dedupeKey}: reserved archive key does not match`);
      }
      // A different archived identity positively proves this reservation is absent. Never
      // abort that other event; leave its archive visibility and index intact.
      if (entry && archived?.id === intent.eventId) {
        this.#assertDedupeFingerprint(archived, fingerprint);
        this.#repairEventLog();
        const lastLive = this.#readLastEventSequence();
        if (lastLive < archived.sequence) {
          // An archive append is not a publication. Restore its exact bytes before issuing
          // a receipt, and update the anchor first so another death cannot append it twice.
          let liveOffset = 0;
          try { liveOffset = fs.statSync(this.#eventsPath).size; }
          catch (error) { if (errorCode(error) !== "ENOENT") throw error; }
          writeFileAtomic(file, JSON.stringify({ ...intent, liveOffset }), { durable: true });
          fs.appendFileSync(this.#eventsPath, `${entry.line}\n`, { encoding: "utf8", mode: 0o600 });
          this.#confirmEventFile(this.#eventsPath);
        }
        // A false sidecar is not non-publication evidence: an old writer can recover a
        // completed live append without updating it, then compact away the live anchor.
        // An overtaken archive-only append is indistinguishable. Prefer its one archive
        // delivery over loss; never append behind the live sequence or publish a new id.
        archive.confirmLive(archived.sequence, archived.id);
        const pending = archive.pending();
        // Receipt recovery is direct metadata work. Leave closed-day sealing to the next
        // ordinary archive append, never scan history just to resolve this intent.
        if (pending?.id === archived.id && pending.sequence === archived.sequence) archive.commit(pending, false);
        event = archived;
      }
    }
    if (event && !prior && live && !archive && after) {
      // No-archive recovery of a dead publisher's live append: nothing durable is written
      // under this append lock. The intent stays through the off-lock live barrier;
      // receipt installation later reacquires the lock for an identity CAS.
      this.#finishLiveReceipt(after, event, file, this.#dedupePath(intent.dedupeKey, ".json"));
      return event;
    }
    if (!event && !archive && after) {
      // No-archive, nothing committed at the intent's offset (a partial or failed append): the
      // unlink is ordered under the lock (a same-key writer may replace the intent next), its
      // namespace barrier runs after release. A crash before it may bring the intent back,
      // which settles to nothing again: no line can ever match its unique event id.
      fs.rmSync(file, { force: true });
      after.receipt = undefined;
      after.finish = () => syncPathNamespace(path.dirname(file));
      return undefined;
    }
    if (event && !prior) {
      if (live) {
        this.#confirmEventFile(this.#eventsPath);
        archive?.confirmLive(live.sequence, live.id);
        const pending = archive?.pending();
        if (pending?.id === live.id && pending.sequence === live.sequence) archive!.commit(pending, false);
      }
      writeFileAtomic(this.#dedupePath(intent.dedupeKey, ".json"), JSON.stringify(event), { durable: true });
    }
    this.#removeDedupeIntent(file);
    return event;
  }

  /** Under the mesh lock, settle all intents before a rewrite can invalidate byte offsets. */
  #settleDedupeIntents(archive?: MeshArchive): void {
    const directory = path.join(this.root, "event-receipts");
    let names: string[];
    try { names = fs.readdirSync(directory); }
    catch (error) { if (errorCode(error) === "ENOENT") return; throw error; }
    for (const name of names.filter(entry => /^[a-f0-9]{64}\.pending\.json$/.test(entry))) {
      this.#settleDedupeIntent(path.join(directory, name), undefined, archive);
    }
  }

  /** Advisory names count: the existing reservation file versions new-key admissions.
   * Capture BEFORE the real listing, then validate under .lock; slack is not a bound on
   * other publishers. Unknown state always keeps the full serialized capacity pass. */
  #observeDedupeCapacityHeadroom(dedupeKeys: string[], namespace?: ReceiptNamespace): DedupeCapacityHeadroom | undefined {
    // On Windows, a held sequence descriptor can make the commit's atomic counter replacement fail with EPERM.
    // Skip this advisory path entirely there; BASE performs its listing under the mesh lock.
    if (process.platform === "win32") return undefined;
    // Where the census is used, admission is decided under .lock only (census, else listing), and no
    // publish lists the directory off-lock first. That holds with no readable boot id too: listing only.
    if (dedupeCensusEnabled()) return undefined;
    let descriptor: number | undefined;
    let retained = false;
    try {
      // Existing keys retain the direct receipt/recovery path without a bulk listing.
      if (dedupeKeys.some(key => fs.existsSync(this.#dedupePath(key, ".json")) ||
          fs.existsSync(this.#dedupePath(key, ".pending.json")))) return undefined;
      const directory = path.join(this.root, "event-receipts");
      // Unsupported namespace preparation can leave this absent; keep BASE's one locked listing.
      if (!fs.existsSync(directory)) return undefined;
      descriptor = fs.openSync(this.#counterPath, "r");
      const fd = descriptor;
      const identity = fs.fstatSync(fd, { bigint: true });
      if (!identity.isFile() || identity.ino <= 0n) return undefined;
      const sameFile = (stat: fs.BigIntStats): boolean => stat.isFile() &&
        stat.dev === identity.dev && stat.ino === identity.ino && stat.size === identity.size &&
        stat.mtimeNs === identity.mtimeNs && stat.ctimeNs === identity.ctimeNs;
      const text = fs.readFileSync(fd, "utf8");
      const sequence: unknown = JSON.parse(text);
      // Unlike #readSequence(), unknown/malformed state must never become a known zero.
      if (typeof sequence !== "number" || !Number.isSafeInteger(sequence) || sequence < 0 ||
          !sameFile(fs.fstatSync(fd, { bigint: true })) ||
          !sameFile(fs.lstatSync(this.#counterPath, { bigint: true }))) return undefined;
      // A reservation can precede its intent. Reject a writer already holding .lock
      // after capture; only ENOENT proves idle, never a stale-owner judgment or reclaim.
      try { fs.lstatSync(this.#lock.lockPath); return undefined; }
      catch (error) { if (errorCode(error) !== "ENOENT") return undefined; }
      const directoryKey = namespaceKey(directory);
      if (namespace && (namespace.directory !== directory || namespace.key !== directoryKey)) return undefined;
      const count = fs.readdirSync(directory).length;
      if (!(count + dedupeKeys.length + DEDUPE_CAPACITY_HEADROOM_SLACK < this.#maxDedupeReceipts)) return undefined;
      const bytes = Buffer.from(text, "utf8");
      let validated = false, invalidated = false;
      const observation: DedupeCapacityHeadroom = {
        allowed: false,
        invalidate: () => { invalidated = true; observation.allowed = false; },
        validate: () => {
          // Never refresh a failed grant, including a later acquisition/prefix attempt.
          if (validated || invalidated) return;
          validated = true;
          try {
            if (!sameFile(fs.fstatSync(fd, { bigint: true })) ||
                !sameFile(fs.lstatSync(this.#counterPath, { bigint: true })) ||
                namespaceKey(directory) !== directoryKey) return;
            const current = Buffer.alloc(bytes.length);
            if (fs.readSync(fd, current, 0, current.length, 0) !== current.length || !current.equals(bytes) ||
                !sameFile(fs.fstatSync(fd, { bigint: true })) ||
                !sameFile(fs.lstatSync(this.#counterPath, { bigint: true }))) return;
            observation.allowed = true;
          } catch { /* Advisory failure: unchanged locked admission remains authoritative. */ }
        },
        close: () => {
          observation.invalidate();
          if (descriptor !== undefined) {
            const closing = descriptor;
            descriptor = undefined;
            try { fs.closeSync(closing); } catch { /* Do not mask a publication error. */ }
          }
        },
      };
      // Keep the old inode alive until validation: equal-value atomic recovery replacements
      // (and ordinary inode reuse after a pause) must not masquerade as this observation.
      retained = true;
      return observation;
    } catch { return undefined; }
    finally {
      if (!retained && descriptor !== undefined) {
        try { fs.closeSync(descriptor); } catch { /* Advisory descriptor only. */ }
      }
    }
  }

  #withDedupeCapacityHeadroom<T>(headroom: DedupeCapacityHeadroom | undefined, commit: () => T): T {
    headroom?.validate();
    try { return commit(); }
    finally { headroom?.close(); } // No grant or descriptor survives into a later hold.
  }

  /**
   * The census (under .lock): the last locked listing's exact key count and the reservation high-water
   * at that moment, in `dedupe-census.json`. An intent-aware publisher (this build, and d44b76c24 before
   * it) reserves one sequence above the high-water for each event it appends, before it writes that
   * event's intent, and writes a receipt only for a key whose intent exists. So among such writers the
   * keys now are at most census.keys plus the sequences reserved since, and the key about to reserve
   * `sequence` fits when census.keys + (sequence - census.sequence) <= the cap: no listing is needed
   * to know it.
   * - A census is never updated, only replaced by the next listing: a death at any point leaves a whole
   *   older or newer one, and an older one is still a true bound (evictions only lower the count).
   * - It admits for at most DEDUPE_CENSUS_CREDIT reserved sequences; then the listing counts again.
   *   A key created with no reservation (a restored or hand-copied directory; the pre-intent build's
   *   receipt backfill) is not seen until then: after such a change at most DEDUPE_CENSUS_CREDIT
   *   further keys are admitted uncounted.
   * - It holds within one boot and for a reservation high-water that does not go back. Another boot
   *   (the counter and the census are not synced; receipts and intents are), an unreadable boot id,
   *   or a counter that is unreadable or below a known high-water makes the census unusable.
   * Unknown always means the locked listing, exactly as before.
   */
  #readDedupeCensus(): { keys: number; sequence: number } | undefined {
    try {
      const boot = dedupeCensusBootId();
      if (boot === undefined) return undefined;
      const census = JSON.parse(fs.readFileSync(this.#censusPath, "utf8")) as
        { format?: unknown; boot?: unknown; keys?: unknown; sequence?: unknown };
      if (census?.format !== 1 || census.boot !== boot ||
          typeof census.keys !== "number" || !Number.isSafeInteger(census.keys) || census.keys < 0 ||
          typeof census.sequence !== "number" || !Number.isSafeInteger(census.sequence) || census.sequence < 0) return undefined;
      return { keys: census.keys, sequence: census.sequence };
    } catch { return undefined; }
  }

  /** Before a reservation made with an unreadable or regressed counter, and before a reboot promotion
   * rewrites the counter: no census may count across either. If it cannot be removed, refuse the append. */
  #withdrawDedupeCensus(): void {
    try { fs.rmSync(this.#censusPath, { force: true }); }
    catch (error) {
      throw new MeshDedupeRecoveryError("Mesh sequence counter is untrusted and the dedupe census cannot be withdrawn", { cause: error });
    }
  }

  /** The locked listing just counted `keys` (after any eviction). A failed write leaves the older census,
   * which stays a true bound, or none. */
  #recordDedupeCensus(keys: number): void {
    if (!dedupeCensusEnabled()) return;
    try {
      const boot = dedupeCensusBootId(), counter = this.#readSequenceState();
      // No census without a counter that was actually read (a store's first event has none yet).
      if (boot === undefined || !counter.known) return;
      atomicWrite(this.#censusPath, { format: 1, boot, keys,
        sequence: Math.max(counter.value, this.#readLastEventSequence()) });
    } catch { /* Admission then lists again. */ }
  }

  /** `group`: the commit is a member of a keyed group hold (#commitGroup). It stops at each stage
   * boundary and records the directory barriers it owes instead of paying them; the group pays each
   * once. The group, not this member, prepared the archive shard ancestry before `.lock`. */
  #preparePublish(input: MeshPublishInput, batch?: { appendStarted: boolean; bytes: number }, after?: AfterUnlock, prefixScope?: KeyedPublishPrefix,
    capacityHeadroom?: DedupeCapacityHeadroom, group?: KeyedGroup): StateFenceCallback<CommitSteps<MeshEvent>> {
    if (group && (input.fence || !input.dedupeKey || batch || prefixScope)) throw new Error("Only an unfenced keyed publish can join a group commit");
    this.#validateTopic(input.topic);
    if (input.to !== undefined && !input.to.trim()) throw new Error("Mesh recipient is empty");
    if (input.dedupeFingerprint !== undefined &&
        (typeof input.dedupeFingerprint !== "string" || !/^[a-f0-9]{64}$/.test(input.dedupeFingerprint) || !input.dedupeKey)) {
      throw new Error("Mesh dedupe fingerprint must be 64 lowercase hex characters and requires a dedupe key");
    }
    const principal = input.principal;
    const stamp = typeof input.data === "function" ? input.data as (createdAt: number) => unknown : undefined;
    const fixedData = stamp ? undefined : input.data;
    input.signal?.throwIfAborted();
    // Historical reads are prepared off-lock and validated before any mutation.
    // An authoritative receipt needs no archive recovery, even if its mount is gone.
    let preflight: MeshArchive | undefined;
    if (!input.dedupeKey || !fs.existsSync(this.#dedupePath(input.dedupeKey, ".json"))) {
      try { preflight = MeshArchive.fromRoot(this.root); }
      catch (error) {
        if (input.dedupeKey && fs.existsSync(this.#dedupePath(input.dedupeKey, ".pending.json"))) {
          throw new MeshDedupeRecoveryError("Event archive configuration is unavailable during dedupe recovery", { cause: error });
        }
        throw error;
      }
    }
    let prepared: MeshArchiveRecoveryPlan | undefined;
    let digestRepair: ReturnType<MeshArchive["prepareDigestRepair"]>;
    let liveCatchUp: PreparedLiveCatchUp | undefined;
    let prefixArchiveDir: string | undefined;
    try {
      prepared = preflight?.prepareRecovery(this.#readLastEventSequence());
      digestRepair = preflight?.prepareDigestRepair();
      if (preflight) {
        liveCatchUp = this.#prepareLiveCatchUp(preflight);
        // Conservative bootstrap control: an archive without an off-lock head keeps ALL old
        // barriers for this publish. Existence never supplies the borrowed ancestry proof.
        const head = prefixScope ? preflight.head() : undefined;
        if (prefixScope && head) {
          prefixArchiveDir = preflight.dir;
          // Pay the expected shard's ancestry here, before `.lock`; a locked index write in that
          // provably unchanged shard then owes its fresh leaf only. A rollover (no shard yet), a
          // different shard under the lock or any change keeps the full locked barriers.
          prefixScope.prepareArchiveShard(preflight.dir, head.sequence + 1);
        }
      }
    } catch (error) {
      if (!(error instanceof MeshArchiveRecoveryChanged) && input.dedupeKey &&
          fs.existsSync(this.#dedupePath(input.dedupeKey, ".pending.json"))) {
        throw new MeshDedupeRecoveryError("Event archive preflight is unavailable during dedupe recovery", { cause: error });
      }
      throw error;
    }
    // Encoded before the lock (smarty-dev#6729): with fixed data, every envelope byte except the
    // id, sequence and createdAt is known now, so the commit step only stitches those three in.
    // The line stays byte-identical to JSON.stringify(event): the same fields in the same order.
    const kind = input.kind?.trim() || "message";
    const from = jsonClone(input.from);
    // Old bridges only wrote data.bridge. It can veto a native attestation, but arbitrary
    // payload data cannot establish bridge verification or any authority.
    const verificationOf = (eventData: unknown): MeshEvent["verification"] =>
      input.from.verified === "bridge" ? "bridge"
        : eventData && typeof eventData === "object" && "bridge" in eventData ? undefined : "mesh";
    // Optional provenance follows data, before createdAt, in the event and its pre-encoded line alike.
    const provenance: Partial<Pick<MeshEvent, "origin" | "untrusted" | "grantId" | "scheduled" | "sender">> = {
      ...(input.origin ? { origin: input.origin } : {}),
      ...(input.untrusted ? { untrusted: true as const } : {}),
      ...(input.grantId ? { grantId: input.grantId } : {}),
      ...(input.scheduled ? { scheduled: { ...input.scheduled } } : {}),
      ...(input.sender ? { sender: jsonClone(input.sender) } : {}),
    };
    const maxEventBytes = Math.min(this.maxEventBytes, input.maxEventBytes ?? this.maxEventBytes);
    let encoded: { key: string; fields: string; bytes: number; chars: number; verification: MeshEvent["verification"] } | undefined;
    if (!stamp) {
      const verification = verificationOf(fixedData);
      const key = (input.dedupeKey ? `,"dedupeKey":${JSON.stringify(input.dedupeKey)}` : "") +
        (input.dedupeFingerprint !== undefined ? `,"dedupeFingerprint":${JSON.stringify(input.dedupeFingerprint)}` : "");
      const fields = `,${JSON.stringify({
        topic: input.topic, kind, from,
        ...(principal ? { principal } : {}),
        ...(verification ? { verification } : {}),
        ...(input.to ? { to: input.to } : {}),
        ...(input.text !== undefined ? { text: input.text } : {}),
        ...(fixedData !== undefined ? { data: fixedData } : {}),
        ...provenance,
      }).slice(1, -1)}`;
      encoded = { key, fields, verification, bytes: Buffer.byteLength(key + fields, "utf8"), chars: key.length + fields.length };
    }
    // A group member owes each directory barrier to its group: the recorder replaces the barrier
    // the ungrouped path pays in place, and the group later pays exactly that barrier once.
    const owe = <A extends unknown[]>(pay: (directory: string, ...rest: A) => void) => (directory: string, ...rest: A): void => {
      const member = group!.current!;
      const owed = group!.owed.get(directory);
      if (owed) owed.members.add(member);
      else group!.owed.set(directory, { pay: () => pay(directory, ...rest), members: new Set([member]) });
    };
    const commitSteps = function* (this: EventLog, groupMark?: MarkFencePhase): CommitSteps<MeshEvent> {
      if (after) { after.finish = undefined; after.receipt = undefined; }
      input.signal?.throwIfAborted();
      const receiptPath = input.dedupeKey ? this.#dedupePath(input.dedupeKey, ".json") : undefined;
      const intentPath = input.dedupeKey ? this.#dedupePath(input.dedupeKey, ".pending.json") : undefined;
      if (input.dedupeKey) {
        const prior = this.#readDedupeReceipt(input.dedupeKey, !after);
        if (prior) {
          consumeInitialMeshLockAdmission(this.root);
          this.#assertDedupeFingerprint(prior, input.dedupeFingerprint);
          // Receipt-before-unlink crash: the receipt is authoritative; finish cleanup.
          // A single publish confirms the visible receipt and unlinks after release.
          if (after) this.#confirmReplayAfterRelease(after, prior, receiptPath!, intentPath!, group);
          else if (fs.existsSync(intentPath!)) this.#removeDedupeIntent(intentPath!);
          return prior;
        }
      }
      let archive: MeshArchive | undefined;
      try { archive = MeshArchive.fromRoot(this.root); }
      catch (error) {
        if (intentPath && fs.existsSync(intentPath)) throw new MeshDedupeRecoveryError("Event archive configuration is unavailable during dedupe recovery", { cause: error });
        throw error;
      }
      // Fence a historical live-log read BEFORE repair/recovery/intent mutations.
      if (archive && (archive.head()?.sequence ?? 0) < this.#readLastEventSequence()) {
        if (!liveCatchUp || liveCatchUp.dir !== archive.dir ||
          liveCatchUp.after > (archive.head()?.sequence ?? 0) ||
          liveCatchUp.identity !== this.#liveLogIdentity()) throw new MeshArchiveRecoveryChanged();
      }
      this.#repairEventLog(capacityHeadroom);
      // Recover the whole reboot suffix before any one intent can advance the live horizon.
      // In the same boot, defer ordinary pending cutback until the exact retry has settled.
      // New keys still take only the normal recovery path, with no event-history lookup.
      if (input.dedupeKey) {
        if (archive && fs.existsSync(intentPath!)) {
          try { this.#recoverArchive(archive, true, prepared, liveCatchUp, capacityHeadroom); }
          catch (error) {
            if (error instanceof MeshArchiveRecoveryChanged) throw error;
            throw new MeshDedupeRecoveryError("Event archive reboot recovery is unavailable during dedupe recovery", { cause: error });
          }
        }
        const prior = this.#settleDedupeIntent(intentPath!, input.dedupeKey, archive, after, input.dedupeFingerprint, capacityHeadroom, group);
        if (prior) {
          this.#assertDedupeFingerprint(prior, input.dedupeFingerprint);
          return prior;
        }
      }
      if (archive) {
        this.#recoverArchive(archive, false, prepared, liveCatchUp, capacityHeadroom);
        if (archive.dir === preflight?.dir) {
          if (digestRepair) { capacityHeadroom?.invalidate(); consumeInitialMeshLockAdmission(this.root); }
          archive.installDigestRepair(digestRepair);
        }
      }
      // Only a new single archived keyed append gets this publish's proof. Recovery above,
      // batch, prior receipts and changed off-lock archive selection retain their defaults.
      let publishNamespace: ReturnType<KeyedPublishPrefix["forArchive"]>;
      const appendSteps = function* (this: EventLog, mark?: MarkFencePhase): CommitSteps<{ event: MeshEvent; line: string; bytes: number }> {
        mark?.("append-admit");
        // Unknown admission/data/outbox errors and possible partial appends must never replay.
        consumeInitialMeshLockAdmission(this.root);
        input.admit?.();
        mark?.("event-prepare");
        const createdAt = Date.now();
        const eventData = stamp ? jsonClone(stamp(createdAt)) : fixedData;
        const counter = this.#readSequenceState();
        const lastLive = this.#readLastEventSequence();
        const sequence = Math.max(counter.value, lastLive) + 1;
        const censusEnabled = dedupeCensusEnabled();
        const census = censusEnabled && counter.known ? this.#readDedupeCensus() : undefined;
        // Compare the counter itself, not the next sequence: the live tail can hide a rollback,
        // and a failed append can reserve a sequence beyond both the live tail and the census.
        // Even an unkeyed append can mask the rollback by advancing the counter again.
        const counterTrusted = counter.known && counter.value >=
          Math.max(this.#reservationHighWater, lastLive, census?.sequence ?? 0);
        if (censusEnabled && !counterTrusted) this.#withdrawDedupeCensus();
        const reserved = counterTrusted && census ? sequence - census.sequence : 0;
        const censusAdmits = census !== undefined && reserved >= 1 && reserved <= DEDUPE_CENSUS_CREDIT &&
          census.keys + reserved <= this.#maxDedupeReceipts;
        // A group member uses the proof its group prepared before `.lock`, under the same conditions.
        const scope = group ? group.prefixScope : prefixScope, scopeArchiveDir = group ? group.prefixArchiveDir : prefixArchiveDir;
        publishNamespace = input.dedupeKey && !batch && archive?.meshRoot === this.root && archive.dir === scopeArchiveDir
          ? scope?.forArchive(archive.dir, sequence) : undefined;
        const verification = encoded ? encoded.verification : verificationOf(eventData);
        const event: MeshEvent = {
          id: input.id ?? randomUUID(),
          ...(input.dedupeKey ? { dedupeKey: input.dedupeKey } : {}),
          ...(input.dedupeFingerprint !== undefined ? { dedupeFingerprint: input.dedupeFingerprint } : {}),
          sequence,
          topic: input.topic,
          kind,
          from,
          ...(principal ? { principal } : {}),
          ...(verification ? { verification } : {}),
          ...(input.to ? { to: input.to } : {}),
          ...(input.text !== undefined ? { text: input.text } : {}),
          ...(eventData !== undefined ? { data: eventData } : {}),
          ...provenance,
          createdAt,
        };
        // The stitched parts (id, sequence, createdAt) are ASCII: one byte per character.
        const line = encoded
          ? `{"id":${JSON.stringify(event.id)}${encoded.key},"sequence":${sequence}${encoded.fields},"createdAt":${createdAt}}`
          : JSON.stringify(event);
        const bytes = encoded ? encoded.bytes + line.length - encoded.chars : Buffer.byteLength(line, "utf8");
        if (bytes > maxEventBytes) {
          throw new Error(`Mesh event exceeds ${maxEventBytes} bytes`);
        }
        this.#outbox?.validate?.(event);
        // One slot per key, including unresolved intents. Admission must fail closed BEFORE
        // reserving a sequence or appending (failed compaction cannot grow pending files).
        // The census admits without a listing; unknown, spent or full falls back to the locked scan.
        // A group's earlier members hold admitted keys whose intents are not on disk yet: count them.
        // Its earlier replays' receipts are confirmed before any is evicted.
        // At the cap nothing is evicted here: the admission defers (nothing written yet) to bounded eviction.
        if (intentPath && !capacityHeadroom?.allowed && !censusAdmits) {
          mark?.("receipt-capacity");
          this.#admitDedupeKey(counterTrusted, group?.uncounted ?? 0);
        }
        mark?.("resident-wake");
        // Match and bound the wake set before touching the live/archive event. Overflow
        // remains a durable pending nudge for the next delivery, never a post-append throw.
        // A failed append can leave only a harmless nudge; actor cursors still own delivery.
        this.indexDeliveryBeforeAppend?.(event);
        // The counter is a reservation: a crash after it leaves a gap, never a reused sequence.
        // The archive holds the event durably before it goes live (smarty-dev#754); the live
        // append commits it. If either step fails, the event is cut back out of the archive.
        // ponytail: the archive's fdatasync (~15 ms on Dev1's NVMe) runs under the lock, so a
        // burst of 160 publishes held other writers up to 1.3 s at 5x the fleet rate. If the
        // lock's held share matters (#816), sync after unlocking so concurrent syncs share a commit.
        mark?.("sequence-reserve");
        this.#writeSequence(sequence);
        if (process.env.PI_FABRIC_TEST_PAUSE_AFTER_RESERVE) pauseAfterReserveForTest(process.env.PI_FABRIC_TEST_PAUSE_AFTER_RESERVE, sequence);
        let liveOffset = 0;
        try { liveOffset = fs.statSync(this.#eventsPath).size; }
        catch (error) { if (errorCode(error) !== "ENOENT") throw error; }
        if (intentPath) {
          // A durable negative lookup exists before the intent. Only begin() can replace it
          // with the synced archive line address, before any live append.
          if (archive) {
            mark?.("absent-index");
            // Grouped: the same shard barrier (prepared leaf or full chain), paid once for every anchor.
            const namespace = publishNamespace;
            archive.reserveLookup(sequence, group
              ? owe((directory: string, archiveDir: string, meshRoot: string, reserved: number) => namespace
                ? namespace.syncIndexDirectory(directory, archiveDir, meshRoot, reserved) : syncDirectoryChain(directory))
              : publishNamespace?.syncIndexDirectory);
          }
          // A group plans this event's live offset: the live end plus the lines of the members whose
          // intents precede it in this hold (each is appended in that order or its successors retry).
          const planned = yield { stage: "anchor", bytes: bytes + 1 };
          if (planned !== undefined) liveOffset = planned;
          mark?.("receipt-intent");
          // This is the crash fence: the intent is durable before the live append begins.
          const intentBarrier = after?.namespace ? receiptDirectoryBarrier(after.namespace) : undefined;
          writeFileAtomic(intentPath, JSON.stringify({
            dedupeKey: input.dedupeKey!, reservedSequence: sequence, eventId: event.id, liveOffset,
            ...(archive ? { archiveDir: archive.dir } : {}),
          } satisfies MeshDedupeIntent), { durable: true, ...(group ? { syncDirectory: owe(intentBarrier ?? syncDirectoryChain) }
            : intentBarrier ? { syncDirectory: intentBarrier } : {}) });
          yield { stage: "intent" };
        }
        const outbox = this.#outbox;
        if (outbox) {
          mark?.("outbox-intent");
          writeFileAtomic(path.join(outboxDirectory(this.root, outbox.scope), outboxName(event)), JSON.stringify({
            format: 1, scope: outbox.scope, event, liveOffset, generation: this.#readGeneration(),
            ...(archive ? { archiveDir: archive.dir } : {}),
          } satisfies MeshEventOutboxRow), { durable: true });
        }
        if (group) {
          mark?.("group-live-offset");
          // The intent names the planned offset: append nothing anywhere unless the live log ends there.
          let size = 0;
          try { size = fs.statSync(this.#eventsPath).size; }
          catch (error) { if (errorCode(error) !== "ENOENT") throw error; }
          if (size !== liveOffset) throw new KeyedGroupRetry(new Error("Mesh live log moved under a group commit"));
        }
        const pending = archive?.begin({ event, line }, publishNamespace?.syncIndexDirectory, mark);
        mark?.("live-append");
        // Test-only process-death fence: unlike an append exception, no rollback can run.
        if (receiptPath && pending && process.env.PI_FABRIC_TEST_CRASH_AFTER_ARCHIVE_BEGIN === "1") process.kill(process.pid, "SIGKILL");
        try {
          if (batch) batch.appendStarted = true;
          fs.appendFileSync(this.#eventsPath, `${line}\n`, { encoding: "utf8", mode: 0o600 });
        } catch (error) {
          if (pending) { mark?.("archive-cutback"); archive!.rollback(pending); }
          throw error;
        }
        // Notify at the actual append boundary, not publish()'s return: a later archive/receipt
        // failure, a partial batch or a throwing transact callback must not strand committed rows.
        // The host callback only schedules off-lock work and must never change commit's outcome.
        if (outbox) {
          mark?.("outbox-schedule");
          try { outbox.committed(); } catch { /* durable row is retried by owner maintenance */ }
        }
        // This distinct fence leaves the live event complete but the sidecar unconfirmed.
        if (receiptPath && pending && process.env.PI_FABRIC_TEST_CRASH_BEFORE_ARCHIVE_COMMIT === "1") process.kill(process.pid, "SIGKILL");
        if (pending) archive!.commit(pending, true, mark);
        return { event, line, bytes };
      };
      const { event, bytes } = input.fence
        ? input.fence(mark => runSteps(appendSteps.call(this, mark)))
        : yield* appendSteps.call(this, groupMark);
      // Test-only crash fence for the installed-Pi recovery proof; production never sets this.
      if (receiptPath && process.env.PI_FABRIC_TEST_CRASH_AFTER_LIVE_APPEND === "1") process.kill(process.pid, "SIGKILL");
      if (receiptPath && after && !archive) {
        // No-archive keyed publish (single or batch): the durable intent (above) is the crash
        // fence; after release the live barrier runs, then receipt/unlink reacquire .lock
        // for an identity CAS. Both finish before publication resolves.
        this.#finishLiveReceipt(after, event, intentPath!, receiptPath);
      } else if (receiptPath) {
        // Archive-coupled receipts keep their locked protocol (smarty-dev#6000). A group pays this
        // live barrier once, after its last member's live append.
        if (group) yield { stage: "appended", live: publishNamespace?.syncLiveNamespace };
        else this.#confirmEventFile(this.#eventsPath, false, publishNamespace?.syncLiveNamespace);
        groupMark?.("group-receipt");
        // Single and batch: the checked prepared-namespace leaf barrier (as for the intent);
        // an unprepared/changed namespace keeps the complete default barriers.
        const syncDirectory = after?.namespace && receiptDirectoryBarrier(after.namespace);
        writeFileAtomic(receiptPath, JSON.stringify(event), { durable: true, ...(group ? { syncDirectory: owe(syncDirectory || syncDirectoryChain) }
          : syncDirectory ? { syncDirectory } : {}) });
        yield { stage: "receipt" };
        if (intentPath) {
          groupMark?.("group-intent-unlink");
          this.#removeDedupeIntent(intentPath, group ? owe(syncDirectory || syncPathNamespace) : syncDirectory);
          yield { stage: "unlinked" };
        }
      }
      if (batch) batch.bytes = bytes + 1;
      else if (!group) { // A group compacts once, after its last member (#commitGroup).
        // Compaction stays under the lock, as on main (off-lock compaction: smarty-dev#7002).
        this.#compactEventLog();
        if (input.durable && !receiptPath) {
          // Unkeyed durable publish: the live-log barrier runs after release (group commit).
          if (after) after.finish = () => this.#confirmEventsAfterRelease();
          else this.#confirmEventFile(this.#eventsPath);
        }
      }
      return event;
    };
    return groupMark => commitSteps.call(this, groupMark);
  }

  /**
   * Host-internal: appends one unkeyed event under a `.lock` the caller already holds
   * (schedule release, MeshStore.transact). Keyed (dedupe) publication keeps publish().
   */
  appendLocked(input: MeshPublishInput): MeshEvent {
    if (input.dedupeKey) throw new Error("appendLocked does not take a dedupe key");
    return runSteps(this.#preparePublish(this.#capturePublication(input))());
  }

  async publish(input: MeshPublishInput): Promise<MeshEvent> {
    // Freeze ordinary payload/principal bytes once, even if archive validation retries.
    input = this.#capturePublication(input);
    if (this.#groupable(input)) return this.#publishGrouped(input);
    const recoveryDeadline = Date.now() + this.#lock.lockTimeoutMs;
    // Keyed: confirm the complete receipt namespace before `.lock`; a failure appends nothing.
    const preparation = input.dedupeKey ? prepareKeyedPublishNamespace(this.root) : undefined;
    const after: AfterUnlock = { namespace: preparation?.receiptNamespace };
    const relief = { rounds: 0 };
    let event: MeshEvent;
    for (;;) {
      let capacityHeadroom: DedupeCapacityHeadroom | undefined;
      let deferred = false;
      try {
        capacityHeadroom = input.dedupeKey
          ? this.#observeDedupeCapacityHeadroom([input.dedupeKey], preparation?.receiptNamespace) : undefined;
        event = await withInitialMeshLockAcquisition(this.root, () => {
          const commit = this.#preparePublish(input, undefined, after, preparation?.prefixScope, capacityHeadroom);
          return this.#lock.withLock(() => this.#withDedupeCapacityHeadroom(capacityHeadroom, () => runSteps(commit())), undefined, "publish");
        });
        break;
      }
      catch (error) {
        if (error instanceof DedupeCapacityDeferred) deferred = true;
        else {
          if (!(error instanceof MeshArchiveRecoveryChanged) || Date.now() >= recoveryDeadline) throw error;
          await delay(0);
        }
      } finally { capacityHeadroom?.close(); }
      // Off `.lock` (and outside any caller fence): bounded eviction, then admission from the start.
      if (deferred) await this.#afterDeferredAdmission(relief);
    }
    // Committed. Never retry from here: a failed barrier must not append the event twice.
    // The publish resolves only after its bytes (and any receipt) are durable.
    await after.finish?.();
    return event;
  }

  /** An archived keyed publish with no caller fence, admission or try scope can share a hold. A fence
   * (the bridge's state write fence) wraps one event's commit, so a fenced publish commits alone.
   * Admission must be the census's: the off-lock names count is one publish's own observation. */
  #groupable(input: MeshPublishInput): boolean {
    return !!input.dedupeKey && !input.fence && !this.#outbox && keyedGroupCommitEnabled() && dedupeCensusEnabled() &&
      !initialMeshLockAdmissionActive(this.root) && !this.#lock.tryLockScope.getStore()?.active &&
      fs.existsSync(path.join(this.root, MESH_ARCHIVE_CONFIG));
  }

  /**
   * Keyed group commit. The publish queues behind this store's other keyed publishes; when the
   * queue's head acquires `.lock` it commits every queued publish (up to the fairness cap) in one
   * hold, stage by stage, paying each shared directory barrier once (#commitGroup). Each event keeps
   * its own sequence, files, file barriers and error; its retry and recovery are a single publish's.
   */
  async #publishGrouped(input: MeshPublishInput): Promise<MeshEvent> {
    const recoveryDeadline = Date.now() + this.#lock.lockTimeoutMs;
    const relief = { rounds: 0 };
    for (;;) {
      const after: AfterUnlock = {};
      let start: KeyedGroupMember["start"];
      // Off-lock, as for a single publish: validation, encoding and the archive preflight.
      try { start = this.#preparePublish(input, undefined, after, undefined, undefined, this.#group); }
      catch (error) {
        if (!(error instanceof MeshArchiveRecoveryChanged) || Date.now() >= recoveryDeadline) throw error;
        await delay(0);
        continue;
      }
      let resolveTurn!: () => void;
      const arm = (): Promise<void> => new Promise<void>(resolve => { resolveTurn = resolve; });
      const member: KeyedGroupMember = { input, after, start, bytes: 0, deadline: Date.now() + this.#lock.lockTimeoutMs,
        lead: false, turn: arm(), wake: () => { const resolve = resolveTurn; member.turn = arm(); resolve(); } };
      this.#groupQueue.push(member);
      // The queue's head leads; leadership passes to the next head after each hold.
      if (!this.#groupLeading) { this.#groupLeading = true; member.lead = true; }
      while (!member.outcome) {
        if (member.lead) await this.#leadGroup();
        else await member.turn;
      }
      if (member.lead) {
        const next = this.#groupQueue[0];
        if (next) { next.lead = true; next.wake(); } else this.#groupLeading = false;
      }
      const outcome = member.outcome;
      if ("error" in outcome) {
        // A deferred admission wrote nothing: bounded eviction off `.lock`, then this publish queues again.
        if (outcome.error instanceof DedupeCapacityDeferred) {
          await this.#afterDeferredAdmission(relief);
          continue;
        }
        // Neither retry class appended anything for this publish: it starts again, as a single
        // publish does after a raced archive preflight, until its recovery budget runs out.
        const retry = outcome.error instanceof KeyedGroupRetry;
        if ((retry || outcome.error instanceof MeshArchiveRecoveryChanged) && Date.now() < recoveryDeadline) {
          await delay(0);
          continue;
        }
        throw retry ? (outcome.error as KeyedGroupRetry).cause : outcome.error;
      }
      // Committed. Never retry from here (as for a single publish).
      await after.finish?.();
      return outcome.event;
    }
  }

  /** A publish whose receipt is visible: a single publish's off-lock preflight skips the archive for it. */
  #receiptVisible(member: KeyedGroupMember): boolean {
    return fs.existsSync(this.#dedupePath(member.input.dedupeKey!, ".json"));
  }

  /** One hold, led by the queue's head. Off-lock, once for the group: the receipt namespace and the
   * ancestry of the shard the next sequence selects (a single publish prepares both per attempt). */
  async #leadGroup(): Promise<void> {
    const queue = this.#groupQueue, group = this.#group, head = queue[0];
    if (!head) return;
    const settle = (member: KeyedGroupMember, error: unknown): void => {
      queue.splice(queue.indexOf(member), 1);
      member.outcome = { error };
      member.wake();
    };
    let preparation: ReturnType<typeof prepareKeyedPublishNamespace>;
    let prefixArchiveDir: string | undefined;
    let replaysOnly = false;
    try { preparation = prepareKeyedPublishNamespace(this.root); }
    catch (error) {
      // Fails closed as a single publish's preparation does: nothing is appended for the head.
      settle(head, error);
      return;
    }
    try {
      const archive = preparation.prefixScope ? MeshArchive.fromRoot(this.root) : undefined;
      const sequence = archive?.head()?.sequence;
      if (archive && sequence !== undefined) {
        prefixArchiveDir = archive.dir;
        preparation.prefixScope!.prepareArchiveShard(archive.dir, sequence + 1);
      }
    } catch (error) {
      // The archive preparation serves writes. A single publish whose receipt is visible never reads
      // the archive, so neither does a replay here: with a replay at the head, this hold answers the
      // queued replays and admits no write (the first write leads a later hold, which prepares again
      // and fails closed if that fails too). A write at the head fails closed now.
      if (!this.#receiptVisible(head)) {
        settle(head, error);
        return;
      }
      replaysOnly = true;
      prefixArchiveDir = undefined;
    }
    let taken: KeyedGroupMember[] = [];
    const timeHold = this.#groupTiming ??= createKeyedGroupHoldTiming(this.root);
    const waitStarted = performance.now();
    try {
      await this.#lock.withLock(() => timeHold(waitStarted, mark => {
        group.prefixScope = preparation.prefixScope;
        group.prefixArchiveDir = prefixArchiveDir;
        try { taken = this.#commitGroup(queue, preparation.receiptNamespace, replaysOnly, mark); }
        finally { group.prefixScope = undefined; group.prefixArchiveDir = undefined; }
      }), undefined, "publish");
    } catch (error) {
      // No hold (a lock timeout or refusal) took nobody: the head fails as its single publish would,
      // with every member past its own lock budget; the others wait for the next hold. A failure
      // after a hold (an unconfirmed release) changes no committed outcome: each receipt is durable.
      if (!taken.length) {
        const now = Date.now();
        for (const member of [...queue]) if (member === head || member.deadline <= now) settle(member, error);
      }
    }
    for (const member of taken) member.wake();
  }

  /**
   * Under `.lock`: commit up to KEYED_GROUP_MAX_EVENTS queued keyed publishes, stage by stage. Every
   * member finishes a stage before any member starts the next, and each directory barrier a stage
   * owes is paid once, so each crash fence still stands for every member before its next step:
   *   1. each: reserve, durable negative anchor file (temp fsync + rename)  → one shard barrier
   *   2. each: durable intent at its planned live offset                    → one `event-receipts` barrier
   *   3. each, in order: archive line + fdatasync, durable address + shard barrier, live append, archive
   *      commit. The archive's single PENDING record describes one append, so this stage is per event.
   *   4. one live-log barrier (file + namespace) for every appended line
   *   5. each: durable receipt (temp fsync + rename)                        → one `event-receipts` barrier
   *   6. each: intent unlink                                                → one `event-receipts` barrier
   * Per-event errors stay with their event: one that fails leaves exactly a single publish's residue
   * at that point. A failed shared barrier fails the members that owed it. A failure in stage 3 makes
   * the later members retry: their planned offsets no longer hold and nothing of theirs was appended.
   * A replay's receipt is confirmed after release, unless an eviction in this hold confirms it first.
   * `replaysOnly` (the archive preparation failed): admit queued receipt replays up to the first write.
   * Returns the members it took, each with an outcome.
   */
  #commitGroup(queue: KeyedGroupMember[], namespace: ReceiptNamespace | undefined, replaysOnly: boolean, mark?: MarkFencePhase): KeyedGroupMember[] {
    const group = this.#group, members: KeyedGroupMember[] = [], keys = new Set<string>();
    const started = performance.now();
    const fail = (member: KeyedGroupMember, error: unknown): void => {
      if (!member.outcome) member.outcome = { error };
      member.at = undefined;
      try { member.steps?.return(undefined as never); } catch { /* the failure is already recorded */ }
    };
    const advance = (member: KeyedGroupMember, planned?: number): void => {
      group.current = member;
      try {
        const next = member.steps!.next(planned);
        if (next.done) { member.outcome = { event: next.value }; member.at = undefined; return; }
        member.at = next.value.stage;
        if (next.value.stage === "anchor") member.bytes = next.value.bytes;
        if (next.value.stage === "appended") member.live = next.value.live;
      } catch (error) { member.outcome = { error }; member.at = undefined; }
      finally { group.current = undefined; }
    };
    const expect = (member: KeyedGroupMember, stage: KeyedStage["stage"]): void => {
      if (member.at !== undefined && member.at !== stage) fail(member, new Error(`Keyed group member stopped at ${member.at}, not ${stage}`));
    };
    const pay = (phase: "group-anchor-dir-sync" | "group-intent-dir-sync" | "group-receipt-dir-sync" | "group-unlink-dir-sync"): void => {
      if (group.owed.size) mark?.(phase);
      for (const owed of group.owed.values()) {
        try { owed.pay(); } catch (error) { for (const member of owed.members) fail(member, error); }
      }
      group.owed.clear();
    };
    const at = (stage: KeyedStage["stage"]): KeyedGroupMember[] => members.filter(member => member.at === stage);
    try {
      // Admission, FIFO: a member's preparation, recovery, receipt check, admission, sequence and anchor.
      group.uncounted = 0;
      group.replays.clear();
      while (queue.length && members.length < KEYED_GROUP_MAX_EVENTS &&
          (!members.length || performance.now() - started < KEYED_GROUP_MAX_ADMIT_MS)) {
        const member = queue[0]!;
        // One commit per key in a hold: a second publish of the key must see the first one's receipt.
        if (keys.has(member.input.dedupeKey!)) break;
        if (replaysOnly && !this.#receiptVisible(member)) break;
        queue.shift();
        keys.add(member.input.dedupeKey!);
        members.push(member);
        member.after.namespace = namespace;
        mark?.("group-admit");
        member.steps = member.start(mark);
        advance(member);
        expect(member, "anchor");
        if (member.at === "anchor") group.uncounted++;
      }
      pay("group-anchor-dir-sync");
      // Intents, each at the live end plus the lines of the members whose intents precede it.
      mark?.("group-live-offset");
      let offset = 0;
      try { offset = fs.statSync(this.#eventsPath).size; }
      catch (error) { if (errorCode(error) !== "ENOENT") for (const member of at("anchor")) fail(member, error); }
      for (const member of at("anchor")) {
        advance(member, offset);
        expect(member, "intent");
        if (member.at === "intent") offset += member.bytes;
      }
      group.uncounted = 0;
      pay("group-intent-dir-sync");
      // Archive and live append, one member at a time.
      const fresh = new Set<KeyedGroupMember>();
      let broken: unknown;
      for (const member of at("intent")) {
        if (broken !== undefined) { fail(member, new KeyedGroupRetry(broken)); continue; }
        advance(member);
        expect(member, "appended");
        if (member.outcome && "error" in member.outcome) broken = member.outcome.error;
        else fresh.add(member);
      }
      const appended = at("appended");
      if (appended.length) {
        mark?.("group-live-sync"); // File and namespace barrier for the whole group.
        try { this.#confirmEventFile(this.#eventsPath, false, appended.at(-1)!.live); }
        catch (error) { for (const member of appended) fail(member, error); }
      }
      for (const member of at("appended")) { advance(member); expect(member, "receipt"); }
      pay("group-receipt-dir-sync");
      for (const member of at("receipt")) { advance(member); expect(member, "unlinked"); }
      pay("group-unlink-dir-sync");
      for (const member of at("unlinked")) { advance(member); expect(member, "unlinked"); }
      // Once for the group, as a single publish compacts after its own append.
      if (fresh.size) {
        mark?.("group-compact");
        try { this.#compactEventLog(group.replays); }
        catch (error) { for (const member of fresh) if (member.outcome && "event" in member.outcome) member.outcome = { error }; }
      }
    } catch (error) {
      // Defensive: no member may be left without an outcome.
      for (const member of members) fail(member, error);
    } finally {
      group.owed.clear();
      group.uncounted = 0;
      group.replays.clear();
    }
    for (const member of members) if (!member.outcome) fail(member, new Error("Keyed group member did not finish"));
    return members;
  }

  /** Commits a prefix in order under one lock. At most BRIDGE_BATCH_MAX_EVENTS events and
   * BRIDGE_BATCH_MAX_MS of work
   * (checked between events; a synchronous fsync/scheduler stall cannot be preempted).
   * Events retain publish's append/archive/receipt protocol. Under the lock only the appends
   * (and a keyed event's intent fence, or an archive-coupled receipt) run; one live-log barrier
   * runs after release, then each no-archive receipt reacquires .lock for its intent CAS,
   * in order, before the batch resolves (smarty-dev#6729). A failed suffix is retried by
   * the caller after checkpointing the returned committed prefix.
   */
  async publishBatch(inputs: MeshPublishInput[], timing?: LockTimingContext): Promise<MeshEvent[]> {
    if (!inputs.length || inputs.length > 256) throw new Error("Mesh publish batch must contain 1..256 events");
    inputs = inputs.map(input => this.#capturePublication(input));
    const recoveryDeadline = Date.now() + this.#lock.lockTimeoutMs;
    // One checked preparation for the batch, BEFORE any acquisition. Every keyed intent,
    // receipt and unlink still pays its own fresh leaf barrier and revalidates this key.
    // Archive-index/live shared-prefix reuse remains single-publish-only.
    const namespace = inputs.some(input => input.dedupeKey)
      ? prepareReceiptNamespace(path.join(this.root, "event-receipts")) : undefined;
    const relief = { rounds: 0 };
    for (;;) {
      // The after-release work of each event the hold committed, in commit order.
      const committed: AfterUnlock[] = [];
      let events: MeshEvent[];
      let capacityHeadroom: DedupeCapacityHeadroom | undefined;
      try {
        const dedupeKeys = inputs.flatMap(input => input.dedupeKey ? [input.dedupeKey] : []);
        capacityHeadroom = dedupeKeys.length > 0 ? this.#observeDedupeCapacityHeadroom(dedupeKeys, namespace) : undefined;
        const prepared: Array<{ commit: () => MeshEvent; outcome: { appendStarted: boolean; bytes: number }; after: AfterUnlock }> = [];
        for (const input of inputs) {
          const outcome = { appendStarted: false, bytes: 0 }, after: AfterUnlock = { namespace };
          try {
            const steps = this.#preparePublish({ ...input, durable: false }, outcome, after, undefined, capacityHeadroom);
            prepared.push({ commit: () => runSteps(steps()), outcome, after });
          }
          catch (error) { if (error instanceof FabricIdempotencyKeyReusedError || !prepared.length) throw error; break; }
        }
        events = await withInitialMeshLockAcquisition(this.root, () => this.#lock.withLock(() => this.#withDedupeCapacityHeadroom(capacityHeadroom, () => {
          // All keyed inputs, including duplicates and any uncommitted suffix, were reserved.
          // One validated grant therefore covers this hold's own sequence replacements.
          const started = performance.now();
          const events: MeshEvent[] = [];
          let bytes = 0;
          for (const { commit, outcome, after } of prepared) {
            // Keep the entire uncheckpointed prefix inside the retained tail, including
            // a line-boundary slack event, rather than compacting away its recovery IDs.
            if (events.length && (events.length >= BRIDGE_BATCH_MAX_EVENTS || performance.now() - started >= BRIDGE_BATCH_MAX_MS ||
                bytes + 2 * this.maxEventBytes + 1 > this.#retainedEventLogBytes)) break;
            try { events.push(commit()); committed.push(after); bytes += outcome.bytes; }
            catch (error) {
              // A typed key conflict must not become a successful committed prefix. The outer
              // catch still confirms any earlier receipts before propagating the refusal.
              if (error instanceof FabricIdempotencyKeyReusedError) throw error;
              // After append begins, success may be unknown. Stop rather than replay a
              // possibly complete event; a restarted bridge reconciles its committed IDs.
              if (outcome.appendStarted) throw new Error("Mesh batch publication outcome is uncertain; reconcile before retry", { cause: error });
              if (!events.length) throw error;
              break;
            }
          }
          // Compaction stays under the lock, as on main (off-lock compaction: smarty-dev#7002).
          this.#compactEventLog();
          return events;
        }), undefined, "bridge", false, timing));
      } catch (error) {
        // A hold that failed after committing a prefix never retries; its committed receipts
        // still finish (best effort: an intent left behind recovers like a death after append).
        if (committed.length) {
          await this.#finishBatch(committed).catch(() => undefined);
          throw error;
        }
        // The first event's admission deferred (a later one ends the prefix instead): nothing was
        // appended. Bounded eviction runs off `.lock` after this attempt closes, then the batch starts again.
        if (error instanceof DedupeCapacityDeferred) {
          capacityHeadroom?.close();
          await this.#afterDeferredAdmission(relief);
          continue;
        }
        if (!(error instanceof MeshArchiveRecoveryChanged) || Date.now() >= recoveryDeadline) throw error;
        await delay(0);
        continue;
      } finally { capacityHeadroom?.close(); }
      // Test-only process-death fence: committed and released, before any after-release barrier.
      if (process.env.PI_FABRIC_TEST_CRASH_BEFORE_BATCH_BARRIER === "1") process.kill(process.pid, "SIGKILL");
      // Committed. Never retry from here: a failed barrier must not append the events twice.
      await this.#finishBatch(committed);
      return events;
    }
  }

  /** After a batch's release: one live-log barrier for all its appends (each complete before the
   * barrier starts, so a queued group barrier may be shared), then each event's own step in
   * commit order: a no-archive keyed receipt and its intent unlink, or a receipt confirmation. */
  async #finishBatch(committed: AfterUnlock[]): Promise<void> {
    await this.#confirmEventsAfterRelease();
    for (const after of committed) {
      if (after.receipt) await after.receipt();
      else await after.finish?.();
    }
  }

  #capturePublication(input: MeshPublishInput): MeshPublishInput {
    return { ...input, principal: copyFabricPrincipal(input.principal),
      data: typeof input.data === "function" || input.data === undefined ? input.data : jsonClone(input.data) };
  }

  read(input: EventReadInput = {}): MeshEvent[] {
    return this.#readPage(input);
  }

  /** Internal recovery ownership belongs to the calling bridge side, never normal delivery. */
  createRecoveryReader(project: (event: MeshEvent) => string | undefined, signal: AbortSignal): RecoveryReader {
    return new RecoveryReader({
      root: this.root,
      maxEventBytes: this.maxEventBytes,
      horizon: cost => {
        const head = this.latestCursor(cost);
        // Lastless recovery is deliberately stricter than ordinary sequence reconciliation:
        // only complete committed lines authorize archive visibility, never reservations.
        if (head.last) return head.last.sequence;
        // A recovery page is complete or it is an error: there is no page for an unknown horizon.
        const committed = this.#readCommittedSequence(cost);
        if (committed === undefined) throw eventLogShortRead();
        return committed;
      },
      generation: cost => this.#readGeneration(cost),
      hint: (after, generation, inode) => {
        const cached = this.#readHints;
        if (cached?.generation !== generation || cached.inode !== inode) return undefined;
        let boundary: RecoveryHint | undefined;
        for (const hint of [...cached.lines, ...cached.anchors.values()]) {
          if (hint.sequence <= after && (!boundary || hint.sequence > boundary.sequence)) boundary = hint;
        }
        // The asynchronous reader validates size, inode, generation and the ending byte.
        return boundary;
      },
      remember: (after, generation, inode, scanned, boundary) => {
        const cached = this.#readHints?.generation === generation && this.#readHints.inode === inode ? this.#readHints : undefined;
        const anchors = cached?.anchors ?? new Map<number, RecoveryHint>();
        if (boundary) {
          anchors.delete(after);
          anchors.set(after, boundary);
          if (anchors.size > READ_HINT_LINES) anchors.delete(anchors.keys().next().value!);
        }
        if (!scanned.length && !boundary) return;
        const lines = new Map((cached?.lines ?? []).map(hint => [hint.sequence, hint.offset]));
        for (const hint of scanned) lines.set(hint.sequence, hint.offset);
        this.#readHints = { generation, inode, anchors,
          lines: [...lines].sort((left, right) => left[0] - right[0]).slice(-READ_HINT_LINES)
            .map(([sequence, offset]) => ({ sequence, offset })) };
      },
    }, project, signal);
  }

  #readPage(input: EventReadInput, pageLimit?: number): MeshEvent[] {
    const { after, limit: deliveryLimit, filter } = this.#prepareRead(input);
    const limit = pageLimit ?? deliveryLimit;
    const events =
      after === undefined
        ? this.#readRecentEvents(filter, limit)
        : this.#readArchivedAfter(after, filter, limit) ?? this.#readEventsAfter(after, filter, limit);
    return events.map((event) => jsonClone(event));
  }

  /** Same cursor/filter semantics as read(), with archive I/O yielding between chunks. */
  async readAsync(input: EventReadInput = {}): Promise<MeshEvent[]> {
    const { after, limit, filter } = this.#prepareRead(input);
    let events: MeshEvent[];
    if (after === undefined) events = this.#readRecentEvents(filter, limit);
    else {
      const archive = this.#archiveForReadAfter(after);
      const archived = archive && await archive.readAfterAsync(
        after, this.#readLastEventSequence(), (event) => this.#eventMatches(event, filter), limit, filter.topic,
      );
      events = archived?.length ? archived : this.#readEventsAfter(after, filter, limit);
    }
    return events.map((event) => jsonClone(event));
  }

  #prepareRead(input: EventReadInput): { after: number | undefined; limit: number; filter: EventReadInput } {
    // Capture caller-owned options before asynchronous archive reads can yield.
    const filter = { ...input };
    if (filter.topic !== undefined) this.#validateTopic(filter.topic);
    return {
      after: filter.after === undefined ? undefined : Math.max(0, Math.floor(filter.after)),
      limit: Math.max(1, Math.min(Math.floor(filter.limit ?? 100), this.maxReadEvents)),
      filter,
    };
  }

  /**
   * The first committed event after a sequence. From the archive's first sequence on, only the
   * archive answers: it holds each event before the event goes live, so it is one coherent
   * source across a live-log rewrite (smarty-dev#754). Below it, and in a store without the
   * archive, the live log answers: it is the only source there, so an event a rewrite cuts
   * from that range is gone either way.
   */
  nextEventAfter(after: number): MeshEvent | undefined {
    const archive = MeshArchive.fromRoot(this.root);
    const first = archive?.firstSequence();
    if (!archive || first === undefined) return this.#cloned(this.#readEventsAfter(after, {}, 1)[0]);
    if (after + 1 < first) {
      // ponytail: not expected in practice (a newly set archive backfills the whole live log),
      // but the answer stays right if the archive ever starts above a live event.
      const live = this.#readEventsAfter(after, {}, 1)[0];
      if (live && live.sequence < first) return this.#cloned(live);
    }
    return this.#cloned(archive.readAfter(Math.max(after, first - 1), this.#readLastEventSequence(), () => true, 1)[0]);
  }

  /** Archive-authoritative next-event lookup, yielding during archived-history scans. */
  async nextEventAfterAsync(after: number): Promise<MeshEvent | undefined> {
    const archive = MeshArchive.fromRoot(this.root);
    const first = archive?.firstSequence();
    if (!archive || first === undefined) return this.#cloned(this.#readEventsAfter(after, {}, 1)[0]);
    if (after + 1 < first) {
      const live = this.#readEventsAfter(after, {}, 1)[0];
      if (live && live.sequence < first) return this.#cloned(live);
    }
    return this.#cloned((await archive.readAfterAsync(
      Math.max(after, first - 1), this.#readLastEventSequence(), () => true, 1,
    ))[0]);
  }

  #cloned(event: MeshEvent | undefined): MeshEvent | undefined {
    return event ? jsonClone(event) : undefined;
  }

  // A cursor older than the live log reads the archive, which holds every event since it was
  // set (smarty-dev#754). The oldest live sequence changes only when the log is rewritten.
  // Both read APIs use the same generation/inode cache and archive admission boundary.
  #archiveForReadAfter(after: number): MeshArchive | undefined {
    let identity: string;
    try {
      const stat = fs.statSync(this.#eventsPath);
      identity = `${this.#readGeneration()}:${stat.ino}`;
    } catch (error) {
      if (errorCode(error) === "ENOENT") return undefined;
      throw error;
    }
    if (this.#oldestLive?.identity !== identity) this.#oldestLive = { identity, sequence: this.oldestSequence() };
    const oldest = this.#oldestLive.sequence;
    if (oldest === undefined || after + 1 >= oldest) return undefined;
    return MeshArchive.fromRoot(this.root);
  }

  #readArchivedAfter(after: number, input: { topic?: string; to?: string }, limit: number): MeshEvent[] | undefined {
    const archived = this.#archiveForReadAfter(after)
      ?.readAfter(after, this.#readLastEventSequence(), (event) => this.#eventMatches(event, input), limit, input.topic);
    return archived?.length ? archived : undefined;
  }

  // Before a publish, under the lock, bring the live log and the archive level. A publish that
  // stopped between its archive append and its commit is cut back out; if its event did go
  // live, the catch-up below archives it again from the live log. So do events that a store
  // without the archive appended (an older Fabric, or before the archive was set).
  #recoverArchive(archive: MeshArchive, rebootOnly = false, prepared?: MeshArchiveRecoveryPlan,
    liveCatchUp?: PreparedLiveCatchUp, capacityHeadroom?: DedupeCapacityHeadroom): void {
    // Same-boot recovery with no pending record is read-only: do not disable fleet ingress
    // retries merely because archives are enabled. Reboot/pending recovery can mutate BEFORE
    // returning, so consume first (a raced/missing plan throws before promotion).
    if (prepared || archive.pending()) { capacityHeadroom?.invalidate(); consumeInitialMeshLockAdmission(this.root); }
    const recovery = archive.recover(this.#readLastEventSequence(), prepared, rebootOnly);
    if (rebootOnly && !recovery.rebooted) return;
    if (recovery.rebooted) {
      capacityHeadroom?.invalidate();
      consumeInitialMeshLockAdmission(this.root);
      // A power loss took live appends whose archive lines were synced: they go live again,
      // synced this time, before anything else can take their sequences.
      const last = recovery.promote.at(-1);
      if (last) {
        // The promotion below is the other writer of the counter: no census counts across it.
        if (dedupeCensusEnabled()) this.#withdrawDedupeCensus();
        fs.appendFileSync(this.#eventsPath, recovery.promote.map(({ line }) => `${line}\n`).join(""), { encoding: "utf8", mode: 0o600 });
        const descriptor = fs.openSync(this.#eventsPath, "r+");
        try {
          fs.fdatasyncSync(descriptor);
        } finally {
          fs.closeSync(descriptor);
        }
        this.#writeSequence(Math.max(this.#readSequence(), last.event.sequence));
      }
      archive.recovered(last, recovery.promote);
    }
    const archived = archive.head()?.sequence ?? 0;
    if (archived < this.#readLastEventSequence()) {
      if (!liveCatchUp || liveCatchUp.dir !== archive.dir || liveCatchUp.after > archived) throw new MeshArchiveRecoveryChanged();
      capacityHeadroom?.invalidate();
      consumeInitialMeshLockAdmission(this.root);
      archive.catchUp(liveCatchUp.entries.filter(entry => entry.event.sequence > archived));
    }
  }

  #liveLogIdentity(): string {
    try {
      const stat = fs.statSync(this.#eventsPath, { bigint: true });
      return `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs ?? stat.mtimeMs}:${stat.ctimeNs ?? stat.ctimeMs}`;
    } catch (error) { if (errorCode(error) === "ENOENT") return "absent"; throw error; }
  }

  #prepareLiveCatchUp(archive: MeshArchive): PreparedLiveCatchUp | undefined {
    const after = archive.head()?.sequence ?? 0;
    if (after >= this.#readLastEventSequence()) {
      this.#preparedLiveCatchUp = undefined;
      return undefined;
    }
    const identity = this.#liveLogIdentity();
    const cached = this.#preparedLiveCatchUp;
    if (cached?.dir === archive.dir && cached.after === after && cached.identity === identity) return cached;
    // Only complete lines are committed. A torn suffix is repaired under custody;
    // capture its complete byte boundary here so it is never archived by this scan.
    const offset = this.#decodeCursor(this.latestOffset()).offset;
    const entries = this.#liveEntriesAfter(after, offset);
    if (this.#liveLogIdentity() !== identity) throw new MeshArchiveRecoveryChanged();
    return this.#preparedLiveCatchUp = { dir: archive.dir, after, identity, entries };
  }

  // Live lines after a sequence, oldest first. It reads back from the end, so the usual one or
  // two unarchived events cost one chunk.
  #liveEntriesAfter(after: number, endOffset?: number): MeshArchiveEntry[] {
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      let position = Math.min(fs.fstatSync(descriptor).size, endOffset ?? Number.MAX_SAFE_INTEGER);
      let carry = Buffer.alloc(0);
      const entries: MeshArchiveEntry[] = [];
      while (position > 0) {
        const start = Math.max(0, position - EVENT_READ_CHUNK_BYTES);
        const chunk = Buffer.allocUnsafe(position - start);
        fs.readSync(descriptor, chunk, 0, chunk.length, start);
        position = start;
        const text = Buffer.concat([chunk, carry]);
        // Before the first newline, a line may continue in the earlier chunk.
        const split = position === 0 ? 0 : text.indexOf(0x0a) + 1;
        if (split === 0 && position > 0) {
          carry = text;
          continue;
        }
        carry = text.subarray(0, split);
        const lines = text.subarray(split).toString("utf8").split("\n");
        for (let index = lines.length - 1; index >= 0; index--) {
          const line = lines[index];
          if (!line) continue;
          let event: MeshEvent;
          try {
            event = JSON.parse(line) as MeshEvent;
          } catch {
            continue;
          }
          if (typeof event.sequence !== "number") continue;
          if (event.sequence <= after) return entries.reverse();
          entries.push({ event, line });
        }
      }
      return entries.reverse();
    } catch (error) {
      if (errorCode(error) === "ENOENT") return [];
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  /**
   * The sequence of the oldest event still in the log, read from its first line. Undefined when
   * it cannot tell (no log, or no readable event near its start): callers must then keep
   * anything that depends on an event still being replayable.
   */
  oldestSequence(): number | undefined {
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const readBytes = Math.min(fs.fstatSync(descriptor).size, this.maxEventBytes + 1);
      const head = Buffer.allocUnsafe(readBytes);
      const bytesRead = fs.readSync(descriptor, head, 0, readBytes, 0);
      const text = head.subarray(0, bytesRead).toString("utf8");
      for (const line of text.slice(0, text.lastIndexOf("\n") + 1).split("\n")) {
        try {
          const parsed = JSON.parse(line) as { sequence?: unknown };
          if (typeof parsed.sequence === "number" && Number.isSafeInteger(parsed.sequence)) return parsed.sequence;
        } catch { /* skip a malformed line */ }
      }
      return undefined;
    } catch (error) {
      if (errorCode(error) === "ENOENT") return undefined;
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  latestSequence(): number {
    return Math.max(this.#readSequence(), this.#readLastEventSequence());
  }

  /**
   * The sequence of the last complete event line in the live log (it ends in a newline). Never
   * the reservation counter, which latestSequence() includes and a publisher advances under
   * `.lock` before it appends, and never a last line still without its newline. Events are
   * appended in sequence order, so a reader may move its cursor up to this value, and no further,
   * without skipping an event. Zero only when the log has no complete event line.
   */
  lastEventSequence(): number {
    return this.#readLastEventSequence();
  }

  latestOffset(): number {
    return this.latestCursor().cursor;
  }

  /** Tail offset and sequence boundary from the same file handle, never the reservation/archive head. */
  latestCursor(cost?: RecoveryReadCost): { cursor: number; last?: { sequence: number; id: string } } {
    const generation = this.#readGeneration(cost);
    let descriptor: number | undefined;
    let completeOffset = 0;
    let last: { sequence: number; id: string } | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const size = fs.fstatSync(descriptor).size;
      if (size > 0) {
        const lastByte = Buffer.allocUnsafe(1);
        this.#readProbe(descriptor, lastByte, size - 1, cost);
        if (lastByte[0] === 0x0a) {
          completeOffset = size;
        } else {
          const readBytes = Math.min(size, this.maxEventBytes + 1);
          const tail = Buffer.allocUnsafe(readBytes);
          this.#readProbe(descriptor, tail, size - readBytes, cost);
          const newline = tail.lastIndexOf(0x0a);
          completeOffset = newline >= 0 ? size - readBytes + newline + 1 : 0;
        }
      }
      if (completeOffset > 0) {
        // Bounded startup work: just the last complete line, using the captured offset even
        // if another publisher has since appended. A partial append is never an anchor.
        const readBytes = Math.min(completeOffset, this.maxEventBytes + 2);
        const tail = Buffer.allocUnsafe(readBytes);
        const bytesRead = this.#readProbe(descriptor, tail, completeOffset - readBytes, cost);
        if (bytesRead === readBytes) {
          const lineStart = tail.lastIndexOf(0x0a, tail.length - 2) + 1;
          if (lineStart > 0 || readBytes === completeOffset) {
            try {
              if (cost) cost.probeParseAttempts++;
              const event = JSON.parse(tail.subarray(lineStart, tail.length - 1).toString("utf8")) as MeshEvent;
              if (Number.isSafeInteger(event.sequence) && event.sequence > 0 && typeof event.id === "string") {
                last = { sequence: event.sequence, id: event.id };
              }
            } catch { /* unreadable boundary: a saved lastless cursor reconciles conservatively */ }
          }
        }
      }
    } catch (error) {
      if (errorCode(error) !== "ENOENT") throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
    // Sequence zero is a start boundary, not a later reservation that could skip unread work.
    if (completeOffset === 0) last = { sequence: 0, id: "" };
    return { cursor: this.#encodeCursor(generation, completeOffset), ...(last ? { last } : {}) };
  }

  /**
   * Tail cursor at the first complete live event whose sequence is greater than `after`.
   * Scans backward from the live end in bounded chunks, so a recent boundary never reads the
   * unrelated prefix. Returns undefined when more than `maxEvents` complete events follow
   * `after`: the caller's bounded scan would exceed its evidence window.
   */
  cursorAfterSequence(after: number, maxEvents: number): number | undefined {
    if (!Number.isSafeInteger(after) || after < 0) throw new Error("Mesh cursor sequence bound must be a non-negative safe integer");
    if (!Number.isSafeInteger(maxEvents) || maxEvents < 1) throw new Error("Mesh cursor event bound must be a positive safe integer");
    const latest = this.latestCursor();
    const generation = meshCursorGeneration(latest.cursor);
    const endOffset = this.#decodeCursor(latest.cursor).offset;
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const size = fs.fstatSync(descriptor).size;
      const end = Math.min(endOffset, size);
      let position = end;
      let carry = Buffer.alloc(0);
      let firstOffset = end;
      let count = 0;
      while (position > 0) {
        const start = Math.max(0, position - EVENT_READ_CHUNK_BYTES);
        const chunk = Buffer.allocUnsafe(position - start);
        const read = fs.readSync(descriptor, chunk, 0, chunk.length, start);
        if (read !== chunk.length) throw eventLogShortRead();
        const combined = carry.length ? Buffer.concat([chunk, carry]) : chunk;
        position = start;
        const split = position === 0 ? 0 : combined.indexOf(0x0a) + 1;
        if (split === 0 && position > 0) { carry = combined; continue; }
        carry = combined.subarray(0, split);
        const body = combined.subarray(split);
        const bodyStart = position + split;
        const lines: Array<{ start: number; end: number }> = [];
        let lineStart = 0;
        for (let index = 0; index <= body.length; index++) {
          if (index < body.length && body[index] !== 0x0a) continue;
          if (index > lineStart) lines.push({ start: lineStart, end: index });
          lineStart = index + 1;
        }
        for (let index = lines.length - 1; index >= 0; index--) {
          const line = lines[index]!;
          const text = body.subarray(line.start, line.end).toString("utf8").trim();
          if (!text) continue;
          let event: MeshEvent;
          try { event = JSON.parse(text) as MeshEvent; } catch { continue; }
          if (typeof event.sequence !== "number" || !Number.isFinite(event.sequence)) continue;
          if (event.sequence <= after) return this.#encodeCursor(generation, firstOffset);
          count++;
          if (count > maxEvents) return undefined;
          firstOffset = bodyStart + line.start;
        }
      }
      return this.#encodeCursor(generation, firstOffset);
    } catch (error) {
      if (errorCode(error) === "ENOENT") return this.#encodeCursor(generation, endOffset);
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  tail(cursor: number, limit = 100): MeshTailResult {
    const boundedLimit = Math.max(1, Math.min(Math.floor(limit), this.maxReadEvents));
    const generation = this.#readGeneration();
    const decoded = this.#decodeCursor(cursor);
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const size = fs.fstatSync(descriptor).size;
      let position = decoded.generation === generation ? Math.min(decoded.offset, size) : 0;
      if (position > 0) {
        const previousByte = Buffer.allocUnsafe(1);
        fs.readSync(descriptor, previousByte, 0, 1, position - 1);
        if (previousByte[0] !== 0x0a) position = 0;
      }
      if (position >= size) {
        return { events: [], nextOffset: this.#encodeCursor(generation, position) };
      }
      const chunkBytes = Math.min(
        size - position,
        Math.max(this.maxEventBytes + 1, EVENT_READ_PAGE_BYTES),
      );
      const buffer = Buffer.allocUnsafe(chunkBytes);
      const bytesRead = fs.readSync(descriptor, buffer, 0, chunkBytes, position);
      const events: MeshEvent[] = [];
      const cursors: number[] = [];
      let lineStart = 0;
      let consumed = 0;
      for (let index = 0; index < bytesRead; index++) {
        if (buffer[index] !== 0x0a) continue;
        const line = buffer.subarray(lineStart, index).toString("utf8").trim();
        lineStart = index + 1;
        consumed = lineStart;
        if (line) {
          try {
            const event = JSON.parse(line) as MeshEvent;
            if (typeof event.sequence === "number") {
              events.push(event);
              cursors.push(this.#encodeCursor(generation, position + consumed));
            }
          } catch { /* skip malformed mesh log line */ }
        }
        if (events.length >= boundedLimit) break;
      }
      return {
        events: events.map((event) => jsonClone(event)),
        nextOffset: this.#encodeCursor(generation, position + consumed),
        cursors,
      };
    } catch (error) {
      if (errorCode(error) === "ENOENT") {
        return { events: [], nextOffset: this.#encodeCursor(generation, 0) };
      }
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  #readRecentEvents(
    input: { topic?: string; to?: string },
    limit: number,
  ): MeshEvent[] {
    let events: MeshEvent[] = [];
    let before: number | undefined;
    while (events.length < limit) {
      const page = readJsonlPage(
        this.#eventsPath,
        this.maxReadEvents,
        before,
        Math.max(this.maxEventBytes + 1, EVENT_READ_PAGE_BYTES),
      );
      const pageEvents: MeshEvent[] = [];
      for (const line of page.lines) {
        const parsed = line.parsed;
        if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) continue;
        const event = parsed as MeshEvent;
        if (typeof event.sequence !== "number" || !this.#eventMatches(event, input)) continue;
        pageEvents.push(event);
      }
      events = [...pageEvents, ...events].slice(-limit);
      if (!page.hasMore || page.before === undefined || page.before === before) break;
      before = page.before;
    }
    return events;
  }

  #readEventsAfter(
    after: number,
    input: { topic?: string; to?: string },
    limit: number,
  ): MeshEvent[] {
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const stat = fs.fstatSync(descriptor);
      const size = stat.size;
      const events: MeshEvent[] = [];
      // Sequences rise in log order (appends run under the lock), so every line before the
      // hint has a sequence at or below it and cannot match a read after it. Without this,
      // each read scanned the whole log (tens of MB on the fleet) from the start
      // (smarty-dev#557). A rotated log is a new file and generation, and the hint must end a line.
      const generation = this.#readGeneration();
      const cached = this.#readHints?.generation === generation && this.#readHints.inode === stat.ino
        ? this.#readHints : undefined;
      const hints = cached?.lines ?? [];
      const anchors = cached?.anchors ?? new Map<number, { sequence: number; offset: number }>();
      let boundary: { sequence: number; offset: number } | undefined;
      for (const hint of [...hints, ...anchors.values()]) {
        if (hint.sequence <= after && (!boundary || hint.sequence > boundary.sequence)) boundary = hint;
      }
      let position = 0;
      if (boundary && boundary.offset <= size && this.#endsLine(descriptor, boundary.offset)) position = boundary.offset;
      else boundary = undefined;
      const scanned: Array<{ sequence: number; offset: number }> = [];
      let lineChunks: Buffer[] = [];
      let lineBytes = 0;
      let skippingOversizedLine = false;
      let reachedLimit = false;

      const emitLine = (lineEnd?: number): void => {
        if (!skippingOversizedLine && lineBytes > 0) {
          const decoded = Buffer.concat(lineChunks, lineBytes).toString("utf8");
          const line = decoded.endsWith(String.fromCharCode(13)) ? decoded.slice(0, -1) : decoded;
          try {
            const event = JSON.parse(line) as MeshEvent;
            if (typeof event.sequence === "number" && lineEnd !== undefined) {
              const hint = { sequence: event.sequence, offset: lineEnd };
              scanned.push(hint);
              if (event.sequence <= after) boundary = hint;
              if (scanned.length > 2 * READ_HINT_LINES) scanned.splice(0, scanned.length - READ_HINT_LINES);
            }
            if (
              typeof event.sequence === "number" &&
              event.sequence > after &&
              this.#eventMatches(event, input)
            ) {
              events.push(event);
              reachedLimit = events.length >= limit;
            }
          } catch { /* skip malformed mesh log line */ }
        }
        lineChunks = [];
        lineBytes = 0;
        skippingOversizedLine = false;
      };

      while (position < size && !reachedLimit) {
        const readLength = Math.min(EVENT_READ_CHUNK_BYTES, size - position);
        const chunk = Buffer.allocUnsafe(readLength);
        const bytesRead = fs.readSync(descriptor, chunk, 0, readLength, position);
        if (bytesRead <= 0) break;
        const chunkStart = position;
        position += bytesRead;
        const captured = chunk.subarray(0, bytesRead);
        let segmentStart = 0;
        while (segmentStart < captured.length && !reachedLimit) {
          const newline = captured.indexOf(0x0a, segmentStart);
          const segmentEnd = newline < 0 ? captured.length : newline;
          const segment = captured.subarray(segmentStart, segmentEnd);
          if (!skippingOversizedLine) {
            if (lineBytes + segment.length <= this.maxEventBytes) {
              if (segment.length > 0) lineChunks.push(segment);
              lineBytes += segment.length;
            } else {
              lineChunks = [];
              lineBytes = 0;
              skippingOversizedLine = true;
            }
          }
          if (newline < 0) break;
          emitLine(chunkStart + newline + 1);
          segmentStart = newline + 1;
        }
      }
      if (!reachedLimit && (lineBytes > 0 || skippingOversizedLine)) emitLine();
      // A page can read hundreds of events beyond `after` while its caller waits at a grace
      // boundary. Keeping only the last 128 lines evicted that boundary on every poll, making
      // idle wakes scan the entire fleet log twice. Retain bounded reader anchors separately;
      // they use the same generation/inode/line-end checks, never delivery authority (#2039).
      if (boundary) {
        anchors.delete(after);
        anchors.set(after, boundary);
        if (anchors.size > READ_HINT_LINES) anchors.delete(anchors.keys().next().value!);
      }
      if (scanned.length > 0 || boundary) {
        const lines = new Map(hints.map((hint) => [hint.sequence, hint.offset]));
        for (const line of scanned) lines.set(line.sequence, line.offset);
        this.#readHints = {
          generation,
          inode: stat.ino,
          anchors,
          lines: [...lines].sort((left, right) => left[0] - right[0]).slice(-READ_HINT_LINES)
            .map(([sequence, offset]) => ({ sequence, offset })),
        };
      }
      return events;
    } catch (error) {
      if (errorCode(error) === "ENOENT") return [];
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  #endsLine(descriptor: number, offset: number): boolean {
    if (offset === 0) return true;
    const byte = Buffer.allocUnsafe(1);
    return fs.readSync(descriptor, byte, 0, 1, offset - 1) === 1 && byte[0] === 0x0a;
  }

  #eventMatches(event: MeshEvent, input: { topic?: string; to?: string }): boolean {
    if (input.topic !== undefined && event.topic !== input.topic) return false;
    if (input.to !== undefined && event.to !== input.to) return false;
    return true;
  }

  #readGeneration(cost?: RecoveryReadCost): number {
    try {
      if (cost) cost.metadataReadCalls++;
      const bytes = fs.readFileSync(this.#generationPath);
      if (cost) { cost.metadataReadBytes += bytes.length; cost.metadataParseAttempts++; }
      const parsed: unknown = JSON.parse(bytes.toString("utf8"));
      return typeof parsed === "number" && Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : 0;
    } catch {
      return 0;
    }
  }

  #encodeCursor(generation: number, offset: number): number {
    const cursor = generation * CURSOR_OFFSET_BASE + offset;
    if (!Number.isSafeInteger(cursor) || cursor < 0) {
      throw new Error("Fabric mesh cursor exhausted its safe integer range");
    }
    return cursor;
  }

  #decodeCursor(cursor: number): { generation: number; offset: number } {
    if (!Number.isSafeInteger(cursor) || cursor < 0) return { generation: -1, offset: 0 };
    return {
      generation: Math.floor(cursor / CURSOR_OFFSET_BASE),
      offset: cursor % CURSOR_OFFSET_BASE,
    };
  }

  /**
   * Under .lock, at admission: the authoritative names-only count of keys, one slot per key
   * even while both a receipt and its pending intent are present. `uncounted`: keys admitted earlier in this
   * hold whose intents are not on disk yet (a group's earlier members); they count and are never evictable.
   * Room: the census records the count and the key is admitted. Full: nothing is read or evicted under this
   * hold. With an evictable receipt the admission defers BEFORE this publish writes anything (no sequence, no
   * intent): the publish releases `.lock`, #relieveDedupeCapacity judges every receipt off-lock and evicts in
   * bounded re-validated slices, and admission runs again from the start. With every key protected by an
   * intent the store is full: MeshDedupeStoreFullError, before any append.
   */
  #admitDedupeKey(census: boolean, uncounted: number): void {
    let names: string[];
    try { names = fs.readdirSync(path.join(this.root, "event-receipts")); }
    catch (error) { if (errorCode(error) === "ENOENT") return; throw error; }
    const { count, settled } = dedupeNames(names);
    // A full count is a true census too: it keeps every later admission off the census until eviction.
    if (census) this.#recordDedupeCensus(count + uncounted);
    if (count + uncounted < this.#maxDedupeReceipts) return;
    if (!settled.length) throw new MeshDedupeStoreFullError(this.#maxDedupeReceipts);
    throw new DedupeCapacityDeferred();
  }

  /** Off `.lock`, after a deferred admission: run (or join) one capacity pass, then the caller admits again.
   * A pass that removed nothing and left no room refused every evictable receipt (replaced, refreshed, newly
   * protected or not removable), and each still counts: the store is full, as the in-lock pass concluded. */
  async #afterDeferredAdmission(relief: { rounds: number }): Promise<void> {
    const { removed, room } = await this.#relieveDedupeCapacity();
    if ((!removed && !room) || ++relief.rounds >= DEDUPE_RELIEF_MAX_ROUNDS) throw new MeshDedupeStoreFullError(this.#maxDedupeReceipts);
  }

  /** Shared by the stores of this process on one root with the same bounds. */
  #relieveDedupeCapacity(): Promise<DedupeRelief> {
    const key = `${this.root}\0${this.#maxDedupeReceipts}\0${this.#dedupeReceiptTtlMs}`;
    const running = dedupeRelief.get(key);
    if (running) return running;
    const pass = this.#evictDedupeLowWater();
    dedupeRelief.set(key, pass);
    const clear = (): void => { if (dedupeRelief.get(key) === pass) dedupeRelief.delete(key); };
    pass.then(clear, clear);
    return pass;
  }

  /** The receipt's judged payload: its key must name this file. */
  #judgeDedupeReceipt(file: string, text: string): MeshEvent {
    const event = JSON.parse(text) as MeshEvent;
    if (typeof event.dedupeKey !== "string" || this.#dedupePath(event.dedupeKey, ".json") !== file ||
        typeof event.id !== "string" || !Number.isSafeInteger(event.sequence) ||
        !Number.isFinite(event.createdAt)) {
      throw new Error("Invalid event publication receipt");
    }
    return event;
  }

  /**
   * The low-water refill at the cap. Off `.lock`: list, lstat each settled receipt (its
   * identity, before its age is read), read and parse it, and sort oldest first (sequence, then name, breaks
   * ties), yielding to the event loop between slices of reads. Then, per `.lock` hold, #evictDedupeSlice removes
   * at most DEDUPE_EVICTION_SLICE of them after re-validating each, and releases. It stops at the low-water mark
   * (1/20 of the cap below it, at least one slot) once no older receipt is past its TTL, as the in-lock pass did.
   * A pending intent's key is never a candidate and never removed. At least one slice runs, so the outcome's
   * room is always from a count under `.lock` (or from an off-lock count that already had room).
   */
  async #evictDedupeLowWater(): Promise<DedupeRelief> {
    const directory = path.join(this.root, "event-receipts");
    let names: string[];
    try { names = fs.readdirSync(directory); }
    catch (error) { if (errorCode(error) === "ENOENT") return { removed: 0, room: true }; throw error; }
    const { count, settled } = dedupeNames(names);
    // Another writer made room since the deferral: admission decides again under `.lock`.
    if (count < this.#maxDedupeReceipts) return { removed: 0, room: true };
    const candidates: DedupeEvictionCandidate[] = [];
    for (const [index, name] of settled.entries()) {
      if (index > 0 && index % DEDUPE_EVICTION_SLICE === 0) await delay(0);
      const file = path.join(directory, name);
      let stat: fs.Stats, text: string;
      try {
        // The judged receipt's identity, captured before its age is read.
        stat = fs.lstatSync(file);
        if (!stat.isFile()) continue; // Never evicted; it still counts.
        text = fs.readFileSync(file, "utf8");
      } catch (error) { if (errorCode(error) === "ENOENT") continue; throw error; }
      const event = this.#judgeDedupeReceipt(file, text);
      candidates.push({ file, key: name.slice(0, -".json".length), stat, createdAt: event.createdAt, sequence: event.sequence });
    }
    candidates.sort((a, b) => a.createdAt - b.createdAt || a.sequence - b.sequence || a.file.localeCompare(b.file));
    let removed = 0;
    for (let next = 0; ;) {
      const slice = await this.#lock.withLock(() => this.#evictDedupeSlice(directory, candidates, next), undefined,
        "publish", false, { operation: "dedupe-eviction", phase: "slice" });
      removed += slice.removed;
      if (slice.done) return { removed, room: slice.keys < this.#maxDedupeReceipts };
      next = slice.next;
    }
  }

  /**
   * Under `.lock`: one slice of the low-water refill. Work is bounded by DEDUPE_EVICTION_SLICE candidates, never
   * by the store: no payload is read here. It counts keys now (#lockedDedupeKeys), then for each next candidate,
   * in the off-lock order: stops at the low-water mark once the candidate is within its TTL; skips a key that has
   * a pending intent now; skips a receipt that is gone, or replaced or refreshed since it was judged (same lstat
   * identity, else refused: it still counts); first confirms any replay of this process answered from it and not
   * confirmed yet (replaysAwaitingConfirmation; a group hold's in-hold replays are among them), keeping it if that
   * fails; then removes only that judged inode (verifiedRemove). Removals are
   * persisted with one namespace barrier, and the census follows the count, before `.lock` is released.
   */
  #evictDedupeSlice(directory: string, candidates: readonly DedupeEvictionCandidate[], start: number):
    { next: number; removed: number; done: boolean; keys: number } {
    const counted = this.#lockedDedupeKeys(directory);
    if (!counted) return { next: start, removed: 0, done: true, keys: 0 };
    let count = counted.keys;
    // Never above the admission limit: a cap of 20 or fewer keeps evicting exactly one key.
    const target = Math.min(this.#maxDedupeReceipts - 1,
      this.#maxDedupeReceipts - Math.ceil(this.#maxDedupeReceipts / DEDUPE_EVICTION_BATCH_DIVISOR));
    const now = Date.now();
    const satisfied = (receipt: DedupeEvictionCandidate): boolean =>
      now - receipt.createdAt < this.#dedupeReceiptTtlMs && count <= target;
    const end = Math.min(candidates.length, start + DEDUPE_EVICTION_SLICE);
    let index = start, removed = 0;
    try {
      for (; index < end; index++) {
        const receipt = candidates[index]!;
        if (satisfied(receipt)) break;
        if (fs.existsSync(path.join(directory, `${receipt.key}.pending.json`))) continue;
        let current: fs.Stats;
        try { current = fs.lstatSync(receipt.file); }
        catch (error) { if (errorCode(error) === "ENOENT") continue; throw error; }
        if (!sameJudgedReceipt(current, receipt.stat)) continue;
        // A replay answered from this receipt is confirmed first, as its own after-release step would; if that
        // fails the receipt is kept (it still counts) and the replay confirms or fails on its own.
        const waiting = replaysAwaitingConfirmation.get(receipt.file);
        if (waiting && ![...waiting].map(confirm => confirm()).every(Boolean)) continue;
        // File-only (main's non-recursive rmSync off Linux); verifiedRemove's `.retention-graveyard-<pid>` is never
        // a candidate name, so a refused entry left there is never enumerated or counted.
        if (verifiedRemove(receipt.file, receipt.stat, { deleter: "meshDedupeReceiptPrune",
          fallback: () => { fs.rmSync(receipt.file, { force: true }); return true; } }).removed) {
          count--; removed++;
          // Every replay of it is confirmed: none needs this entry again, even if its own step never runs.
          if (waiting) replaysAwaitingConfirmation.delete(receipt.file);
        }
      }
    } finally {
      // Persist this slice's removals before release, including any completed before a later failure.
      if (removed > 0) syncPathNamespace(directory);
      counted.record(count, removed);
    }
    const done = index >= candidates.length || satisfied(candidates[index]!);
    // A pass about to report a full store having removed nothing does not rest on a census bound (unkeyed
    // reservations inflate it): it counts the names, as the in-lock pass did before refusing.
    if (done && !removed && count >= this.#maxDedupeReceipts && !counted.exact) {
      try { count = dedupeNames(fs.readdirSync(directory)).count; }
      catch (error) { if (errorCode(error) !== "ENOENT") throw error; count = 0; }
    }
    return { next: index, removed, done, keys: count };
  }

  /**
   * Under `.lock`: an upper bound on the keys now, for an eviction slice. The census and the sequences reserved
   * since it, when admission could trust it (a trusted counter, one boot, within DEDUPE_CENSUS_CREDIT): then no
   * listing either. Its update keeps the census's own sequence and lowers its count by the keys this slice
   * removed, so the credit window it was taken in is never extended. Otherwise the names-only listing, which
   * records a fresh census when the counter is trusted, as admission does.
   */
  #lockedDedupeKeys(directory: string): { keys: number; exact: boolean; record: (keys: number, removed: number) => void } | undefined {
    const counter = this.#readSequenceState();
    const lastLive = this.#readLastEventSequence();
    const census = dedupeCensusEnabled() && counter.known ? this.#readDedupeCensus() : undefined;
    const trusted = counter.known && counter.value >= Math.max(this.#reservationHighWater, lastLive, census?.sequence ?? 0);
    const since = counter.value - (census?.sequence ?? 0);
    if (census && trusted && since <= DEDUPE_CENSUS_CREDIT) {
      return { keys: census.keys + since, exact: false, record: (_keys, removed) => {
        if (removed > 0) this.#lowerDedupeCensus(census, removed);
      } };
    }
    let names: string[];
    try { names = fs.readdirSync(directory); }
    catch (error) { if (errorCode(error) === "ENOENT") return undefined; throw error; }
    return { keys: dedupeNames(names).count, exact: true, record: keys => { if (trusted) this.#recordDedupeCensus(keys); } };
  }

  /** The same census, less the keys an eviction slice removed (each had no intent, so its key is gone).
   * A failed write leaves the older census, which stays a true bound. */
  #lowerDedupeCensus(census: { keys: number; sequence: number }, removed: number): void {
    if (!dedupeCensusEnabled()) return;
    try {
      const boot = dedupeCensusBootId();
      if (boot === undefined) return;
      atomicWrite(this.#censusPath, { format: 1, boot, keys: Math.max(0, census.keys - removed), sequence: census.sequence });
    } catch { /* Admission then lists again. */ }
  }

  /** Under .lock, compaction only: expire receipts past their TTL and keep at most the cap. One key consumes
   * one slot even while both receipt and pending intent are present, and a pending intent's key is never
   * removed. Compaction keeps this serialized scan, payload reads and retirement with its other locked work
   * (it settles every intent and rewrites the live log in the same hold); admission never runs it
   * (#admitDedupeKey defers to the bounded off-lock eviction instead).
   * `replays`: receipts a group's replays in this hold answered from, not yet confirmed. Each is
   * confirmed just before it is evicted, as its replay would have after release; one that cannot be
   * confirmed fails its replay and is kept (it still counts). */
  #pruneDedupeReceipts(replays?: ReadonlyMap<string, () => boolean>): number {
    const directory = path.join(this.root, "event-receipts");
    let names: string[];
    try { names = fs.readdirSync(directory); }
    catch (error) { if (errorCode(error) === "ENOENT") return 0; throw error; }
    const { count: initialCount, settled } = dedupeNames(names);
    let count = initialCount;
    const target = this.#maxDedupeReceipts;
    const candidates = settled.map(name => {
      const file = path.join(directory, name);
      // The judged receipt's identity, captured before its age is read.
      const stat = fs.lstatSync(file);
      const event = this.#judgeDedupeReceipt(file, fs.readFileSync(file, "utf8"));
      return { file, stat, createdAt: event.createdAt, sequence: event.sequence };
    });
    candidates.sort((a, b) => a.createdAt - b.createdAt || a.sequence - b.sequence || a.file.localeCompare(b.file));
    const now = Date.now();
    try {
      for (const receipt of candidates) {
        if (now - receipt.createdAt < this.#dedupeReceiptTtlMs && count <= target) break;
        if (replays?.get(receipt.file)?.() === false) continue;
        // A replaced or refreshed receipt is refused and still counts: admission fails closed.
        // File-only (main's non-recursive rmSync); the names above are exact hex patterns, so verifiedRemove's
        // `.retention-graveyard-<pid>` directory (and a refused entry left inside it) is never enumerated or counted.
        if (receipt.stat.isFile() && verifiedRemove(receipt.file, receipt.stat, { deleter: "meshDedupeReceiptPrune",
          fallback: () => { fs.rmSync(receipt.file, { force: true }); return true; } }).removed) count--;
      }
    } finally {
      // Persist removals once per pass, including any completed before a later unlink failed.
      if (count < initialCount) syncPathNamespace(directory);
    }
    this.#recordDedupeCensus(count);
    return count;
  }

  /** Highest complete event sequence in the live log before a byte offset. */
  #lastSequenceBefore(descriptor: number, endOffset: number): number | undefined {
    let position = endOffset;
    let carry = Buffer.alloc(0);
    while (position > 0) {
      const start = Math.max(0, position - EVENT_READ_CHUNK_BYTES);
      const chunk = Buffer.allocUnsafe(position - start);
      if (fs.readSync(descriptor, chunk, 0, chunk.length, start) !== chunk.length) throw eventLogShortRead();
      position = start;
      const bytes = Buffer.concat([chunk, carry]);
      let complete = bytes;
      if (position > 0) {
        const firstNewline = bytes.indexOf(0x0a);
        if (firstNewline < 0) { carry = bytes; continue; }
        carry = bytes.subarray(0, firstNewline + 1);
        complete = bytes.subarray(firstNewline + 1);
      }
      let end = complete.length;
      while (end > 0) {
        if (complete[end - 1] === 0x0a) end--;
        if (end === 0) break;
        const priorNewline = complete.lastIndexOf(0x0a, end - 1);
        const line = complete.subarray(priorNewline + 1, end).toString("utf8");
        end = priorNewline < 0 ? 0 : priorNewline;
        if (!line) continue;
        try {
          const parsed = JSON.parse(line) as { sequence?: unknown };
          if (typeof parsed.sequence === "number" && Number.isSafeInteger(parsed.sequence)) return parsed.sequence;
        } catch { /* skip malformed lines */ }
      }
      if (position === 0) break;
    }
    return undefined;
  }

  /** `replays`: a group hold's unconfirmed replay receipts (#pruneDedupeReceipts). */
  #compactEventLog(replays?: ReadonlyMap<string, () => boolean>): void {
    // Never rewrite away an event named by a durable intent. Resolve every intent while
    // the publish lock is held, before taking the retained tail snapshot.
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      if (fs.fstatSync(descriptor).size <= this.#maxEventLogBytes) return;
      fs.closeSync(descriptor);
      descriptor = undefined;
      let archive: MeshArchive | undefined;
      try { archive = MeshArchive.fromRoot(this.root); }
      catch (error) {
        diagnostics.warn("src/mesh/event-log.ts", `[pi-fabric] mesh event-log compaction skipped: cannot read event archive configuration: ${error instanceof Error ? error.message : String(error)}`);
        return;
      }
      this.#settleDedupeIntents(archive);
      this.#settleOutboxes(archive);
      this.#pruneDedupeReceipts(replays);
      try {
        if (!archive) {
          archive = ensureDefaultMeshArchive(this.root);
          const prepared = archive.prepareRecovery(this.#readLastEventSequence());
          const liveCatchUp = this.#prepareLiveCatchUp(archive);
          this.#recoverArchive(archive, false, prepared, liveCatchUp);
        }
      } catch (error) {
        diagnostics.warn("src/mesh/event-log.ts", `[pi-fabric] mesh event-log compaction skipped: event archive is not ready: ${error instanceof Error ? error.message : String(error)}`);
        return;
      }
      descriptor = fs.openSync(this.#eventsPath, "r");
      const size = fs.fstatSync(descriptor).size;
      if (size <= this.#maxEventLogBytes) return;
      const readBytes = Math.min(
        size,
        this.#retainedEventLogBytes + this.maxEventBytes + 1,
      );
      const buffer = Buffer.allocUnsafe(readBytes);
      const bytesRead = fs.readSync(descriptor, buffer, 0, readBytes, size - readBytes);
      const captured = buffer.subarray(0, bytesRead);
      const retentionBoundary = Math.max(0, captured.length - this.#retainedEventLogBytes);
      const newline = retentionBoundary === 0 ? -1 : captured.indexOf(0x0a, retentionBoundary);
      const retainedStart = retentionBoundary === 0 ? 0 : newline >= 0 ? newline + 1 : captured.length;
      const retained = captured.subarray(retainedStart);
      try {
        const droppedEnd = size - bytesRead + retainedStart;
        const highestDropped = droppedEnd > 0 ? this.#lastSequenceBefore(descriptor, droppedEnd) : undefined;
        if (droppedEnd > 0 && highestDropped === undefined) {
          diagnostics.warn("src/mesh/event-log.ts", "[pi-fabric] mesh event-log compaction skipped: cannot determine the last sequence being dropped");
          return;
        }
        const archivedHead = archive.head()?.sequence ?? 0;
        if (highestDropped !== undefined && archivedHead < highestDropped) {
          diagnostics.warn("src/mesh/event-log.ts", `[pi-fabric] mesh event-log compaction skipped: archive head ${archivedHead} does not cover dropped sequence ${highestDropped}`);
          return;
        }
      } catch (error) {
        diagnostics.warn("src/mesh/event-log.ts", `[pi-fabric] mesh event-log compaction skipped: cannot verify archive coverage: ${error instanceof Error ? error.message : String(error)}`);
        return;
      }
      fs.closeSync(descriptor);
      descriptor = undefined;
      // Persist both the retained bytes and the rename. Later intents may name offsets in
      // this generation; a reboot must not resurrect its unsynced predecessor or lose bytes.
      writeFileAtomic(this.#eventsPath, retained, { durable: true });
      atomicWrite(this.#generationPath, this.#readGeneration() + 1);
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  #repairEventLog(capacityHeadroom?: DedupeCapacityHeadroom): void {
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r+");
      const size = fs.fstatSync(descriptor).size;
      if (size === 0) return;
      const lastByte = Buffer.allocUnsafe(1);
      if (this.#readProbe(descriptor, lastByte, size - 1) !== 1) throw eventLogShortRead();
      if (lastByte[0] === 0x0a) return;
      // An end that could not be read is not an end to cut at, and not a tail to append behind.
      const complete = this.#completeEnd(descriptor, size);
      if (complete === undefined) throw eventLogShortRead();
      capacityHeadroom?.invalidate();
      consumeInitialMeshLockAdmission(this.root);
      fs.ftruncateSync(descriptor, complete);
    } catch (error) {
      if (errorCode(error) !== "ENOENT") throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  #readLastEventSequence(): number {
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const size = fs.fstatSync(descriptor).size;
      if (size === 0) return 0;
      const window = Math.min(size, this.maxEventBytes + 1);
      // Every publish commit (each event of a batch) calls this under `.lock`. A small probe of
      // the window's end usually holds the last line; only if none of its complete lines parses
      // is the whole window read (smarty-dev#6729).
      if (window > LAST_LINE_PROBE_BYTES) {
        const found = this.#lastSequenceIn(descriptor, size, LAST_LINE_PROBE_BYTES, false);
        if (found !== undefined) return found;
      }
      // A window that decodes no line is not an empty log: the last line may be longer than this
      // store's maxEventBytes (a store with a larger limit wrote it) or a long torn append. Zero
      // there parked a reader that had events to read, and cut the archive read short
      // (pi-fabric#2106). Widen until a line decodes; zero only when no line of the log does.
      for (let bytes = window; ; bytes = Math.min(size, bytes * 2)) {
        const found = this.#lastSequenceIn(descriptor, size, bytes, bytes === size);
        if (found !== undefined || bytes === size) return found ?? 0;
      }
    } catch (error) {
      if (errorCode(error) === "ENOENT") return 0;
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  /**
   * The highest committed sequence: the last parsable line that ends in a newline. A line without
   * its newline is an append in progress (or one a crash cut, which repair truncates), and the
   * reservation counter is never read. Zero without a complete event line (smarty-dev#9313).
   *
   * Undefined when the sequence is unknown: the file ended before a sampled window could be read.
   * This read holds no lock, so a repair may cut a torn suffix in place between the size sample
   * and the read. That is an ordinary race, not a fault, and not zero either: zero says the log
   * has no complete event. A caller makes no progress on unknown and reads again.
   */
  #readCommittedSequence(cost?: RecoveryReadCost): number | undefined {
    let descriptor: number | undefined;
    try {
      descriptor = fs.openSync(this.#eventsPath, "r");
      const size = fs.fstatSync(descriptor).size;
      if (size === 0) return 0;
      const complete = this.#completeEnd(descriptor, size, cost);
      if (complete === undefined) return undefined;
      if (complete === 0) return 0;
      return this.#lastSequenceIn(descriptor, complete, Math.min(complete, this.maxEventBytes + 2), true, cost) ?? 0;
    } catch (error) {
      if (errorCode(error) === "ENOENT") return 0;
      if (errorCode(error) === EVENT_LOG_SHORT_READ) return undefined;
      throw error;
    } finally {
      if (descriptor !== undefined) fs.closeSync(descriptor);
    }
  }

  /**
   * The offset just after the file's last newline: where its last complete line ends. Bytes after
   * it are an append in progress or one a crash cut, and such a cut line can be longer than this
   * store's maxEventBytes (a store with a larger limit wrote it). So a window without a newline
   * is not a log without a complete line: step back a window at a time. Zero only when the whole
   * file holds no newline. Undefined when a window could not be read in full: only bytes read
   * from the file are searched, so an unread window says nothing about where a line ends.
   */
  #completeEnd(descriptor: number, size: number, cost?: RecoveryReadCost): number | undefined {
    for (let end = size; end > 0;) {
      const tail = Buffer.allocUnsafe(Math.min(end, this.maxEventBytes + 1));
      if (this.#readProbe(descriptor, tail, end - tail.length, cost) !== tail.length) return undefined;
      const newline = tail.lastIndexOf(0x0a);
      if (newline >= 0) return end - tail.length + newline + 1;
      end -= tail.length;
    }
    return 0;
  }

  /** Fills `bytes` from `position` and returns the bytes read. One readSync may return fewer bytes
   * than asked, so this reads on from where it stopped; fewer than `bytes.length` only when the
   * file ends first, and the rest of the buffer is then not file content. Recovery probes count
   * readSync attempts/returned bytes once; readFile's internals are not probes. */
  #readProbe(descriptor: number, bytes: Buffer, position: number, cost?: RecoveryReadCost): number {
    let filled = 0;
    while (filled < bytes.length) {
      if (cost) cost.probeReadCalls++;
      const count = fs.readSync(descriptor, bytes, filled, bytes.length - filled, position + filled);
      if (!(count > 0)) break;
      if (cost) cost.probeReadBytes += count;
      filled += count;
    }
    return filled;
  }

  /** The last parsable sequence among the complete lines of the file's last `bytes`, last line
   * first, decoding only the lines it tries. Bytes after the last newline are an append in
   * progress or one cut short, never an event. UTF-8 never has a 0x0a byte inside a character,
   * so these are the lines a whole-text split yields. A probe (`whole` false) never parses its
   * first segment, which may be a cut line: undefined sends the caller to a wider window. */
  #lastSequenceIn(descriptor: number, size: number, bytes: number, whole: boolean, cost?: RecoveryReadCost): number | undefined {
    const tail = Buffer.allocUnsafe(bytes);
    if (this.#readProbe(descriptor, tail, size - bytes, cost) !== bytes) throw eventLogShortRead();
    for (let end = tail.lastIndexOf(0x0a); end > 0;) {
      const newline = tail.lastIndexOf(0x0a, end - 1);
      if (newline < 0 && !whole) return undefined;
      const line = tail.toString("utf8", newline + 1, end).trim();
      end = Math.max(newline, 0);
      if (!line) continue;
      try {
        if (cost) cost.probeParseAttempts++;
        const parsed = JSON.parse(line) as { sequence?: unknown };
        if (typeof parsed.sequence === "number" && Number.isSafeInteger(parsed.sequence)) return parsed.sequence;
      } catch { /* skip malformed sequence line */ }
    }
    return undefined;
  }

  #readSequence(): number { return this.#readSequenceState().value; }

  #writeSequence(sequence: number): void {
    atomicWrite(this.#counterPath, sequence);
    this.#reservationHighWater = Math.max(this.#reservationHighWater, sequence);
  }

  /** The counter, and whether that is what the file says: a missing, unreadable or malformed counter reads
   * as zero, as it always has (the live log then sets the next sequence), but it is not known. */
  #readSequenceState(): { value: number; known: boolean } {
    try {
      const parsed: unknown = JSON.parse(fs.readFileSync(this.#counterPath, "utf8"));
      if (typeof parsed === "number" && Number.isSafeInteger(parsed) && parsed >= 0) {
        this.#reservationHighWater = Math.max(this.#reservationHighWater, parsed);
        return { value: parsed, known: true };
      }
    } catch { /* Fall back to the live log. */ }
    return { value: 0, known: false };
  }

  #validateTopic(topic: string): void {
    if (!TOPIC_PATTERN.test(topic)) throw new Error(`Invalid Fabric mesh topic: ${topic}`);
  }
}
