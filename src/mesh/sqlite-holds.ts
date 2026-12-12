import fs from "node:fs";
import path from "node:path";
import type { SqliteConnection, SqliteStatement, SqliteValue } from "./state-sqlite.js";

export const DEFAULT_SQLITE_HOLD_MS = 2_000;
export const SQLITE_HOLDS_MAX_BYTES = 1024 * 1024;
const MAX_PHASES = 128;
const MAX_LINE_BYTES = 32 * 1024;

/** Fixed caller classes only: never identities, paths, SQL text or bound values. */
export type SqliteBatchHoldTag = "outbox:fence" | "outbox:recover" | "outbox:retire" | "shadow:mirror";

export const BRIDGE_NOTIFICATION_FENCE_OPERATION = "bridge-notification-fence";
const KEYED_GROUP_COMMIT_OPERATION = "keyed-group-commit";
const FENCE_PHASES = ["owner-proof", "append-admit", "event-prepare", "receipt-capacity", "resident-wake",
  "sequence-reserve", "absent-index", "receipt-intent", "outbox-intent", "archive-prepare",
  "archive-segment-sync", "archive-index", "archive-new-segment-dirs", "live-append", "archive-cutback",
  "outbox-schedule", "archive-finalize", "archive-calendar", "archive-seal",
  "group-admit", "group-anchor-dir-sync", "group-live-offset", "group-intent-dir-sync", "group-live-sync",
  "group-receipt", "group-receipt-dir-sync", "group-intent-unlink", "group-unlink-dir-sync", "group-compact"] as const;
type FencePhase = typeof FENCE_PHASES[number];
// Separate, fixed slots so neither dynamic SQL signatures nor application phases can evict each other.
const TOTAL_PHASES = MAX_PHASES + FENCE_PHASES.length;
/** End the previous application phase and start this one. Fixed labels, never payload fields. */
export type MarkFencePhase = (phase: FencePhase) => void;
export type StateFenceCallback<T> = (mark?: MarkFencePhase) => T;
export interface SqliteHoldPhase { tag: string; count: number; totalMs: number; changes: number; errors: number }
export interface SqliteHoldLine {
  v: 1;
  at: string;
  tag: string;
  pid: number;
  release: string;
  bridge: boolean;
  waitMs: number;
  holdMs: number;
  commitMs: number;
  rollbackMs: number;
  outcome: "commit" | "rollback" | "close";
  phases: SqliteHoldPhase[];
}

export const sqliteHoldsPath = (root: string): string => path.join(root, "metrics", "sqlite-holds.jsonl");

/** As with lock events: one bounded current file and one previous generation, best effort only.
 * Serialize append AND rotation with a non-waiting metrics-only lock; a contending sampler drops
 * its line rather than growing an already full file. Reclaim a crashed sampler's unchanged lock.
 * No database or mesh locks are acquired here. The recorder schedules this only after its SQLite
 * transaction ends and all in-process migration/create fence scopes finish releasing their locks.
 */
export function appendSqliteHold(root: string, line: SqliteHoldLine): void {
  let lockFd: number | undefined;
  let own: fs.BigIntStats | undefined;
  const file = sqliteHoldsPath(root);
  const lock = file + ".lock";
  // Metrics may already be group-writable (other appenders use the bridge's umask).
  // Remove only the lock inode we held or judged stale, not a successor at the same name.
  // BigInt preserves the full file id on Windows as well as Unix.
  const removeLock = (seen: fs.BigIntStats): boolean => {
    const current = fs.lstatSync(lock, { bigint: true, throwIfNoEntry: false });
    if (!current || current.dev !== seen.dev || current.ino !== seen.ino
      || current.ctimeNs !== seen.ctimeNs || current.mtimeNs !== seen.mtimeNs || current.size !== seen.size) return false;
    fs.unlinkSync(lock);
    return true;
  };
  try {
    const data = Buffer.from(JSON.stringify(line) + "\n");
    if (data.length > MAX_LINE_BYTES) return;
    // Do not resurrect a removed mesh root.
    try { fs.mkdirSync(path.dirname(file), { mode: 0o700 }); }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") return; }
    const directory = fs.lstatSync(path.dirname(file));
    if (!directory.isDirectory() || directory.isSymbolicLink()) return;
    for (let attempt = 0; attempt < 2; attempt++) {
      try { lockFd = fs.openSync(lock, "wx", 0o600); break; }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "EEXIST" || attempt !== 0) return;
        const seen = fs.lstatSync(lock, { bigint: true });
        if (!seen.isFile() || seen.isSymbolicLink() || Date.now() - Number(seen.mtimeMs) <= 60_000) return;
        if (!removeLock(seen)) return;
      }
    }
    if (lockFd === undefined) return;
    own = fs.fstatSync(lockFd, { bigint: true });
    const seen = fs.lstatSync(file, { throwIfNoEntry: false });
    if (seen && (!seen.isFile() || seen.isSymbolicLink())) return;
    if (seen && seen.size + data.length > SQLITE_HOLDS_MAX_BYTES) {
      // Rotation, not deletion: replace exactly one previous generation under the append lock.
      fs.renameSync(file, file + ".1");
    }
    const fd = fs.openSync(file, fs.constants.O_WRONLY | fs.constants.O_APPEND | fs.constants.O_CREAT
      | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK, 0o600);
    try {
      const current = fs.fstatSync(fd);
      if (!current.isFile() || current.size + data.length > SQLITE_HOLDS_MAX_BYTES) return;
      fs.writeSync(fd, data); // One O_APPEND write per JSON line.
    } finally { fs.closeSync(fd); }
  } catch { /* Diagnostics must never affect a writer. */ }
  finally {
    if (lockFd !== undefined) {
      try { fs.closeSync(lockFd); } catch { /* best effort */ }
      try { if (own) removeLock(own); } catch { /* best effort */ }
    }
  }
}

// A COMMIT microtask can precede an awaiting fence holder's finally. Keep slow lines pending
// until the last fence scope has released BOTH locks, including scopes suspended across awaits.
// Bound memory during a long fence; metrics may drop, but never wait, poll, or prolong custody.
const MAX_PENDING_HOLDS = 128;
let fenceScopes = 0;
let flushQueued = false;
const pendingHolds: Array<() => void> = [];
const queueHoldFlush = (): void => {
  if (flushQueued || fenceScopes > 0 || pendingHolds.length === 0) return;
  flushQueued = true;
  queueMicrotask(() => {
    flushQueued = false;
    if (fenceScopes > 0) return; // A fence may have started since the flush was queued.
    const pending = pendingHolds.splice(0);
    for (const append of pending) {
      try { append(); } catch { /* diagnostics only */ }
    }
  });
};

/** Begin before fence acquisition; call the returned completion AFTER both release paths finish.
 * Process-wide rather than root-local: no diagnostic filesystem work under any such fence.
 */
export const deferSqliteHoldWrites = (): (() => void) => {
  fenceScopes++;
  let done = false;
  return () => {
    if (done) return;
    done = true;
    fenceScopes--;
    queueHoldFlush();
  };
};

const thresholdOf = (): number => {
  const raw = process.env.PI_FABRIC_SQLITE_HOLD_MS;
  if (raw === undefined || raw.trim() === "") return DEFAULT_SQLITE_HOLD_MS;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? n : DEFAULT_SQLITE_HOLD_MS;
};
let bridgeProcess = false;
/** Called by a bridge side, not inferred from arbitrary identity or command-line text. */
export const markSqliteBridgeProcess = (): void => { bridgeProcess = true; };

// Read provenance only for a slow line, never at import/connection-open or on a fast hold.
let release: string | undefined;
const ownRelease = (): string => {
  if (release !== undefined) return release;
  const sha = process.env.PI_FABRIC_RELEASE_SHA ?? process.env.PI_FABRIC_BUILD_SHA ?? process.env.GITHUB_SHA;
  if (sha && /^[a-f0-9]{7,64}$/i.test(sha)) return release = sha;
  // Source/shared chunks and standalone bundles have different depths. Never emit a path.
  for (const relative of ["../../package.json", "../package.json"]) {
    try {
      const manifest = JSON.parse(fs.readFileSync(new URL(relative, import.meta.url), "utf8")) as { name?: unknown; version?: unknown };
      if (manifest.name === "pi-fabric" && typeof manifest.version === "string" && /^[0-9][0-9a-z.+-]{0,63}$/i.test(manifest.version)) {
        return release = manifest.version;
      }
    } catch { /* unavailable */ }
  }
  return release = "unknown";
};

/** Stable short SQL fingerprint: SQL/parameters themselves never leave the process. */
const statementTag = (sql: string): string => {
  let hash = 2166136261;
  for (let i = 0; i < sql.length; i++) hash = Math.imul(hash ^ sql.charCodeAt(i), 16777619);
  const verb = /^\s*(SELECT|INSERT|UPDATE|DELETE|PRAGMA|CREATE)\b/i.exec(sql)?.[1]?.toLowerCase() ?? "sql";
  const table = /\b(?:FROM|INTO|UPDATE|TABLE(?: IF NOT EXISTS)?)\s+(meta|kv|tombstones|changes)\b/i.exec(sql)?.[1]?.toLowerCase();
  return verb + (table ? ":" + table : "") + ":" + (hash >>> 0).toString(16).padStart(8, "0");
};

interface HoldOptions {
  thresholdMs?: number;
  /** Deterministic timing/output seams; production uses monotonic performance.now and bounded JSONL. */
  now?: () => number;
  append?: (root: string, line: SqliteHoldLine) => void;
}
const recorders = new WeakMap<SqliteConnection, HoldRecorder>();

/** Set immediately before EACH BEGIN attempt. Retrying callers pass their original monotonic
 * wait start, so async busy backoff counts without sharing mutable context across awaits.
 */
export const sqliteHoldContext = (db: SqliteConnection, tag: string, waitStarted: number): void => {
  const recorder = recorders.get(db);
  if (recorder) { recorder.tag = tag; recorder.waitStarted = waitStarted; }
};

/** Only called by a notification fence after BEGIN. Reuse the recorder's threshold, size/rotation
 * cap and deferred writer. app:* wall-time phases partition the callback and may contain SQL
 * already measured in statement phases; they are not additive with those statement timings.
 */
export function withSqliteFencePhases<T>(db: SqliteConnection, operation: StateFenceCallback<T>): T {
  const recorder = recorders.get(db);
  return recorder?.active ? withFencePhases(recorder, operation) : operation();
}

/** Same bounded phase recorder and deferred sink as the notification fence, but this custody is
 * only the mesh `.lock`. Wrap its synchronous work, never open a SQLite transaction for metrics.
 * `close` ends the sample; a group has individual publication outcomes, not a single COMMIT. */
export function createKeyedGroupHoldTiming(root: string): <T>(waitStarted: number, operation: StateFenceCallback<T>) => T {
  const threshold = thresholdOf();
  if (threshold === 0) return (_waitStarted, operation) => operation();
  const now = () => performance.now();
  const recorder = new HoldRecorder(root, KEYED_GROUP_COMMIT_OPERATION, threshold, now, appendSqliteHold);
  return (waitStarted, operation) => {
    recorder.begin(now(), waitStarted);
    try { return withFencePhases(recorder, operation); }
    finally {
      try { recorder.end("close", now()); } catch { /* diagnostics only */ }
    }
  };
}

function withFencePhases<T>(recorder: HoldRecorder, operation: StateFenceCallback<T>): T {
  let previous: FencePhase | undefined;
  let started = 0;
  const mark = (next?: FencePhase): void => {
    try {
      if (!recorder.active) return;
      const now = recorder.now();
      if (previous !== undefined) recorder.noteApp(previous, now - started);
      previous = next;
      started = now;
    } catch { /* Diagnostics must not change admission or publication. */ }
  };
  try { return operation(mark); }
  finally { mark(); }
}

class HoldRecorder {
  active = false;
  tag: string;
  waitStarted = Number.NaN;
  acquired = 0;
  waitMs = 0;
  commitMs = 0;
  rollbackMs = 0;
  private epoch = 0;
  private appEpoch = 0;
  private readonly seen = new Float64Array(TOTAL_PHASES);
  private readonly counts = new Float64Array(TOTAL_PHASES);
  private readonly totals = new Float64Array(TOTAL_PHASES);
  private readonly changes = new Float64Array(MAX_PHASES);
  private readonly errors = new Float64Array(MAX_PHASES);
  private readonly tags = ["other"];
  private readonly ids = new Map<string, number>();
  private readonly execIds = new Map<string, number>();
  constructor(readonly root: string, readonly defaultTag: string, readonly threshold: number,
    readonly now: () => number, readonly append: (root: string, line: SqliteHoldLine) => void) { this.tag = defaultTag; }

  phase(tag: string): number {
    let id = this.ids.get(tag);
    if (id !== undefined) return id;
    if (this.tags.length >= MAX_PHASES) return 0;
    id = this.tags.length;
    this.tags.push(tag);
    this.ids.set(tag, id);
    return id;
  }
  execPhase(sql: string): number {
    const cached = this.execIds.get(sql);
    if (cached !== undefined) return cached;
    const id = this.phase(statementTag(sql) + ":exec");
    if (this.execIds.size < MAX_PHASES) this.execIds.set(sql, id);
    return id;
  }
  begin(at: number, started: number): void {
    this.epoch++;
    this.acquired = at;
    this.waitMs = Math.max(0, at - started);
    this.commitMs = this.rollbackMs = 0;
    this.active = true;
  }
  note(id: number, elapsed: number, changes = 0, error = false): void {
    if (this.seen[id] !== this.epoch) {
      this.seen[id] = this.epoch;
      this.counts[id] = 1;
      this.totals[id] = elapsed;
      this.changes[id] = changes;
      this.errors[id] = error ? 1 : 0;
      return;
    }
    this.counts[id]!++;
    this.totals[id]! += elapsed;
    this.changes[id]! += changes;
    if (error) this.errors[id]!++;
  }
  noteApp(phase: FencePhase, elapsed: number): void {
    const index = FENCE_PHASES.indexOf(phase);
    if (index < 0) return;
    const id = MAX_PHASES + index;
    this.appEpoch = this.epoch;
    if (this.seen[id] === this.epoch) {
      this.counts[id]!++;
      this.totals[id]! += elapsed;
    } else {
      this.seen[id] = this.epoch;
      this.counts[id] = 1;
      this.totals[id] = elapsed;
    }
  }
  end(outcome: SqliteHoldLine["outcome"], at: number): void {
    const holdMs = at - this.acquired;
    this.active = false;
    const tag = this.tag;
    this.tag = this.defaultTag;
    this.waitStarted = Number.NaN;
    const threshold = tag === BRIDGE_NOTIFICATION_FENCE_OPERATION || tag === KEYED_GROUP_COMMIT_OPERATION
      ? Math.max(DEFAULT_SQLITE_HOLD_MS, this.threshold) : this.threshold;
    if (holdMs <= threshold) return;
    // Per-hold output construction and I/O stay below this threshold guard.
    try {
      const phases: SqliteHoldPhase[] = [];
      for (let id = 0; id < this.tags.length; id++) {
        if (this.seen[id] === this.epoch) phases.push({ tag: this.tags[id]!, count: this.counts[id]!,
          totalMs: this.totals[id]!, changes: this.changes[id]!, errors: this.errors[id]! });
      }
      if (this.appEpoch === this.epoch) {
        for (let i = 0; i < FENCE_PHASES.length; i++) {
          const id = MAX_PHASES + i;
          if (this.seen[id] === this.epoch) phases.push({ tag: "app:" + FENCE_PHASES[i]!, count: this.counts[id]!,
            totalMs: this.totals[id]!, changes: 0, errors: 0 });
        }
      }
      const line: SqliteHoldLine = { v: 1, at: new Date().toISOString(), tag, pid: process.pid,
        release: "unknown", bridge: bridgeProcess, waitMs: this.waitMs, holdMs,
        commitMs: this.commitMs, rollbackMs: this.rollbackMs, outcome, phases };
      // The microtask follows synchronous cleanup; an enclosing async migration/create fence
      // defers the flush until its release path completes. No timers or polling, even across awaits.
      if (pendingHolds.length < MAX_PENDING_HOLDS) {
        pendingHolds.push(() => { line.release = ownRelease(); this.append(this.root, line); });
        queueHoldFlush();
      }
    } catch { /* No metric failure can replace a transaction's result/error. */ }
  }
}

/** Decorate an admitted connection once, BEFORE preparing statements or acquiring custody.
 * No Proxy, per-transaction maps/arrays, extra SQL, timers, retries, or changes to driver receivers.
 * When disabled return the exact original connection. Prepared wrappers and numeric counters are
 * connection-scoped; get/all/run record both successful and throwing calls in finally/catch.
 */
export function recordSqliteHolds(db: SqliteConnection, root: string, defaultTag: string, options: HoldOptions = {}): SqliteConnection {
  const threshold = options.thresholdMs ?? thresholdOf();
  if (threshold === 0 || recorders.has(db)) return db;
  const r = new HoldRecorder(root, defaultTag, threshold, options.now ?? (() => performance.now()), options.append ?? appendSqliteHold);
  const endedOnError = () => {
    // SQLite can automatically roll back on an I/O or FULL error. Do not wait for a ROLLBACK
    // the caller deliberately skips when isTransaction is false, or emit twice for that error.
    try { if (r.active && !db.isTransaction) r.end("rollback", r.now()); } catch { /* diagnostics only */ }
  };
  const wrapped: SqliteConnection = {
    ...(db.attestDatabaseFile ? { attestDatabaseFile: () => db.attestDatabaseFile!() } : {}),
    get isTransaction() { return db.isTransaction; },
    close() {
      db.close();
      if (r.active) r.end("close", r.now());
    },
    exec(sql) {
      if (sql === "BEGIN IMMEDIATE") {
        const started = Number.isNaN(r.waitStarted) ? r.now() : r.waitStarted;
        db.exec(sql); // A busy BEGIN never constitutes custody and never emits a hold.
        r.begin(r.now(), started);
        return;
      }
      if (!r.active) { db.exec(sql); return; }
      const commit = sql === "COMMIT";
      const rollback = sql === "ROLLBACK";
      const id = commit || rollback ? 0 : r.execPhase(sql);
      const started = r.now();
      let failed = true;
      try { db.exec(sql); failed = false; }
      finally {
        try {
          const at = r.now();
          if (commit) r.commitMs += at - started;
          else if (rollback) r.rollbackMs += at - started;
          else r.note(id, at - started, 0, failed);
          if (!failed && (commit || rollback)) r.end(commit ? "commit" : "rollback", at);
        } catch { /* diagnostics only */ }
        if (failed) endedOnError();
      }
    },
    prepare(sql) {
      const tag = statementTag(sql);
      const prepareId = r.phase(tag + ":prepare");
      const started = r.active ? r.now() : 0;
      let statement: SqliteStatement;
      try { statement = db.prepare(sql); }
      catch (error) {
        if (r.active) {
          try { r.note(prepareId, r.now() - started, 0, true); } catch { /* diagnostics only */ }
          endedOnError();
        }
        throw error;
      }
      if (r.active) {
        try { r.note(prepareId, r.now() - started); } catch { /* diagnostics only */ }
      }
      const runId = r.phase(tag + ":run"), getId = r.phase(tag + ":get"), allId = r.phase(tag + ":all");
      return {
        run(...params: SqliteValue[]) {
          if (!r.active) return statement.run(...params);
          const started = r.now();
          let result: ReturnType<SqliteStatement["run"]>;
          try { result = statement.run(...params); }
          catch (error) {
            try { r.note(runId, r.now() - started, 0, true); } catch { /* diagnostics only */ }
            endedOnError();
            throw error;
          }
          // Bookkeeping cannot classify a successful driver call as a statement error or replace its result.
          try { r.note(runId, r.now() - started, Number(result.changes)); } catch { /* diagnostics only */ }
          return result;
        },
        get(...params: SqliteValue[]) {
          if (!r.active) return statement.get(...params);
          const started = r.now();
          let result: ReturnType<SqliteStatement["get"]>;
          try { result = statement.get(...params); }
          catch (error) {
            try { r.note(getId, r.now() - started, 0, true); } catch { /* diagnostics only */ }
            endedOnError();
            throw error;
          }
          // Bookkeeping cannot classify a successful driver call as a statement error or replace its result.
          try { r.note(getId, r.now() - started, 0); } catch { /* diagnostics only */ }
          return result;
        },
        all(...params: SqliteValue[]) {
          if (!r.active) return statement.all(...params);
          const started = r.now();
          let result: ReturnType<SqliteStatement["all"]>;
          try { result = statement.all(...params); }
          catch (error) {
            try { r.note(allId, r.now() - started, 0, true); } catch { /* diagnostics only */ }
            endedOnError();
            throw error;
          }
          // Bookkeeping cannot classify a successful driver call as a statement error or replace its result.
          try { r.note(allId, r.now() - started, 0); } catch { /* diagnostics only */ }
          return result;
        },
      };
    },
  };
  recorders.set(wrapped, r);
  return wrapped;
}
