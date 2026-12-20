// src/topology/participant-view.ts (A2 owns; A1 imports only this)
export interface ParticipantRoute { machine: string; ownerHostId: string; ownerIdentityId: string; ownerIncarnation: string;
  capabilities: readonly string[]; live: boolean }
export interface ParticipantView {
  /** Throws DirectoryNotReadyError before the presence watch is ready. undefined = known absent. */
  resolve(participantId: string): ParticipantRoute | undefined;
  /** Waits (bounded by signal) for ready, or for a put/gone on that id. */
  whenChanged(participantId: string, signal: AbortSignal): Promise<void>;
  /** The host lease is live by the local monotonic window (§4.2). */
  leaseLive(): boolean;
  /** False admission during a recoverable local expiry; terminal loss aborts the lease signal. */
  leaseRecovering?(): boolean;
}

import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";
import { emitMeshJournalAlarm, MESH_OUTAGE_ALARM_AFTER_MS } from "../core/atomic-write.js";
import { diagnostics } from "../core/diagnostics.js";
import { retryDelayMs } from "../core/retry-backoff.js";
import {
  DirectoryNotReadyError,
  TransportInvalidError,
  TransportUnavailableError,
  type FabricTransport,
  type TransportBucket,
  type TransportKv,
  type TransportKvEntry,
} from "../transport/types.js";
import type { FabricKvHostLease, FabricParticipantInfo, FabricParticipantListOptions, FabricParticipantRecord } from "./types.js";
import { isPlacementRunId } from "./placement-run-id.js";

/** The lease task owns acquisition, monotonic expiry, successor evidence and release. */
export interface ParticipantLeaseGate {
  live(): boolean;
  /** True only after a local TTL lapse that may be recovered by a fenced KV CAS. */
  recovering?(): boolean;
  readonly signal: AbortSignal;
}

export interface KvParticipantDirectoryOptions {
  transport: FabricTransport;
  lease: ParticipantLeaseGate;
  identityId: string;
  ownerIncarnation: string;
  rootId: string;
  /** Bounds each KV operation and each initial/reset snapshot, including best-effort cleanup. */
  operationTimeoutMs?: number;
  /** Independent refresh, watch-retry and cleanup-retry jitter samples; defaults to Math.random. */
  random?: () => number;
  onError?: (error: unknown) => void;
}

/**
 * A new session-root presence registration was refused because another authenticated machine
 * holds the same root id: a live record, or a live lease for its host (smarty-dev#15310 D3).
 * Nothing was written. Two machines presenting one id would leave it ambiguous and unroutable;
 * the old owner must stop (or its lease must lapse) before the session can register here.
 */
export class PresenceOwnedElsewhereError extends Error {
  readonly code = "FABRIC_PRESENCE_OWNED_ELSEWHERE";
  readonly persisted = false;
  readonly owners: readonly PresenceHolder[];
  constructor(readonly participantId: string, owners: readonly PresenceHolder[]) {
    super(`Participant ${participantId} is held on machine ${owners.map(owner => owner.machine).join(", ")}; refusing a second registration`);
    this.owners = owners.map(owner => ({ ...owner }));
  }
}

/** Another machine's hold on a root: `routable` when its presence record is live, else its lease alone. */
export interface PresenceHolder {
  readonly machine: string;
  readonly ownerHostId: string;
  readonly ownerIdentityId: string;
  readonly ownerIncarnation: string;
  readonly routable: boolean;
}

/** One authenticated machine's current record for an id, for read-only ownership receipts. */
export interface ParticipantOwnerRecord extends ParticipantRoute {
  readonly kind: FabricParticipantRecord["kind"];
  readonly status: string;
  readonly rootId: string;
  readonly sessionId?: string;
  readonly updatedAt: number;
  readonly presenceRevision: number;
  /** The machine's lease row for ownerHostId, when one is present and valid. */
  readonly lease?: { readonly revision: number; readonly incarnation: string; readonly updatedAt: number; readonly expiresAt: number };
}

/** Only this exact admission revision may be rolled back; a later change is never deleted. */
export interface KvPresencePublication {
  readonly key: string;
  readonly revision: number;
  rollback(): Promise<boolean>;
}

export const KV_PRESENCE_TTL_MS = 600_000;
export const KV_LEASE_TTL_MS = 15_000;
export const KV_PRESENCE_REFRESH_MS = 180_000;
const MACHINE_TOKEN = /^[a-z0-9][a-z0-9-]{0,31}$/;
const KEY_TOKEN = /^[a-f0-9]{32}$/;
const RUNNER_TOKEN = /^[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*$/;
const KV_CAPABILITIES = new Set(["steer", "followUp", "stop", "ask", "actor-bindings", "attach", "fabric"]);
const KV_TRANSPORTS = new Set(["host", "hosted", "auto", "process", "sandbox", "tmux", "screen", "localterm", "herdr"]);
const KV_TERMINAL = new Set(["completed", "failed", "cancelled", "stopped", "timed_out", "done", "aborted"]);
const tokenFor = (id: string): string => createHash("sha256").update(id).digest("hex").slice(0, 32);
const objectValue = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
const textValue = (value: unknown): value is string => typeof value === "string" && value.length > 0;
const finiteValue = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);
const errorCode = (error: unknown): unknown => objectValue(error) ? error.code : undefined;
const uncertain = (error: unknown): boolean => errorCode(error) === "FABRIC_TRANSPORT_UNCERTAIN";
const cloneJson = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;
const freezeJson = <T>(value: T): T => {
  if (typeof value === "object" && value !== null) {
    Object.freeze(value);
    for (const child of Object.values(value)) freezeJson(child);
  }
  return value;
};
const canonicalJson = (value: unknown): string => JSON.stringify(value, (_key, child: unknown) => {
  if (!objectValue(child)) return child;
  return Object.fromEntries(Object.keys(child).sort().map(key => [key, child[key]]));
}) ?? "";

/** Key tokens, not entry.machine or JSON fields, establish the authenticated machine. */
function machineFromKey(key: string, kind: "p" | "h"): string | undefined {
  const parts = key.split(".");
  return parts.length === 3 && MACHINE_TOKEN.test(parts[0]!) && parts[1] === kind && KEY_TOKEN.test(parts[2]!)
    ? parts[0] : undefined;
}

export function presenceValue(entry: TransportKvEntry<unknown>): FabricParticipantRecord | undefined {
  const value = entry.value;
  if (!machineFromKey(entry.key, "p") || !Number.isSafeInteger(entry.revision) || entry.revision <= 0 ||
    !objectValue(value) || value.format !== 1 || !textValue(value.id) ||
    entry.key.split(".")[2] !== tokenFor(value.id) ||
    typeof value.kind !== "string" || !["root", "agent", "actor", "provider"].includes(value.kind) ||
    !textValue(value.rootId) || !textValue(value.ownerHostId) || !textValue(value.ownerIdentityId) ||
    !textValue(value.ownerIncarnation) || value.ownerIncarnation.length > 128 ||
    entry.owner !== `${value.ownerHostId}#${value.ownerIncarnation}` ||
    typeof value.name !== "string" || !textValue(value.status) || value.controlProtocol !== "v1" ||
    typeof value.transport !== "string" || !KV_TRANSPORTS.has(value.transport) ||
    (value.kind === "provider" ? !textValue(value.provider) || value.runner !== undefined :
      typeof value.runner !== "string" || value.runner.length > 64 || !RUNNER_TOKEN.test(value.runner)) ||
    !Array.isArray(value.capabilities) || !value.capabilities.every(capability =>
      typeof capability === "string" && KV_CAPABILITIES.has(capability)) ||
    !finiteValue(value.startedAt) || !finiteValue(value.updatedAt) ||
    (value.interactive !== undefined && typeof value.interactive !== "boolean") ||
    !["sessionId", "cwd", "label", "role", "project", "projectRoot", "repository", "model", "thinking", "parentId", "finalAnswerReceiptId", "placementRunId"]
      .every(key => value[key] === undefined || typeof value[key] === "string") ||
    value.placementRunId !== undefined && !isPlacementRunId(value.placementRunId) ||
    value.remoteHost !== undefined || value.bridgeVia !== undefined || value.stopReason !== undefined) return undefined;
  return value as unknown as FabricParticipantRecord;
}

export function leaseValue(entry: TransportKvEntry<unknown>): FabricKvHostLease | undefined {
  const value = entry.value;
  if (!machineFromKey(entry.key, "h") || !Number.isSafeInteger(entry.revision) || entry.revision <= 0 ||
    !objectValue(value) || !textValue(value.id) || entry.key.split(".")[2] !== tokenFor(value.id) ||
    !textValue(value.rootId) || !textValue(value.identityId) || !textValue(value.incarnation) ||
    value.incarnation.length > 128 || entry.owner !== `${value.id}#${value.incarnation}` ||
    !Number.isSafeInteger(value.pid) || (value.pid as number) <= 0 ||
    !textValue(value.pidStartTime) || !textValue(value.bootId) ||
    !finiteValue(value.updatedAt) || !finiteValue(value.expiresAt) ||
    (value.rootRecheck !== undefined && value.rootRecheck !== true) ||
    value.mirror !== undefined || value.mirrorLease !== undefined) return undefined;
  return value as unknown as FabricKvHostLease;
}

type OwnedPresence = { record: FabricParticipantRecord; revision: number; writtenAt: number; refreshAt: number };
type PendingPresenceCleanup = { record: FabricParticipantRecord; mayCreate: boolean; previous?: OwnedPresence; withdrawn?: boolean };
type PresenceWaiter = { id: string; changed(): void; fail(error: unknown): void };

/**
 * Standalone NATS-only carrier. It does not read a MeshStore, import FILE participants,
 * mirror bridge records, acquire a lease, or launch a worker. Parent composition must
 * select this carrier INSTEAD OF the FILE directory's lifecycle/publication path.
 */
export class KvParticipantDirectory implements ParticipantView {
  readonly #presence: TransportKv;
  readonly #leases: TransportKv;
  readonly #abort = new AbortController();
  readonly #records = new Map<string, TransportKvEntry<FabricParticipantRecord>>();
  readonly #hosts = new Map<string, TransportKvEntry<FabricKvHostLease>>();
  readonly #presenceRevisions = new Map<string, number>();
  readonly #leaseRevisions = new Map<string, number>();
  readonly #owned = new Map<string, OwnedPresence>();
  readonly #pendingCleanup = new Map<string, PendingPresenceCleanup>();
  readonly #writes = new Map<string, Promise<unknown>>();
  readonly #waiters = new Set<PresenceWaiter>();
  readonly #timeoutMs: number;
  #presenceReady = false;
  #leasesReady = false;
  #started = false;
  #closed = false;
  #watchFailed = false;
  readonly #failedWatches = new Map<TransportBucket, string>();
  readonly #watchTasks = new Set<Promise<void>>();
  readonly #watchRetryWakes = new Map<TransportBucket, () => void>();
  #notReadySince: number | undefined;
  #readinessAlarm: ReturnType<typeof setTimeout> | undefined;
  #readinessAlarmRaised = false;
  #stopVerifiedReconnect: (() => void) | undefined;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #refreshPass: Promise<void> | undefined;
  #closing: Promise<void> | undefined;
  #flushing: Promise<void> | undefined;
  #cleanupTimer: ReturnType<typeof setTimeout> | undefined;
  #cleanupAgain = false;
  readonly #leaseLost = (): void => this.#stop(this.options.lease.signal.reason ?? new DirectoryNotReadyError());

  constructor(readonly options: KvParticipantDirectoryOptions) {
    const { transport } = options;
    if (transport.kind !== "nats" || !MACHINE_TOKEN.test(transport.self.machine) ||
      !textValue(transport.self.hostId) || !textValue(options.identityId) ||
      !textValue(options.ownerIncarnation) || options.ownerIncarnation.length > 128 || !textValue(options.rootId)) {
      throw new TransportInvalidError("Invalid KV participant carrier identity");
    }
    this.#presence = transport.kv("presence");
    this.#leases = transport.kv("leases");
    if (this.#presence.ttlMs !== KV_PRESENCE_TTL_MS || this.#leases.ttlMs !== KV_LEASE_TTL_MS) {
      throw new TransportInvalidError("KV presence requires TTL 600000; leases requires TTL 15000");
    }
    const timeout = options.operationTimeoutMs ?? 5_000;
    if (!Number.isFinite(timeout) || timeout < 1 || timeout > 30_000) throw new TransportInvalidError("Invalid KV operation timeout");
    this.#timeoutMs = timeout;
  }

  /** Starts both explicit snapshot watches. Readiness is observed through resolve/whenChanged. */
  start(): void {
    if (this.#closed) throw this.readinessError();
    if (this.#started) return;
    this.options.lease.signal.throwIfAborted();
    this.#started = true;
    this.options.lease.signal.addEventListener("abort", this.#leaseLost, { once: true });
    this.#stopVerifiedReconnect = this.options.transport.onVerifiedReconnect?.(() => {
      for (const wake of this.#watchRetryWakes.values()) wake();
    });
    this.#observeReadiness();
    this.#launchWatch("presence");
    this.#launchWatch("leases");
  }

  get ready(): boolean {
    return this.#started && !this.#closed && !this.#watchFailed && this.#presenceReady && this.#leasesReady;
  }

  leaseLive(): boolean {
    try { return !this.#closed && !this.options.lease.signal.aborted && this.options.lease.live(); }
    catch { return false; }
  }

  leaseRecovering(): boolean {
    try { return !this.#closed && !this.options.lease.signal.aborted && this.options.lease.recovering?.() === true; }
    catch { return false; }
  }

  #launchWatch(bucket: TransportBucket): void {
    const task = this.#watch(bucket).finally(() => this.#watchTasks.delete(task));
    this.#watchTasks.add(task);
  }

  /** Safe context for callers that gate access before resolve/list (no broker error text or row data). */
  readinessError(): DirectoryNotReadyError {
    const state = (bucket: TransportBucket, ready: boolean): string => ready ? "ready" :
      this.#failedWatches.has(bucket) ? `watch-failed:${this.#failedWatches.get(bucket)}; retrying` : "snapshot-pending";
    return new DirectoryNotReadyError(`NATS participant directory not ready: ` +
      `presence=${state("presence", this.#presenceReady)}, leases=${state("leases", this.#leasesReady)}; ` +
      `sinceMs=${this.#notReadySince ?? "not-started"}; started=${this.#started}; closed=${this.#closed}`);
  }

  #observeReadiness(): void {
    if (this.ready) {
      if (this.#readinessAlarm) clearTimeout(this.#readinessAlarm);
      this.#readinessAlarm = undefined;
      if (this.#readinessAlarmRaised && this.#notReadySince !== undefined) {
        emitMeshJournalAlarm({ label: "NATS participant directory snapshots", state: "recovered",
          sinceMs: this.#notReadySince, durationMs: Date.now() - this.#notReadySince });
      }
      this.#notReadySince = undefined;
      this.#readinessAlarmRaised = false;
      return;
    }
    if (this.#closed || this.#notReadySince !== undefined) return;
    this.#notReadySince = Date.now();
    this.#readinessAlarm = setTimeout(() => {
      this.#readinessAlarm = undefined;
      if (this.#closed || this.ready || this.#notReadySince === undefined) return;
      this.#readinessAlarmRaised = true;
      emitMeshJournalAlarm({ label: "NATS participant directory snapshots", state: "outage",
        sinceMs: this.#notReadySince, durationMs: Date.now() - this.#notReadySince, reason: this.readinessError().message });
    }, MESH_OUTAGE_ALARM_AFTER_MS);
    this.#readinessAlarm.unref?.();
  }

  #waitWatchRetry(bucket: TransportBucket, delayMs: number): Promise<void> {
    return new Promise(resolve => {
      const signal = this.#abort.signal;
      const finish = (): void => {
        clearTimeout(timer);
        signal.removeEventListener("abort", finish);
        this.#watchRetryWakes.delete(bucket);
        resolve();
      };
      const timer = setTimeout(finish, delayMs);
      timer.unref?.();
      this.#watchRetryWakes.set(bucket, finish);
      signal.addEventListener("abort", finish, { once: true });
      if (signal.aborted) finish();
    });
  }

  #assertReady(): void { if (!this.ready) throw this.readinessError(); }
  #assertWritable(): void {
    if (!this.#started || !this.leaseLive()) throw new TransportUnavailableError("Participant owner lease is not live");
  }
  #signal(cleanup = false): AbortSignal {
    return cleanup ? AbortSignal.timeout(this.#timeoutMs) :
      AbortSignal.any([this.#abort.signal, this.options.lease.signal, AbortSignal.timeout(this.#timeoutMs)]);
  }
  #report(error: unknown): void { try { this.options.onError?.(error); } catch { /* diagnostic only */ } }

  #stop(reason: unknown): void {
    this.#closed = true;
    this.#presenceReady = this.#leasesReady = false;
    this.#records.clear();
    this.#hosts.clear();
    if (this.#timer) clearTimeout(this.#timer);
    this.#timer = undefined;
    if (this.#readinessAlarm) clearTimeout(this.#readinessAlarm);
    this.#readinessAlarm = undefined;
    this.#clearCleanupRetry();
    this.options.lease.signal.removeEventListener("abort", this.#leaseLost);
    this.#stopVerifiedReconnect?.();
    this.#stopVerifiedReconnect = undefined;
    this.#abort.abort(reason);
    for (const waiter of [...this.#waiters]) waiter.fail(reason);
  }

  async #watch(bucket: TransportBucket): Promise<void> {
    const presence = bucket === "presence";
    const kv = presence ? this.#presence : this.#leases;
    let attempt = 0, failures = 0;
    while (!this.#closed && !this.#abort.signal.aborted) {
      attempt++;
      let failureCode = "WATCH_ENDED";
      const controller = new AbortController();
      const signal = AbortSignal.any([this.#abort.signal, controller.signal]);
      let snapshotTimer: ReturnType<typeof setTimeout> | undefined;
      let timedOut = false;
      // READY/reset are the normal event source. This deadline is only a safety net
      // for a watch that stays open without completing its initial/replacement snapshot.
      const armSnapshotDeadline = (): void => {
        if (snapshotTimer !== undefined) return;
        snapshotTimer = setTimeout(() => {
          timedOut = true;
          controller.abort(new DirectoryNotReadyError(`NATS ${bucket} snapshot did not become ready within ${this.#timeoutMs}ms`));
        }, this.#timeoutMs);
        snapshotTimer.unref?.();
      };
      armSnapshotDeadline();
      try {
        for await (const event of kv.watch<unknown>(">", signal)) {
          if (this.#closed || signal.aborted) break;
          if (event.type === "reset") {
            if (presence) { this.#presenceReady = false; this.#records.clear(); this.#presenceRevisions.clear(); }
            else { this.#leasesReady = false; this.#hosts.clear(); this.#leaseRevisions.clear(); }
            this.#observeReadiness();
            armSnapshotDeadline();
            continue;
          }
          if (event.type === "ready") {
            clearTimeout(snapshotTimer);
            snapshotTimer = undefined;
            failures = 0;
            const wasReady = this.ready;
            if (presence) this.#presenceReady = true; else this.#leasesReady = true;
            this.#failedWatches.delete(bucket);
            if (this.#presenceReady && this.#leasesReady) this.#watchFailed = false;
            this.#observeReadiness();
            if (!wasReady && this.ready) for (const waiter of [...this.#waiters]) waiter.changed();
            if (presence) this.#requestCleanup();
            continue;
          }
          const key = event.type === "put" ? event.entry.key : event.key;
          const revision = event.type === "put" ? event.entry.revision : event.revision;
          if (!machineFromKey(key, presence ? "p" : "h") || !Number.isSafeInteger(revision) || revision <= 0) continue;
          const revisions = presence ? this.#presenceRevisions : this.#leaseRevisions;
          if (revision <= (revisions.get(key) ?? 0)) continue;
          revisions.set(key, revision);
          if (presence) {
            this.#records.delete(key);
            if (event.type === "put") {
              const record = presenceValue(event.entry);
              if (record) this.#records.set(key, { ...event.entry, value: freezeJson(cloneJson(record)) });
            }
          } else {
            this.#hosts.delete(key);
            if (event.type === "put") {
              const lease = leaseValue(event.entry);
              if (lease) this.#hosts.set(key, { ...event.entry, value: freezeJson(cloneJson(lease)) });
            }
          }
          for (const waiter of [...this.#waiters]) {
            if (presence ? key.endsWith(`.p.${tokenFor(waiter.id)}`) :
              [...this.#records.values()].some(entry => entry.value.id === waiter.id &&
                this.#hostKey(entry) === key)) waiter.changed();
          }
          if (presence && this.#pendingCleanup.has(key)) this.#requestCleanup();
        }
      } catch (error) {
        if (!this.#closed && !signal.aborted) {
          const code = errorCode(error);
          failureCode = typeof code === "string" && [
            "FABRIC_TRANSPORT_INVALID", "FABRIC_TRANSPORT_DENIED", "FABRIC_TRANSPORT_CAPACITY",
            "FABRIC_TRANSPORT_UNCERTAIN", "FABRIC_TRANSPORT_UNSUPPORTED", "FABRIC_KV_CONFLICT",
            "FABRIC_DIRECTORY_NOT_READY", "FABRIC_TRANSPORT_UNAVAILABLE",
          ].includes(code) ? code : "UNKNOWN";
          this.#report(error);
        }
      } finally { clearTimeout(snapshotTimer); }
      if (presence) { this.#presenceReady = false; this.#records.clear(); this.#presenceRevisions.clear(); }
      else { this.#leasesReady = false; this.#hosts.clear(); this.#leaseRevisions.clear(); }
      if (this.#closed || this.#abort.signal.aborted) return;
      if (timedOut) { failureCode = "SNAPSHOT_TIMEOUT"; this.#report(controller.signal.reason); }
      this.#watchFailed = true;
      this.#observeReadiness();
      const alreadyReported = this.#failedWatches.has(bucket);
      this.#failedWatches.set(bucket, failureCode);
      if (!alreadyReported && failureCode !== "FABRIC_TRANSPORT_UNAVAILABLE") {
        try {
          diagnostics.consoleWarn("src/topology/participant-view.ts", `[fabric:participants:kv-watch] ${JSON.stringify({ outcome: "failed", code: failureCode, bucket, attempt })}`);
        } catch { /* diagnostic only */ }
      }
      // A connected broker need never reconnect. Retry even a failed/ended watch,
      // retaining fail-closed admission until BOTH fresh snapshots have said READY.
      // Waiters stay pending (bounded by their own signals), so startup can recover too.
      await this.#waitWatchRetry(bucket, Math.max(250,
        retryDelayMs(failures++, 250, 5_000, Infinity, this.options.random ?? Math.random)));
    }
  }

  #hostKey(entry: TransportKvEntry<FabricParticipantRecord>): string {
    return `${machineFromKey(entry.key, "p")!}.h.${tokenFor(entry.value.ownerHostId)}`;
  }

  /** Every authenticated machine's current record for `id`, sorted by machine. Read-only. */
  owners(participantId: string): ParticipantOwnerRecord[] {
    this.#assertReady();
    return [...this.#records.values()].filter(entry => entry.value.id === participantId).map(entry => {
      const record = entry.value, route = this.#route(entry);
      const host = this.#hosts.get(this.#hostKey(entry));
      return {
        ...route, kind: record.kind, status: record.status, rootId: record.rootId,
        ...(record.sessionId === undefined ? {} : { sessionId: record.sessionId }),
        updatedAt: record.updatedAt, presenceRevision: entry.revision,
        ...(host && host.value.id === record.ownerHostId ? { lease: { revision: host.revision, incarnation: host.value.incarnation,
          updatedAt: host.value.updatedAt, expiresAt: host.value.expiresAt } } : {}),
      };
    }).sort((a, b) => a.machine.localeCompare(b.machine));
  }

  /**
   * OTHER machines holding this root, from the ready snapshot: a routable presence record, or
   * any valid lease row for the root's host id (a runtime that is alive there, even before it
   * publishes presence).
   */
  #heldElsewhere(record: FabricParticipantRecord): PresenceHolder[] {
    const self = this.options.transport.self.machine;
    const holders = new Map<string, PresenceHolder>();
    for (const entry of this.#records.values()) {
      const machine = machineFromKey(entry.key, "p")!;
      if (entry.value.id !== record.id || machine === self) continue;
      const route = this.#route(entry);
      if (route.live) holders.set(machine, { machine, ownerHostId: route.ownerHostId, ownerIdentityId: route.ownerIdentityId,
        ownerIncarnation: route.ownerIncarnation, routable: true });
    }
    const token = tokenFor(record.ownerHostId);
    for (const host of this.#hosts.values()) {
      const machine = machineFromKey(host.key, "h")!;
      if (machine === self || host.key.split(".")[2] !== token || holders.has(machine)) continue;
      holders.set(machine, { machine, ownerHostId: host.value.id, ownerIdentityId: host.value.identityId,
        ownerIncarnation: host.value.incarnation, routable: false });
    }
    return [...holders.values()].sort((a, b) => a.machine.localeCompare(b.machine));
  }

  /**
   * A NEW registration of a session root (create or same-machine succession) first waits for
   * both ready watches, then refuses while another machine holds that root (#heldElsewhere). A
   * view that cannot become ready refuses too: never register a root blind.
   *
   * Racing first registrations: each runtime writes its own host lease, then registers only
   * after its lease watch has observed that write (checked below). The leases bucket is one
   * totally ordered stream, so of two machines racing for one root, at least one has already
   * seen the other's lease and refuses; both may refuse, never both register.
   *
   * Only roots are fenced: a root refusal fails that runtime's activation, while a refused child
   * or actor row would stall the whole refresh pass for every other row. Refreshes of a row this
   * view already owns are not registrations. Routing still treats any id present on two
   * machines as ambiguous (#entry) and resolves neither.
   */
  async #assertSoleRegistration(record: FabricParticipantRecord): Promise<void> {
    if (record.kind !== "root") return;
    const id = record.id;
    if (!this.ready) {
      const signal = this.#signal();
      try { while (!this.ready) await this.whenChanged(id, signal); }
      catch (error) {
        if (errorCode(error) === "FABRIC_DIRECTORY_NOT_READY") throw error;
        throw new DirectoryNotReadyError("Presence view is not ready; refusing an unchecked registration", { cause: error });
      }
    }
    const self = this.options.transport.self;
    const own = this.#hosts.get(`${self.machine}.h.${tokenFor(self.hostId)}`);
    if (!own || own.owner !== this.#owner() || own.value.id !== self.hostId ||
      own.value.incarnation !== this.options.ownerIncarnation) {
      throw new TransportUnavailableError("This view has not observed its own owner lease; refusing an unordered root registration");
    }
    this.#refuseHeldElsewhere(record);
  }

  /**
   * After the owner lease expired in KV and was created again, this view's root is checked like a
   * first registration: another machine may have registered it during the gap (its own fresh
   * check saw no lease here). Waits until this view has observed the re-created lease revision,
   * so every lease written before it is in the snapshot, then refuses if another machine holds
   * the root. The caller must stop using this view's presence on refusal.
   */
  async confirmSoleRoot(record: FabricParticipantRecord, leaseRevision: number, signal?: AbortSignal): Promise<void> {
    if (record.kind !== "root") return;
    const self = this.options.transport.self;
    const key = `${self.machine}.h.${tokenFor(self.hostId)}`;
    const bounded = signal ? AbortSignal.any([signal, this.#signal()]) : this.#signal();
    try {
      bounded.throwIfAborted();
      while (!this.ready || (this.#hosts.get(key)?.revision ?? 0) < leaseRevision) await this.whenChanged(record.id, bounded);
    } catch (error) {
      if (errorCode(error) === "FABRIC_DIRECTORY_NOT_READY") throw error;
      throw new DirectoryNotReadyError("Presence view has not observed the recovered owner lease", { cause: error });
    }
    const own = this.#hosts.get(key)!;
    if (own.owner !== this.#owner() || own.value.id !== self.hostId || own.value.incarnation !== this.options.ownerIncarnation) {
      throw new TransportUnavailableError("The recovered owner lease is not this view's");
    }
    this.#refuseHeldElsewhere(record);
  }

  #refuseHeldElsewhere(record: FabricParticipantRecord): void {
    if (record.kind !== "root") return;
    const holders = this.#heldElsewhere(record);
    if (holders.length) throw new PresenceOwnedElsewhereError(record.id, holders);
  }

  #entry(id: string): TransportKvEntry<FabricParticipantRecord> | undefined {
    // The same id on multiple authenticated machines is ambiguous, never source authority.
    const matches = [...this.#records.values()].filter(entry => entry.value.id === id);
    return matches.length === 1 ? matches[0] : undefined;
  }

  #route(entry: TransportKvEntry<FabricParticipantRecord>): ParticipantRoute {
    const record = entry.value;
    const host = this.#hosts.get(this.#hostKey(entry));
    const lease = host?.value;
    const machine = machineFromKey(entry.key, "p")!;
    const ownHost = machine === this.options.transport.self.machine && record.ownerHostId === this.options.transport.self.hostId;
    return {
      machine, ownerHostId: record.ownerHostId, ownerIdentityId: record.ownerIdentityId,
      ownerIncarnation: record.ownerIncarnation!, capabilities: [...record.capabilities],
      live: !!lease && machineFromKey(host!.key, "h") === machine &&
        lease.id === record.ownerHostId && lease.identityId === record.ownerIdentityId &&
        lease.rootId === record.rootId && lease.incarnation === record.ownerIncarnation &&
        host!.owner === entry.owner && !KV_TERMINAL.has(record.status) && lease.rootRecheck !== true &&
        (!ownHost || record.ownerIncarnation === this.options.ownerIncarnation && this.leaseLive()),
    };
  }

  resolve(participantId: string): ParticipantRoute | undefined {
    this.#assertReady();
    const entry = this.#entry(participantId);
    return entry ? this.#route(entry) : undefined;
  }

  whenChanged(participantId: string, signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    if (this.#closed) return Promise.reject(this.readinessError());
    return new Promise<void>((resolve, reject) => {
      const finish = (error?: unknown): void => {
        this.#waiters.delete(waiter);
        signal.removeEventListener("abort", abort);
        if (error !== undefined) reject(error); else resolve();
      };
      const abort = (): void => finish(signal.reason ?? new DOMException("Aborted", "AbortError"));
      const waiter: PresenceWaiter = { id: participantId, changed: () => finish(), fail: error => finish(error) };
      this.#waiters.add(waiter);
      signal.addEventListener("abort", abort, { once: true });
    });
  }

  /** KV-only closed cohort, including stale rows only when explicitly requested. */
  list(options: FabricParticipantListOptions = {}): FabricParticipantInfo[] {
    this.#assertReady();
    const result: FabricParticipantInfo[] = [];
    const unique = new Map<string, TransportKvEntry<FabricParticipantRecord> | undefined>();
    for (const entry of this.#records.values()) unique.set(entry.value.id, unique.has(entry.value.id) ? undefined : entry);
    for (const entry of unique.values()) {
      if (!entry) continue;
      const record = entry.value, route = this.#route(entry);
      const local = route.machine === this.options.transport.self.machine && record.ownerHostId === this.options.transport.self.hostId &&
        record.ownerIdentityId === this.options.identityId && record.ownerIncarnation === this.options.ownerIncarnation;
      if (!route.live && !options.includeStale || options.scope === "local" && !local ||
        options.scope === "lineage" && record.rootId !== this.options.rootId ||
        options.kinds && !options.kinds.includes(record.kind)) continue;
      result.push({ ...cloneJson(record), machine: route.machine, local, stale: !route.live });
    }
    return result.sort((a, b) => a.startedAt - b.startedAt || a.id.localeCompare(b.id));
  }

  get(id: string): FabricParticipantInfo | undefined {
    return this.list({ includeStale: false }).find(record => record.id === id);
  }

  #key(id: string): string { return `${this.options.transport.self.machine}.p.${tokenFor(id)}`; }
  #owner(): string { return `${this.options.transport.self.hostId}#${this.options.ownerIncarnation}`; }
  #ownRecord(record: FabricParticipantRecord): FabricParticipantRecord {
    const copy = freezeJson(cloneJson(record));
    if (!textValue(copy.id) || copy.ownerHostId !== this.options.transport.self.hostId || copy.ownerIdentityId !== this.options.identityId ||
      copy.ownerIncarnation !== this.options.ownerIncarnation || copy.rootId !== this.options.rootId ||
      !presenceValue({ key: this.#key(copy.id), machine: this.options.transport.self.machine,
        owner: this.#owner(), value: copy, revision: 1 })) throw new TransportInvalidError("Invalid owned KV participant record");
    return copy;
  }
  #same(entry: TransportKvEntry<unknown>, record: FabricParticipantRecord): boolean {
    return entry.key === this.#key(record.id) && entry.owner === this.#owner() && !!presenceValue(entry) &&
      canonicalJson(entry.value) === canonicalJson(record);
  }
  #serial<T>(key: string, work: () => Promise<T>): Promise<T> {
    const previous = this.#writes.get(key) ?? Promise.resolve();
    const result = previous.catch(() => undefined).then(work);
    this.#writes.set(key, result);
    void result.finally(() => { if (this.#writes.get(key) === result) this.#writes.delete(key); }).catch(() => undefined);
    return result;
  }
  #refreshDelay(): number {
    return KV_PRESENCE_REFRESH_MS * 0.8 + KV_PRESENCE_REFRESH_MS * 0.4 * (this.options.random ?? Math.random)();
  }
  #remember(key: string, record: FabricParticipantRecord, revision: number): KvPresencePublication {
    const now = performance.now();
    this.#owned.set(key, { record, revision, writtenAt: now, refreshAt: now + this.#refreshDelay() });
    this.#armRefresh();
    return { key, revision, rollback: () => this.#serial(key, () => this.#removeRevision(key, revision)) };
  }

  /** Await this receipt BEFORE launching. No worker or callback is invoked by the directory. */
  publishBeforeLaunch(record: FabricParticipantRecord): Promise<KvPresencePublication> {
    const copy = this.#ownRecord(record), key = this.#key(copy.id);
    return this.#serial(key, async () => {
      this.#assertWritable();
      if (this.#owned.has(key) || this.#pendingCleanup.has(key)) throw new TransportInvalidError("Presence admission already exists or needs cleanup");
      await this.#assertSoleRegistration(copy);
      this.#assertWritable();
      for (let attempt = 0; attempt < 2; attempt++) {
        try {
          const revision = await this.#presence.put(key, this.#owner(), copy, 0, this.#signal());
          return this.#admitted(key, copy, revision);
        } catch (error) {
          if (!uncertain(error)) {
            if (attempt === 1) this.#queueCleanup(key, copy); // A late first attempt must not leave a ghost.
            throw error; // A definite failure never authorizes launch.
          }
          if (attempt === 1) { this.#queueCleanup(key, copy); throw error; }
          let current: TransportKvEntry<unknown> | undefined;
          try { current = await this.#presence.get(key, this.#signal()); }
          catch (readError) { this.#queueCleanup(key, copy); throw readError; }
          if (current) {
            if (this.#same(current, copy)) return this.#admitted(key, copy, current.revision);
            throw new TransportInvalidError("Uncertain presence create belongs to a different record");
          }
          this.#assertWritable(); // Absent: retry ONCE, same key, owner and frozen JSON.
        }
      }
      throw new TransportUnavailableError("Presence admission did not settle");
    });
  }

  #admitted(key: string, record: FabricParticipantRecord, revision: number): KvPresencePublication {
    if (!this.leaseLive()) {
      this.#queueCleanup(key, record);
      throw new TransportUnavailableError("Owner lease lost before launch admission settled");
    }
    return this.#remember(key, record, revision);
  }

  /** On-change publication; only an initial own-root or restored durable actor may succeed a fenced predecessor. */
  publish(record: FabricParticipantRecord, options: { force?: boolean } = {}): Promise<KvPresencePublication> {
    const copy = this.#ownRecord(record), key = this.#key(copy.id);
    return this.#serial(key, async () => {
      this.#assertWritable();
      if (this.#pendingCleanup.has(key)) throw new TransportUnavailableError("Presence awaits uncertain admission cleanup");
      const owned = this.#owned.get(key);
      if (!owned) {
        await this.#assertSoleRegistration(copy);
        this.#assertWritable();
      }
      if (options.force) {
        // A verified broker reconnect invalidates the local freshness shortcut: read the
        // current KV revision and confirm an exact owner/value before refreshing it.
        const current = await this.#presence.get<unknown>(key, this.#signal());
        if (current && !this.#same(current, copy) && (!owned || !this.#same(current, owned.record))) {
          throw new TransportInvalidError("Reconnect presence refresh does not own the current KV record");
        }
        this.#assertWritable();
        const revision = await this.#update(key, copy, current?.revision ?? 0);
        return this.#admitted(key, copy, revision);
      }
      if (owned && canonicalJson(owned.record) === canonicalJson(copy) &&
        performance.now() - owned.writtenAt < KV_PRESENCE_REFRESH_MS) {
        return { key, revision: owned.revision, rollback: () => this.#serial(key, () => this.#removeRevision(key, owned.revision)) };
      }
      let revision: number;
      try { revision = await this.#update(key, copy, owned?.revision ?? 0); }
      catch (error) {
        // Restored durable actors retain their IDs across resident incarnations.
        // Agents, session actors, owned revisions and same-incarnation conflicts
        // must never acquire a read revision to displace another publisher.
        const ownRoot = copy.kind === "root" && copy.id === this.options.rootId && copy.id === this.options.identityId;
        const durableActor = copy.kind === "actor" && copy.residency === "durable";
        if (owned || errorCode(error) !== "FABRIC_KV_CONFLICT" || !ownRoot && !durableActor) throw error;
        const current = await this.#presence.get<unknown>(key, this.#signal());
        const predecessor = current && presenceValue(current);
        if (!current || current.key !== key || !predecessor || predecessor.kind !== copy.kind ||
          predecessor.id !== copy.id || predecessor.rootId !== copy.rootId ||
          predecessor.ownerHostId !== copy.ownerHostId || predecessor.ownerIdentityId !== copy.ownerIdentityId ||
          predecessor.sessionId !== copy.sessionId || predecessor.ownerIncarnation === copy.ownerIncarnation ||
          durableActor && (predecessor.residency !== "durable" || predecessor.parentId !== copy.parentId)) {
          throw new TransportInvalidError("Presence create conflict is not an owned predecessor");
        }
        // Custody's clean/native-exit proof plus exclusive lease create establishes
        // succession, not UUID ordering or a possibly stale lease watch snapshot.
        // The SAME host key must directly contain our new incarnation: absence,
        // malformed data or a still-live predecessor lease cannot authorize a CAS.
        const leaseKey = `${this.options.transport.self.machine}.h.${tokenFor(copy.ownerHostId)}`;
        const currentLease = await this.#leases.get<unknown>(leaseKey, this.#signal());
        const lease = currentLease && leaseValue(currentLease);
        if (!currentLease || currentLease.key !== leaseKey || currentLease.owner !== this.#owner() || !lease ||
          lease.id !== copy.ownerHostId || lease.rootId !== copy.rootId ||
          lease.identityId !== copy.ownerIdentityId || lease.incarnation !== copy.ownerIncarnation) {
          throw new TransportUnavailableError("Current owner lease does not authorize presence succession");
        }
        this.#assertWritable(); // Reads may outlive the monotonic lease window.
        this.#refuseHeldElsewhere(copy); // The watch may have seen another machine register during those reads.
        revision = await this.#update(key, copy, current.revision); // One CAS; never retry/adopt a lost revision.
        try {
          // KV has no cross-bucket transaction. Validate the exact lease revision
          // again after the CAS, before remembering or admitting this publication.
          const confirmed = await this.#leases.get<unknown>(leaseKey, this.#signal());
          const confirmedLease = confirmed && leaseValue(confirmed);
          if (!confirmed || confirmed.key !== currentLease.key || confirmed.revision !== currentLease.revision ||
            confirmed.owner !== currentLease.owner || !confirmedLease || canonicalJson(confirmedLease) !== canonicalJson(lease)) {
            throw new TransportUnavailableError("Owner lease changed during presence succession");
          }
          this.#assertWritable();
        } catch (error) {
          // Restore only our successful CAS revision, even if local authority is
          // now aborted. A newer presence writer wins; never retry or delete it.
          try { await this.#presence.put(key, current.owner, predecessor, revision, this.#signal(true)); }
          catch (undoError) { this.#report(undoError); }
          throw new TransportUnavailableError("Owner lease no longer authorizes presence succession", { cause: error });
        }
      }
      return this.#admitted(key, copy, revision);
    });
  }

  async #update(key: string, record: FabricParticipantRecord, revision: number): Promise<number> {
    try { return await this.#presence.put(key, this.#owner(), record, revision, this.#signal()); }
    catch (error) {
      if (!uncertain(error)) throw error;
      try {
        const current = await this.#presence.get(key, this.#signal());
        if (current && this.#same(current, record)) return current.revision;
      } catch (readError) { this.#report(readError); }
      // Retire the CAS receipt while the outcome is unknown, but retain its exact
      // confirmed predecessor for reconciliation. Never adopt a read revision.
      // A forced refresh may use create-only even if it has an older receipt.
      this.#queueCleanup(key, record, this.#owned.get(key), revision === 0);
      throw error;
    }
  }

  #armRefresh(): void {
    if (this.#closed || this.#refreshPass || this.#owned.size === 0) return;
    // A later publication may sample an earlier deadline than the currently armed row.
    if (this.#timer) clearTimeout(this.#timer);
    const due = Math.min(...[...this.#owned.values()].map(owned => owned.refreshAt));
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      void this.refreshOwned().catch(error => this.#report(error));
    }, Math.max(1, Math.ceil(due - performance.now())));
    this.#timer.unref?.();
  }

  /** Independent deadlines per row: successes spread over 144–216 s; failed retries stay at or below 180 s. */
  refreshOwned(): Promise<void> {
    if (this.#refreshPass) return this.#refreshPass;
    try { this.#assertWritable(); } catch (error) { return Promise.reject(error); }
    const pass = Promise.allSettled([...this.#owned].map(([key]) => this.#serial(key, async () => {
      const owned = this.#owned.get(key);
      if (!owned || performance.now() < owned.refreshAt) return;
      try {
        this.#assertWritable();
        const revision = await this.#update(key, owned.record, owned.revision);
        this.#admitted(key, owned.record, revision);
      } catch (error) {
        // A failed refresh is not a successful-write receipt. Keep its fresh jitter sample,
        // but never grow the old 180 s retry ceiling toward the 600 s presence TTL.
        if (this.#owned.get(key) === owned) owned.refreshAt = performance.now() + Math.min(KV_PRESENCE_REFRESH_MS, this.#refreshDelay());
        throw error;
      }
    }))).then(results => {
      const failed = results.find(result => result.status === "rejected");
      if (failed?.status === "rejected") throw failed.reason;
    });
    this.#refreshPass = pass;
    void pass.finally(() => {
      if (this.#refreshPass === pass) this.#refreshPass = undefined;
      this.#armRefresh();
    }).catch(() => undefined);
    return pass;
  }

  async #removeRevision(key: string, revision: number): Promise<boolean> {
    // Stop renewal even if the deletion is uncertain or a foreign revision already won.
    const owned = this.#owned.get(key);
    if (owned?.revision === revision) this.#owned.delete(key);
    const pending = this.#pendingCleanup.get(key);
    // Only this generation's receipt can withdraw its uncertain successor. Retain
    // the predecessor as exact delete authority, never as permission to restore it.
    const withdrawsPending = pending?.previous?.revision === revision;
    if (withdrawsPending) pending.withdrawn = true;
    try {
      const deleted = await this.#presence.delete(key, revision, this.#signal(true));
      if (deleted && withdrawsPending && this.#pendingCleanup.get(key) === pending) {
        // A successful predecessor CAS delete also fences its delayed update.
        this.#pendingCleanup.delete(key);
        if (this.#pendingCleanup.size === 0) this.#clearCleanupRetry();
      }
      return deleted;
    }
    catch (error) {
      // remove() cannot retry after #owned was retired. Preserve the exact-record
      // cleanup intent instead of leaving a terminal row routable until its TTL.
      if (owned?.revision === revision) this.#queueCleanup(key, owned.record);
      throw error;
    }
  }

  /** Terminal cleanup never reads a revision and then takes somebody else's row. */
  remove(id: string): Promise<boolean> {
    const key = this.#key(id);
    return this.#serial(key, async () => {
      const owned = this.#owned.get(key);
      const pending = this.#pendingCleanup.get(key);
      if (pending) {
        pending.withdrawn = true;
        this.#requestCleanup();
      }
      return owned ? this.#removeRevision(key, owned.revision) : false;
    });
  }

  #queueCleanup(key: string, record: FabricParticipantRecord, previous?: OwnedPresence, mayCreate = true): void {
    // A confirmed write that outlived its lease also invalidates the older receipt.
    this.#owned.delete(key);
    this.#pendingCleanup.set(key, { record, mayCreate, ...(previous ? { previous } : {}) });
    this.#requestCleanup();
  }
  #requestCleanup(): void {
    if (this.#closed || this.#pendingCleanup.size === 0) return;
    if (this.#flushing) { this.#cleanupAgain = true; return; }
    void this.reconcilePendingCleanup().catch(error => this.#report(error));
  }
  #clearCleanupRetry(): void {
    if (this.#cleanupTimer) clearTimeout(this.#cleanupTimer);
    this.#cleanupTimer = undefined;
  }
  #armCleanupRetry(): void {
    if (this.#closed || this.#cleanupTimer || this.#pendingCleanup.size === 0) return;
    // Watch put/READY remains primary. A failed read or unsettled delete needs this
    // bounded safety net; bursts must not resample or postpone an armed deadline.
    this.#cleanupTimer = setTimeout(() => {
      this.#cleanupTimer = undefined;
      this.#requestCleanup();
    }, 1_000 + 4_000 * (this.options.random ?? Math.random)());
    this.#cleanupTimer.unref?.();
  }

  /** Event-driven reconnect cleanup; the parent may also call once after transport recovery.
   * Failed reads/deletes retain intent and share one jittered safety-net retry. Restore only an
   * exact, nonwithdrawn predecessor; otherwise attempt one exact-record CAS delete per pass. */
  reconcilePendingCleanup(): Promise<void> {
    if (this.#flushing) return this.#flushing;
    let retryNeeded = false;
    const flushing = Promise.all([...this.#pendingCleanup].map(([key, intent]) => this.#serial(key, async () => {
      if (this.#pendingCleanup.get(key) !== intent) return;
      const { record, previous } = intent;
      let current: TransportKvEntry<unknown> | undefined;
      try { current = await this.#presence.get(key, this.#signal(true)); }
      catch (error) { retryNeeded = true; this.#report(error); return; }
      if (!current) {
        // After a successful absence read (including a tombstone from a delete
        // whose ACK was lost), a late positive-revision CAS can't match. Only
        // a delayed create can still appear; keep that cleanup intent armed.
        if (!intent.mayCreate) this.#pendingCleanup.delete(key);
        return;
      }
      const confirmed = previous && current.revision === previous.revision && this.#same(current, previous.record);
      if (confirmed && !intent.withdrawn && !this.#closed) {
        this.#pendingCleanup.delete(key);
        // The uncertain update did not replace this exact confirmed revision. A late
        // write still has to win its original CAS; no unknown revision is authority.
        this.#owned.set(key, previous);
        this.#armRefresh();
        return;
      }
      // Withdrawal/close forbids restoration, not the exact predecessor CAS delete.
      if (!confirmed && !this.#same(current, record)) { this.#pendingCleanup.delete(key); return; }
      try {
        // A delayed original CAS may win after GET. Retain the obligation until
        // deletion wins; the next pass must recheck exact owner/body/revision.
        if (await this.#presence.delete(key, current.revision, this.#signal(true))) this.#pendingCleanup.delete(key);
        else retryNeeded = true;
      } catch (error) { retryNeeded = true; this.#report(error); }
    }))).then(() => undefined);
    this.#flushing = flushing;
    void flushing.finally(() => {
      if (this.#flushing === flushing) this.#flushing = undefined;
      if (retryNeeded) this.#armCleanupRetry();
      else this.#clearCleanupRetry(); // Successful absence retains late-write protection without polling.
      // A watch event during any pass (including a manual one) gets one serial follow-up.
      if (this.#cleanupAgain) { this.#cleanupAgain = false; this.#requestCleanup(); }
    }).catch(() => undefined);
    return flushing;
  }

  /** Stops watches/refreshes, joins in-flight writes, then CAS-withdraws only this helper's receipts. */
  close(): Promise<void> {
    if (this.#closing) return this.#closing;
    this.#stop(new DirectoryNotReadyError());
    this.#closing = (async () => {
      await Promise.allSettled([...this.#watchTasks]);
      await this.#flushing?.catch(error => this.#report(error));
      await Promise.allSettled([...this.#writes.values()]);
      await Promise.all([...this.#owned].map(([key, owned]) => this.#serial(key, async () => {
        try { await this.#removeRevision(key, owned.revision); } catch (error) { this.#report(error); }
      })));
      await this.reconcilePendingCleanup();
    })();
    return this.#closing;
  }
}
