// Frozen ParticipantDirectory from installed Fabric release 147890953ee591351ba285ab812bc4a25d09c2b6.
// Original SHA-256: 5e6f6635909566e1472f519b464644bb144d5d9d27c9fde975024824f790c67f.
// Import paths are adapted to shared low-level helpers, and local identifiers and comments are
// reworded (logic unchanged; the hash above is of the unmodified original). Do NOT upgrade this reader's
// record parser/allowlist: it represents already-running runtimes in mixed-generation tests.
import { createHash } from "node:crypto";
import { participantProject, participantRole, repositoryOf } from "../../src/topology/project-identity.js";
import type { FabricMainAgentInfo } from "../../src/main-agent.js";
import { MeshStore, type MeshBatchOperation, type MeshIdentity, type MeshStateEntry } from "../../src/mesh/store.js";
import type {
  FabricHostRecord,
  FabricParticipantInfo,
  FabricParticipantKind,
  FabricParticipantListOptions,
  FabricParticipantRecord,
  FabricParticipantSource,
  FabricPeerInfo,
} from "../../src/topology/types.js";

import { reapDeadHostRecords } from "../../src/topology/host-reaper.js";
import {
  fileLeasesOnly,
  hostLeaseExpiry,
  LIVENESS_POLICY_KEY,
  readHostLease,
  readHostLeases,
  removeHostLease,
  STATE_LEASE_RENEW_MS,
  writeHostLease,
} from "../../src/topology/host-leases.js";
import { peerLabelPrefix } from "../../src/topology/peer-settle.js";
import {
  participantFilesOnly,
  readParticipantFile,
  readParticipantFiles,
  removeParticipantFileIf,
  writeParticipantFileIf,
} from "../../src/topology/participant-files.js";

const PARTICIPANT_PREFIX = "topology/participants/";
/** Project-scoped monotonic counter backing Linear-style peer labels. Never shrinks. */
const PEER_SEQ_KEY = ["topology", "peer-seq"].join("/");
const HOST_PREFIX = "topology/hosts/";
const LEGACY_SESSION_PREFIX = "sessions/";
const LEGACY_ACTOR_PREFIX = "actors/";
const PARTICIPANT_HEARTBEAT_MS = 5_000;
const PARTICIPANT_LEASE_MS = 15_000;
/** Addressable across a live reload, but a failed reload stops accepting after this lease. */
export const MAIN_RELOAD_LEASE_MS = 30_000;
/**
 * Change-driven refreshes (agent UI updates, actor changes) run at most once per this
 * interval, and write only when a published record changed (example-repo#367: each write
 * rewrites the whole shared mesh state under its lock). The heartbeat timer still renews
 * the lease every heartbeat interval.
 */
const CHANGE_REFRESH_MIN_MS = 1_000;
/**
 * Activity counters change on almost every turn and tool call. A change in them alone does not
 * rewrite the shared state; they ride a write at most this often, or along with any other write
 * (example-repo#816: more than half of the participant rewrites were counters only). Readers
 * (the dashboard, agents.list/status/members of remote agents) show them up to this old.
 */
const ACTIVITY_REFRESH_MS = 60_000;
/** Fields a record's `changed` test ignores: timestamps and activity counters. */
const QUIET_FIELDS = {
  updatedAt: undefined,
  currentTool: undefined,
  turns: undefined,
  toolCalls: undefined,
  usage: undefined,
  actorQueued: undefined,
  actorMessages: undefined,
} as const;
/** How often a host sweeps records of long-dead hosts (example-repo#367); the first sweep waits too. */
const DEAD_HOST_SWEEP_MS = 15 * 60 * 1_000;
const hashedKey = (prefix: string, id: string): string =>
  prefix + createHash("sha256").update(id).digest("hex");

// A record may be in its own file and in the shared state (example-repo#2004): during a mixed
// rollout a newer runtime writes both and an older one only the state. The later write wins; on a
// tie, the file. An older runtime claims a key only once its owner has lapsed, so its write is the
// later one.
// A mirror (a bridged remote record, only ever in the state) never outranks a native file at the
// same key, whatever the timestamps: a local record always keeps precedence (#132).
const isMirror = (item: MeshStateEntry): boolean =>
  isRecord(item.value) && item.value.remoteHost !== undefined;
const laterOf = (file: MeshStateEntry | undefined, sharedList: MeshStateEntry | undefined): MeshStateEntry | undefined =>
  !file ? sharedList : !sharedList || isMirror(sharedList) ? file : sharedList.updatedAt > file.updatedAt ? sharedList : file;

// The merged entries, and the state mirrors a native file shadowed (still checked for a collision,
// so a refused mirror is reported whichever native copy won).
const mergeEntries = (
  fileEntries: readonly MeshStateEntry[],
  sharedList: readonly MeshStateEntry[],
): { entries: MeshStateEntry[]; shadowed: MeshStateEntry[] } => {
  const index = new Map<string, MeshStateEntry>();
  const shadowed: MeshStateEntry[] = [];
  for (const item of fileEntries) index.set(item.key, item);
  for (const item of sharedList) {
    const file = index.get(item.key);
    if (file && isMirror(item)) shadowed.push(item);
    index.set(item.key, laterOf(file, item)!);
  }
  return { entries: [...index.values()], shadowed };
};

const isLockTimeout = (error: unknown): error is Error =>
  error instanceof Error &&
  ((error as Error & { code?: unknown }).code === "FABRIC_MESH_LOCK_TIMEOUT" ||
    error.message.indexOf("Timed out waiting for the Fabric mesh lock") === 0);

const isRecord = (raw: unknown): raw is Record<string, unknown> =>
  typeof raw === "object" && raw !== null && !Array.isArray(raw);

const kindOf = (raw: unknown): FabricParticipantKind | undefined =>
  raw === "root" || raw === "agent" || raw === "actor" ? raw : undefined;

const TRANSPORT_NAMES = new Set([
  "host",
  "auto",
  "process",
  "tmux",
  "screen",
  "localterm",
  "herdr",
]);
const CAPABILITY_NAMES = new Set([
  "steer",
  "followUp",
  "stop",
  "ask",
  "actor-bindings",
  "attach",
  "fabric",
]);

interface DirectorySnapshot {
  hosts: MeshStateEntry[];
  participants: FabricParticipantRecord[];
  /** State mirrors a native participant file shadowed: still checked for a collision. */
  shadowed: FabricParticipantRecord[];
  legacySessions: MeshStateEntry[];
  legacyActors: MeshStateEntry[];
}

const freezeDeep = <T>(raw: T): T => {
  if (typeof raw === "object" && raw !== null && !Object.isFrozen(raw)) {
    Object.freeze(raw);
    for (const child of Object.values(raw)) freezeDeep(child);
  }
  return raw;
};

// A host name the mesh bridge marks mirrored records with (example-repo#2004). Absent: a record
// this mesh's own hosts wrote. Present but invalid: the record is rejected.
const REMOTE_HOST = /^[A-Za-z0-9][\w.-]{0,62}$/;
const validRemoteHost = (raw: unknown): boolean =>
  raw === undefined || (typeof raw === "string" && REMOTE_HOST.test(raw));

const allStringsOrAbsent = (raw: Record<string, unknown>, keys: readonly string[]): boolean =>
  keys.every((key) => raw[key] === undefined || typeof raw[key] === "string");

const decodeParticipant = (item: MeshStateEntry): FabricParticipantRecord | undefined => {
  if (!isRecord(item.value) || item.value.format !== 1) return undefined;
  const raw = item.value as Partial<FabricParticipantRecord> & Record<string, unknown>;
  const kind = kindOf(raw.kind);
  if (
    !kind ||
    (raw.interactive !== undefined && typeof raw.interactive !== "boolean") ||
    !validRemoteHost(raw.remoteHost) ||
    // Optional fields that consumers read as strings (peer cards, labels, leader selection):
    // a malformed one drops this record alone, never the listing (example-repo#2045).
    !allStringsOrAbsent(raw, ["sessionId", "cwd", "label", "role", "project", "repository", "model", "thinking", "parentId"]) ||
    // v1 of the bridge mirrors root presence only; remote agents and actors come in v2.
    (raw.remoteHost !== undefined && kind !== "root") ||
    typeof raw.id !== "string" ||
    item.key !== hashedKey(PARTICIPANT_PREFIX, raw.id) ||
    typeof raw.rootId !== "string" ||
    typeof raw.ownerHostId !== "string" ||
    typeof raw.ownerIdentityId !== "string" ||
    item.updatedBy.id !== raw.ownerIdentityId ||
    typeof raw.name !== "string" ||
    typeof raw.status !== "string" ||
    (raw.runner !== "pi" && raw.runner !== "claude" && raw.runner !== "veda") ||
    typeof raw.transport !== "string" ||
    !TRANSPORT_NAMES.has(raw.transport) ||
    !Array.isArray(raw.capabilities) ||
    !raw.capabilities.every(
      (capability) => typeof capability === "string" && CAPABILITY_NAMES.has(capability),
    ) ||
    typeof raw.startedAt !== "number" ||
    typeof raw.updatedAt !== "number" ||
    raw.controlProtocol !== "v1" &&
    raw.controlProtocol !== "legacy"
  ) {
    return undefined;
  }
  return raw as FabricParticipantRecord;
};

const decodeHost = (item: MeshStateEntry): FabricHostRecord | undefined => {
  if (!isRecord(item.value) || item.value.format !== 1) return undefined;
  const raw = item.value as Partial<FabricHostRecord>;
  if (
    typeof raw.id !== "string" ||
    item.key !== hashedKey(HOST_PREFIX, raw.id) ||
    !validRemoteHost(raw.remoteHost) ||
    typeof raw.rootId !== "string" ||
    !isRecord(raw.identity) ||
    typeof raw.identity.id !== "string" ||
    typeof raw.identity.name !== "string" ||
    item.updatedBy.id !== raw.identity.id ||
    (raw.identity.kind !== "main" &&
      raw.identity.kind !== "agent" &&
      raw.identity.kind !== "actor") ||
    typeof raw.startedAt !== "number" ||
    typeof raw.updatedAt !== "number" ||
    typeof raw.expiresAt !== "number"
  ) {
    return undefined;
  }
  return raw as FabricHostRecord;
};

const toPeer = (member: FabricParticipantInfo): FabricPeerInfo | undefined => {
  if (
    member.kind !== "root" ||
    !member.cwd ||
    !member.sessionId ||
    (member.status !== "idle" && member.status !== "running" && member.status !== "stopping" && member.status !== "reloading")
  ) {
    return undefined;
  }
  // A mirrored root's label comes from its own mesh's sequence, so it can repeat a local label:
  // the host suffix keeps every label a selector can match unique (example-repo#2004).
  const at = member.remoteHost ? `@${member.remoteHost}` : "";
  const label = member.label ? member.label + at : undefined;
  return {
    id: member.id,
    name: label ?? "Peer " + member.sessionId.slice(0, 8) + at,
    ...(label ? { label } : {}),
    ...(typeof member.role === "string" ? { role: member.role } : {}),
    ...(typeof member.project === "string" ? { project: member.project } : {}),
    ...(member.repository ? { repository: member.repository } : {}),
    ...(member.interactive !== undefined ? { interactive: member.interactive } : {}),
    kind: "peer",
    // A shutting-down root stays listed as a peer (its steer fails with a clear error).
    status: member.status === "running" ? "running" : "idle",
    runner: "pi",
    transport: "host",
    cwd: member.cwd,
    sessionId: member.sessionId,
    ...(member.model ? { model: member.model } : {}),
    ...(member.thinking ? { thinking: member.thinking } : {}),
    startedAt: member.startedAt,
    updatedAt: member.updatedAt,
    pendingMessages: member.pendingMessages === true,
    local: false,
    ...(member.remoteHost ? { host: member.remoteHost } : {}),
  };
};

// A mirrored participant counts only under a host record the bridge mirrored from the same
// remote host, and a local one only under a local host record: neither side may claim
// the other's owner. A mirrored host never carries this host's id (example-repo#2004).
const ownerAgrees = (
  member: FabricParticipantRecord,
  holder: FabricHostRecord | undefined,
  localHostId: string,
): boolean =>
  !holder ||
  (holder.remoteHost === member.remoteHost && !(holder.remoteHost !== undefined && holder.id === localHostId));

const ownedHere = (member: FabricParticipantRecord, localHostId: string): boolean =>
  member.remoteHost === undefined && member.ownerHostId === localHostId;

/** Mesh topic of a refused mirrored record (example-repo#2004); one event per collision and process. */
export const MIRROR_COLLISION_TOPIC = "fabric.topology.mirror-refused";

const legacyRootOf = (
  item: MeshStateEntry,
  localRootId: string,
  now: number,
): FabricParticipantInfo | undefined => {
  if (now - item.updatedAt > PARTICIPANT_LEASE_MS || !isRecord(item.value)) return undefined;
  const raw = item.value;
  if (
    typeof raw.id !== "string" ||
    raw.id === localRootId ||
    typeof raw.sessionId !== "string" ||
    item.key !== `${LEGACY_SESSION_PREFIX}${raw.sessionId}` ||
    item.updatedBy.id !== raw.id ||
    typeof raw.cwd !== "string" ||
    typeof raw.startedAt !== "number" ||
    (raw.status !== "idle" && raw.status !== "running")
  ) {
    return undefined;
  }
  return {
    format: 1,
    id: raw.id,
    kind: "root",
    rootId: raw.id,
    ownerHostId: raw.id,
    ownerIdentityId: raw.id,
    name: typeof raw.name === "string" ? raw.name : "main",
    status: raw.status,
    runner: "pi",
    transport: "host",
    capabilities: ["steer", "followUp", "fabric"],
    cwd: raw.cwd,
    sessionId: raw.sessionId,
    ...(typeof raw.model === "string" ? { model: raw.model } : {}),
    ...(typeof raw.thinking === "string" ? { thinking: raw.thinking } : {}),
    startedAt: raw.startedAt,
    updatedAt: item.updatedAt,
    pendingMessages: raw.pendingMessages === true,
    controlProtocol: "legacy",
    local: false,
    stale: false,
  };
};

const legacyActorOf = (
  item: MeshStateEntry,
  roots: Map<string, FabricParticipantInfo>,
): FabricParticipantInfo | undefined => {
  if (!isRecord(item.value)) return undefined;
  const raw = item.value;
  if (
    typeof raw.id !== "string" ||
    typeof raw.name !== "string" ||
    (raw.runner !== "pi" && raw.runner !== "claude" && raw.runner !== "veda") ||
    typeof raw.status !== "string"
  ) {
    return undefined;
  }
  const rootRec = roots.get(item.updatedBy.id);
  if (
    !rootRec?.sessionId ||
    item.key !== `${LEGACY_ACTOR_PREFIX}${rootRec.sessionId}/${raw.id}`
  ) {
    return undefined;
  }
  const active = raw.status !== "stopped";
  return {
    format: 1,
    id: raw.id,
    kind: "actor",
    rootId: rootRec.id,
    ownerHostId: rootRec.id,
    ownerIdentityId: item.updatedBy.id,
    parentId: rootRec.id,
    name: raw.name,
    status: raw.status,
    runner: raw.runner,
    transport: "host",
    capabilities: [
      ...(active ? (["steer", "followUp"] as const) : []),
      ...(raw.runner === "pi" ? (["fabric"] as const) : []),
    ],
    startedAt: typeof raw.createdAt === "number" ? raw.createdAt : item.updatedAt,
    updatedAt: item.updatedAt,
    controlProtocol: "legacy",
    local: false,
    stale: false,
  };
};

export interface ParticipantDirectoryOptions {
  enabled: boolean;
  hostId: string;
  rootId: string;
  identity: MeshIdentity;
  selfOwnerHostId?: string;
  selfOwnerIdentityId?: string;
  heartbeatMs?: number;
  leaseMs?: number;
  /**
   * Sweep records of hosts gone for this long (default 6 h), at most every sweepMs (default
   * 15 min, the first sweep waiting as long). false turns it off (secondary directories, tests).
   */
  reapDeadHosts?: false | { deadAfterMs?: number; sweepMs?: number };
}

export type ParticipantSnapshotSource = () => FabricParticipantRecord[];

export class ParticipantDirectory implements FabricParticipantSource {
  readonly #sources = new Set<ParticipantSnapshotSource>();
  readonly #startedAt = Date.now();
  readonly #heartbeatMs: number;
  readonly #leaseMs: number;
  readonly #localRecords = new Map<string, FabricParticipantRecord>();
  #parsedCache: { token: object; files: readonly MeshStateEntry[]; value: DirectorySnapshot } | undefined;
  #parsedEntries = new Map<string, { version: number; updatedAt: number; entry: MeshStateEntry }>();
  readonly #reportedCollisions = new Set<string>();
  #timer: NodeJS.Timeout | undefined;
  #closed = false;
  #refreshing: Promise<void> | undefined;
  #refreshScheduled = false;
  #refreshAgain = false;
  #refreshTimer: ReturnType<typeof setTimeout> | undefined;
  /** When the last change-driven refresh started (the throttle's reference). */
  #changeRefreshAt = 0;
  /** True when the refresh in flight renews the lease (a heartbeat), false when it only publishes changes. */
  #refreshingFull = false;
  #refreshedAt = Date.now();
  #refreshStartedAt: number | undefined;
  #refreshError: unknown;
  #deadHostSweepAt = Date.now();
  #quiescing = false;
  #reloadUntil: number | undefined;
  #reloadPublished = false;
  /** When a committed write last carried this host's participant records. */
  #recordsWrittenAt = 0;

  constructor(
    readonly mesh: MeshStore,
    readonly options: ParticipantDirectoryOptions,
  ) {
    this.#heartbeatMs = Math.max(100, options.heartbeatMs ?? PARTICIPANT_HEARTBEAT_MS);
    this.#leaseMs = Math.max(this.#heartbeatMs * 2, options.leaseMs ?? PARTICIPANT_LEASE_MS);
  }

  registerSource(source: ParticipantSnapshotSource): () => void {
    this.#sources.add(source);
    if (this.#timer !== undefined) this.scheduleRefresh();
    return () => {
      this.#sources.delete(source);
      if (this.#timer) this.scheduleRefresh();
    };
  }

  async start(): Promise<void> {
    if (this.#timer) return;
    this.#closed = false;
    this.#refreshError = undefined;
    this.#refreshedAt = Date.now();
    let initialError: unknown;
    try {
      await this.refresh();
    } catch (error) {
      initialError = error;
    }
    if (this.options.enabled) {
      // The heartbeat doubles as the recovery path: even when the initial
      // publish fails (for example a contended mesh lock at startup), keep
      // retrying so this host joins the mesh once the lock clears instead of
      // staying invisible until the next restart.
      this.#timer = setInterval(() => void this.refresh().catch(() => undefined), this.#heartbeatMs);
      this.#timer.unref();
    }
    if (initialError) throw initialError;
  }

  // Publishes changed local records soon: at once after a quiet second, otherwise at the
  // end of that second (a burst of changes costs one write).
  scheduleRefresh(): void {
    if (this.#closed) return;
    if (this.#refreshing) {
      this.#refreshAgain = true;
      return;
    }
    if (this.#refreshScheduled) return;
    this.#refreshScheduled = true;
    const run = (): void => {
      this.#refreshScheduled = false;
      this.#refreshTimer = undefined;
      void this.#runRefresh(false).catch(() => undefined);
    };
    const wait = this.#changeRefreshAt + CHANGE_REFRESH_MIN_MS - Date.now();
    if (wait <= 0) {
      queueMicrotask(run);
      return;
    }
    this.#refreshTimer = setTimeout(() => run(), wait);
    this.#refreshTimer.unref?.();
  }

  /** A heartbeat: publishes the records and renews this host's lease. */
  async refresh(): Promise<void> {
    if (this.#closed) return;
    if (this.#refreshing) {
      if (this.#refreshingFull) return this.#refreshing;
      // A change-only refresh may skip its write; renew the lease right after it.
      return this.#refreshing.catch(() => undefined).then(() => this.refresh());
    }
    return this.#runRefresh(true);
  }

  async #runRefresh(full: boolean): Promise<void> {
    if (this.#closed) return;
    if (this.#refreshing) {
      this.#refreshAgain = true;
      return;
    }
    const startedAt = Date.now();
    this.#refreshStartedAt = startedAt;
    if (!full) this.#changeRefreshAt = startedAt;
    const pending = this.#refresh(full);
    const finished = pending.then(() => undefined);
    finished.catch(() => undefined);                            // awaiters still see a failure
    this.#refreshing = finished;
    this.#refreshingFull = full;
    try {
      const wrote = await pending;
      if (!wrote) return;
      this.#refreshedAt = Date.now();
      this.#refreshError = undefined;
      if (full) this.#sweepDeadHosts();
    } catch (error) {
      this.#refreshError = error;
      throw error;
    } finally {
      this.#refreshing = undefined;
      this.#refreshStartedAt = undefined;
      if (this.#refreshAgain) {
        this.#refreshAgain = false;
        this.scheduleRefresh();
      }
    }
  }

  list(
    options: FabricParticipantListOptions = {},
    now = Date.now(),
  ): FabricParticipantInfo[] {
    if (!this.options.enabled) {
      const indexById = new Map<string, FabricParticipantInfo>();
      for (const member of this.#localRecords.values()) {
        if (options.scope === "lineage" && member.rootId !== this.options.rootId) continue;
        if (options.kinds && !options.kinds.includes(member.kind)) continue;
        indexById.set(member.id, { ...member, local: true, stale: false });
      }
      const ownRec = this.self(now);
      if (!options.kinds || options.kinds.includes(ownRec.kind)) indexById.set(ownRec.id, ownRec);
      return [...indexById.values()];
    }
    const mode = { fresh: options.fresh === true };
    const snap = this.#parsed(mode);
    const hostRows = this.#liveHosts(snap.hosts);
    const indexById = new Map<string, FabricParticipantInfo>();
    const turnedAway: string[] = [];
    for (const mirror of snap.shadowed) this.#collides(mirror, hostRows);
    for (const member of snap.participants) {
      const holder = hostRows.get(member.ownerHostId);
      if (!ownerAgrees(member, holder, this.options.hostId)) continue;
      if (this.#collides(member, hostRows)) {
        turnedAway.push(member.id);
        continue;
      }
      const gone =
        !holder ||
        holder.expiresAt < now ||
        (member.status === "reloading" && (member.reloadUntil ?? 0) < now) ||
        holder.identity.id !== member.ownerIdentityId ||
        holder.rootId !== member.rootId;
      if (gone && !options.includeStale) continue;
      const isHere = ownedHere(member, this.options.hostId);
      if (options.scope === "local" && !isHere) continue;
      if (options.scope === "lineage" && member.rootId !== this.options.rootId) continue;
      if (options.kinds && !options.kinds.includes(member.kind)) continue;
      indexById.set(member.id, { ...member, local: isHere, stale: gone });
    }
    // A local record a mirror overwrote in the shared state still answers from memory until
    // this host's next heartbeat puts it back: local always wins (example-repo#2004).
    for (const id of turnedAway) {
      const rec = this.#localRecords.get(id);
      if (!rec || indexById.has(id)) continue;
      if (options.scope === "lineage" && rec.rootId !== this.options.rootId) continue;
      if (options.kinds && !options.kinds.includes(rec.kind)) continue;
      indexById.set(id, { ...rec, local: true, stale: false });
    }
    const oldRoots = new Map(
      snap.legacySessions
        .flatMap((item) => {
          const rootRec = legacyRootOf(item, this.options.rootId, now);
          return rootRec ? [[rootRec.id, rootRec] as const] : [];
        }),
    );
    if (options.scope !== "local" && options.scope !== "lineage") {
      if (options.kinds === undefined || options.kinds.includes("root")) {
        for (const rootRec of oldRoots.values()) {
          if (!indexById.has(rootRec.id)) indexById.set(rootRec.id, rootRec);
        }
      }
      if (!options.kinds || options.kinds.includes("actor")) {
        for (const item of snap.legacyActors) {
          const actorRec = legacyActorOf(item, oldRoots);
          if (actorRec && !indexById.has(actorRec.id)) indexById.set(actorRec.id, actorRec);
        }
      }
    }
    const ownRec = this.self(now);
    if (
      (!options.kinds || options.kinds.includes(ownRec.kind)) &&
      options.scope !== "project" &&
      !indexById.has(ownRec.id)
    ) {
      indexById.set(ownRec.id, ownRec);
    }
    return [...indexById.values()].sort(
      (left, right) =>
        left.startedAt - right.startedAt || left.name.localeCompare(right.name) || left.id.localeCompare(right.id),
    );
  }

  // The directory's records, parsed once per parse of the shared state. list() used to run for every
  // dashboard rebuild, peer listing and ownership check, and each call cloned every participant
  // and host record of the fleet state: most of an idle Pi's CPU (example-repo#557). A new parse
  // copies only the entries whose version moved; the fleet state is rewritten several times a
  // second, but by a few writers. The copies are frozen because every caller shares them now.
  #parsed(mode: { fresh: boolean }): DirectorySnapshot {
    if (typeof this.mesh.stateToken !== "function" || typeof this.mesh.listAllShared !== "function") {
      const union = mergeEntries(this.#participantFiles(mode), this.mesh.listAll(PARTICIPANT_PREFIX, mode));
      return {
        hosts: this.mesh.listAll(HOST_PREFIX, mode),
        participants: this.#participantsOf(union.entries),
        shadowed: union.shadowed.flatMap((item) => decodeParticipant(item) ?? []),
        legacySessions: this.mesh.listAll(LEGACY_SESSION_PREFIX, mode),
        legacyActors: this.mesh.listAll(LEGACY_ACTOR_PREFIX, mode),
      };
    }
    const token = this.mesh.stateToken(mode);
    // Participant files are a second source (example-repo#2004): their listing is the same array
    // while no file changed, so it keys the cache with the state token.
    const fileEntries = this.#participantFiles(mode);
    const memo = this.#parsedCache;
    if (memo?.token === token && memo.files === fileEntries) return memo.value;
    const prior = this.#parsedEntries;
    const upcoming = new Map<string, { version: number; updatedAt: number; entry: MeshStateEntry }>();
    const snapshotOf = (prefix: string): MeshStateEntry[] => this.mesh.listAllShared(prefix, mode).map((sharedItem) => {
      const reused = prior.get(sharedItem.key);
      const item = reused && reused.version === sharedItem.version && reused.updatedAt === sharedItem.updatedAt
        ? reused.entry
        : freezeDeep(structuredClone(sharedItem) as MeshStateEntry);
      upcoming.set(sharedItem.key, { version: sharedItem.version, updatedAt: sharedItem.updatedAt, entry: item });
      return item;
    });
    const raw: DirectorySnapshot = {
      hosts: snapshotOf(HOST_PREFIX),
      ...((): Pick<DirectorySnapshot, "participants" | "shadowed"> => {
        const union = mergeEntries(fileEntries, snapshotOf(PARTICIPANT_PREFIX));
        return {
          participants: this.#participantsOf(union.entries),
          shadowed: union.shadowed.flatMap((item) => decodeParticipant(item) ?? []),
        };
      })(),
      legacySessions: snapshotOf(LEGACY_SESSION_PREFIX),
      legacyActors: snapshotOf(LEGACY_ACTOR_PREFIX),
    };
    this.#parsedEntries = upcoming;
    this.#parsedCache = { token, files: fileEntries, value: raw };
    return raw;
  }

  // Valid host records by id, each with its effective expiry: the later of its shared-state
  // lease and its file lease (example-repo#816).
  #liveHosts(entries: Iterable<MeshStateEntry>): Map<string, FabricHostRecord> {
    const leaseMap = readHostLeases(this.mesh.root);
    const hostRows = new Map<string, FabricHostRecord>();
    for (const item of entries) {
      const hostRow = decodeHost(item);
      if (hostRow) hostRows.set(hostRow.id, { ...hostRow, expiresAt: hostLeaseExpiry(leaseMap, hostRow) });
    }
    return hostRows;
  }

  // A mirrored record never shadows a local target (example-repo#2004): it is refused when its id
  // or root is a participant this host publishes, this host's own root or identity, or any
  // unmirrored host's id, root or identity anywhere on this mesh.
  // ponytail: a mirror that overwrote another local host's child agent is not detectable here;
  // that host's next heartbeat reclaims its key, and the bridge never overwrites unmirrored keys.
  #collides(member: FabricParticipantRecord, hostRows: ReadonlyMap<string, FabricHostRecord>, report = true): boolean {
    if (member.remoteHost === undefined) return false;
    const idSet = new Set([member.id, member.rootId]);
    let collides = [...idSet].some((id) =>
      this.#localRecords.has(id) || id === this.options.rootId || id === this.options.identity.id);
    for (const hostRow of hostRows.values()) {
      if (collides) break;
      collides = hostRow.remoteHost === undefined &&
        (idSet.has(hostRow.id) || idSet.has(hostRow.rootId) || idSet.has(hostRow.identity.id));
    }
    if (collides && report) this.#reportCollision(member);
    return collides;
  }

  #reportCollision(member: FabricParticipantRecord): void {
    this.#reportRefusal(member.id, member.remoteHost, "it collides with a local participant", {
      rootId: member.rootId, ownerHostId: member.ownerHostId,
    });
  }

  // A record the bridge marked remoteHost that fails validation: dropped alone, logged once.
  #reportMalformedMirror(item: MeshStateEntry): void {
    const raw = isRecord(item.value) ? item.value : undefined;
    if (!raw || raw.remoteHost === undefined) return;
    const id = typeof raw.id === "string" ? raw.id.slice(0, 200) : item.key;
    const remoteHost = typeof raw.remoteHost === "string" ? raw.remoteHost.slice(0, 64) : "(invalid)";
    this.#reportRefusal(id, remoteHost, "it is malformed", {});
  }

  #reportRefusal(id: string, remoteHost: string | undefined, reason: string, extra: Record<string, unknown>): void {
    const key = `${id}\0${remoteHost}\0${reason}`;
    if (this.#reportedCollisions.size >= 1_000 || this.#reportedCollisions.has(key)) return;
    this.#reportedCollisions.add(key);
    void this.mesh.publish({
      topic: MIRROR_COLLISION_TOPIC,
      kind: "refused",
      from: this.options.identity,
      text: `Refused mirrored record ${id} from remote host ${remoteHost}: ${reason}`,
      data: { id, remoteHost, reason, ...extra },
    }).catch(() => undefined);
  }

  /** Validated mirror attribution, including expired leases; fresh and without publishing refusals. */
  mirroredControlOwner(
    ownerHostId: string,
    ownerIdentityId: string | undefined,
    targetId: string,
  ): { remoteHost: string; expiresAt: number } | undefined {
    if (!this.options.enabled || ownerIdentityId === undefined) return undefined;
    const mode = { fresh: true };
    const item = this.#participantEntry(hashedKey(PARTICIPANT_PREFIX, targetId), mode);
    const member = item ? decodeParticipant(item) : undefined;
    if (
      !member?.remoteHost ||
      member.id !== targetId ||
      member.kind !== "root" ||
      member.rootId !== targetId ||
      member.ownerHostId !== ownerHostId ||
      member.ownerIdentityId !== ownerIdentityId
    ) return undefined;
    const hostRows = this.#liveHosts(this.mesh.listAll(HOST_PREFIX, mode));
    const holder = hostRows.get(ownerHostId);
    if (
      !holder ||
      !ownerAgrees(member, holder, this.options.hostId) ||
      holder.identity.id !== ownerIdentityId ||
      holder.rootId !== member.rootId ||
      !Number.isFinite(holder.expiresAt) ||
      this.#collides(member, hostRows, false)
    ) return undefined;
    return { remoteHost: member.remoteHost, expiresAt: holder.expiresAt };
  }

  lastKnown(id: string, now = Date.now()): { participant: FabricParticipantInfo; lapsedMs: number } | undefined {
    if (!this.options.enabled) return undefined;
    const target = id !== "main" ? id : this.options.rootId;
    // Fresh: this answers whether a lease lapsed, so a lease file read within the listing's reuse
    // window (example-repo#557) must not hide a lapse or removal since. It runs only for an unknown id.
    const member = this.list({ scope: "project", includeStale: true, fresh: true }, now)
      .find((candidate) => candidate.id === target);
    if (!member?.stale) return undefined;
    const item = this.mesh.get(hashedKey(HOST_PREFIX, member.ownerHostId));
    const hostRow = item ? this.#liveHosts([item]).get(member.ownerHostId) : undefined;
    const sameHost = hostRow && hostRow.identity.id === member.ownerIdentityId && hostRow.rootId === member.rootId;
    return { participant: member, lapsedMs: sameHost ? Math.max(0, now - hostRow.expiresAt) : Number.POSITIVE_INFINITY };
  }

  // With the mesh enabled, every local record on it is one this host published at its last
  // refresh, so false is exact for get(id)?.local. A record left over from this host's previous run, before its first
  // refresh here, counts as not published; it is removed or republished on that refresh.
  publishes(id: string): boolean {
    return this.#localRecords.has(id === "main" ? this.options.rootId : id);
  }

  get(id: string, now = Date.now(), options: { fresh?: boolean } = {}): FabricParticipantInfo | undefined {
    const target = id !== "main" ? id : this.options.rootId;
    // One record and its owner's lease, not a clone of the whole directory: actor ownership
    // checks call this per actor (example-repo#784). A missing or stale record takes the full
    // list, which also knows legacy roots, so the answer is the same.
    if (this.options.enabled) {
      const mode = { fresh: options.fresh === true };
      const item = this.#participantEntry(hashedKey(PARTICIPANT_PREFIX, target), mode);
      const member = item ? decodeParticipant(item) : undefined;
      if (member?.id === target && (
        member.remoteHost === undefined ||
        !this.#collides(member, this.#liveHosts(this.mesh.listAll(HOST_PREFIX, mode)))
      )) {
        const hostEntry = this.mesh.get(hashedKey(HOST_PREFIX, member.ownerHostId), mode);
        const holder = hostEntry ? decodeHost(hostEntry) : undefined;
        const lease = holder ? readHostLease(this.mesh.root, holder.id) : undefined;
        if (
          holder &&
          ownerAgrees(member, holder, this.options.hostId) &&
          !(member.status === "reloading" && (member.reloadUntil ?? 0) < now) &&
          hostLeaseExpiry(lease ? new Map([[holder.id, lease]]) : new Map(), holder) >= now &&
          holder.identity.id === member.ownerIdentityId &&
          holder.rootId === member.rootId
        ) {
          return { ...member, local: ownedHere(member, this.options.hostId), stale: false };
        }
      }
    }
    return this.list({ scope: "project", ...(options.fresh ? { fresh: true } : {}) }, now)
      .find((member) => member.id === target);
  }

  // A stalled mesh writer (for example a signal-stopped lock holder, example-repo#266)
  // stops every host lease from renewing, so peers soon look departed. This reports it;
  // the directory's own reads (get, list, sessions, peers) never throw, since timers,
  // the dashboard and local ownership checks consume them. User-facing listings and
  // "unknown participant" answers convert it into an error rather than an empty answer.
  // Two signals: this host's heartbeat failed on a mesh-lock timeout; or, before any
  // timeout, a peer lease lapsed after this host's last committed heartbeat, while that
  // commit is two intervals overdue (or the heartbeat failed). The same lock may be what
  // stopped the peer renewing, so the lapse is no proof of departure yet. Elapsed wait alone is
  // not a signal: a complete listing of fresh leases stays usable under long contention.
  // ponytail: until the commit is overdue a plain listing can still omit such a peer for
  // up to two intervals; peer-settle, the decision that acts on absence, waits for a later
  // commit instead (confirmedAt). Revisit when another consumer acts on absence.
  writeStalled(now = Date.now()): Error | undefined {
    if (!this.options.enabled || this.#closed) return undefined;
    const error = this.#refreshError;
    if (isLockTimeout(error)) {
      return new Error(
        "Fabric mesh is write-stalled: " + error.message + ". Participant leases have not renewed for " +
          `${Math.round((now - this.#refreshedAt) / 1000)} s, so peer visibility is unknown, not empty.`,
      );
    }
    const confirmed = this.#refreshedAt;
    const unconfirmed = error !== undefined || now - confirmed > this.#heartbeatMs * 2;
    if (!unconfirmed) return undefined;
    const gone = this.#lapsedSince(confirmed, now);
    if (gone === 0) return undefined;
    return new Error(
      `Fabric mesh is write-stalled: ${gone} peer lease${gone === 1 ? "" : "s"} lapsed while this host's ` +
        `heartbeat has not committed for ${((now - confirmed) / 1000).toFixed(1)} s, so peer visibility is unknown, not empty.`,
    );
  }

  /** When this host last committed its heartbeat: lapses before it happened on a working mesh. */
  confirmedAt(): number {
    return this.#refreshedAt;
  }

  // Count of peer leases (host leases and legacy session entries) that lapsed in (since, now].
  #lapsedSince(since: number, now: number): number {
    let gone = 0;
    for (const hostRow of this.#liveHosts(this.mesh.listAll(HOST_PREFIX)).values()) {
      // A mirrored lease lapses when its bridge stops, which says nothing about this mesh's lock.
      if (hostRow.id !== this.options.hostId && hostRow.remoteHost === undefined && hostRow.expiresAt > since && hostRow.expiresAt <= now) gone += 1;
    }
    for (const item of this.mesh.listAll(LEGACY_SESSION_PREFIX)) {
      const expiresAt = item.updatedAt + PARTICIPANT_LEASE_MS;
      const id = isRecord(item.value) ? item.value.id : undefined;
      if (id !== this.options.rootId && expiresAt > since && expiresAt <= now) gone += 1;
    }
    return gone;
  }

  self(now = Date.now()): FabricParticipantInfo {
    const current =
      this.#localRecords.get(this.options.identity.id) ??
      this.#parsed({ fresh: false }).participants
        .find((member) => member.id === this.options.identity.id && member.remoteHost === undefined);
    if (current) {
      return {
        ...current,
        local: current.ownerHostId === this.options.hostId,
        stale: false,
      };
    }
    const kind: FabricParticipantKind =
      this.options.identity.kind === "main" ? "root" : this.options.identity.kind;
    return {
      format: 1,
      id: this.options.identity.id,
      kind,
      rootId: this.options.rootId,
      ownerHostId: (this.options.selfOwnerHostId ?? this.options.hostId),
      ownerIdentityId: this.options.selfOwnerIdentityId ?? this.options.identity.id,
      ...(kind === "root" ? {} : { parentId: this.options.rootId }),
      name: this.options.identity.name,
      status: "running",
      runner: "pi",
      transport: "host",
      capabilities: ["steer", "followUp", "fabric",],
      ...(this.options.identity.sessionId ? { sessionId: this.options.identity.sessionId } : {}),
      startedAt: this.#startedAt,
      updatedAt: now,
      controlProtocol: "v1",
      local: this.options.hostId === (this.options.selfOwnerHostId ?? this.options.hostId),
      stale: false,
    };
  }

  sessions(now = Date.now()): FabricParticipantInfo[] {
    return this.list({ kinds: ["root"], scope: "project" }, now);
  }

  peers(now = Date.now()): FabricPeerInfo[] {
    return this.sessions(now)
      .filter((member) => member.id !== this.options.rootId)
      .flatMap((member) => {
        const peer = toPeer(member);
        return peer ? [peer] : [];
      });
  }

  root(main: FabricMainAgentInfo, interactive = true): FabricParticipantRecord {
    const role = participantRole();
    const project = main.cwd ? participantProject(main.cwd) : undefined;
    const repository = project ? repositoryOf(project) : void 0;
    return {
      format: 1,
      id: main.id,
      kind: "root",
      rootId: main.id,
      ownerHostId: this.options.hostId,
      ownerIdentityId: this.options.identity.id as string,
      name: "main",
      status: main.status !== "running" ? "idle" : "running",
      runner: "pi",
      transport: "host",
      capabilities: interactive ? ["steer", "followUp", "fabric"] : ["fabric"],
      interactive,
      ...(main.cwd ? { cwd: main.cwd } : {}),
      ...(project ? { project } : {}),
      ...(repository ? { repository } : {}),
      ...(role ? { role } : {}),
      ...(main.sessionId ? { sessionId: main.sessionId } : {}),
      ...(!main.model ? {} : { model: main.model }),
      ...(main.thinking ? { thinking: main.thinking } : {}),
      startedAt: main.startedAt === undefined ? this.#startedAt : main.startedAt,
      updatedAt: main.updatedAt,
      pendingMessages: main.pendingMessages,
      controlProtocol: "v1",
    };
  }

  // After a committed heartbeat only: a host that cannot write gains nothing from a sweep.
  #sweepDeadHosts(): void {
    const { reapDeadHosts: reap } = this.options;
    if (!this.options.enabled || reap === false || this.#closed || this.#quiescing) return;
    const now = Date.now();
    if (now - this.#deadHostSweepAt < (reap?.sweepMs ?? DEAD_HOST_SWEEP_MS)) return;
    this.#deadHostSweepAt = now;
    void reapDeadHostRecords(this.mesh, this.options.identity, {
      ownHostId: this.options.hostId,
      now,
      ...(reap?.deadAfterMs !== undefined ? { deadAfterMs: reap.deadAfterMs } : {}),
    }).catch(() => undefined);
  }

  async quiesce(reason?: string): Promise<void> {
    if (this.#quiescing || this.#closed) return;
    this.#quiescing = true;
    if (reason === "reload" && this.options.identity.kind === "main" && this.options.hostId === this.options.rootId) {
      this.#reloadUntil = MAIN_RELOAD_LEASE_MS + Date.now();
    }
    await this.#refreshing?.catch(() => undefined);
    await this.refresh();
    this.#reloadPublished = this.#reloadUntil !== undefined;
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#timer) clearInterval(this.#timer);
    this.#timer = undefined;
    if (this.#refreshTimer !== undefined) clearTimeout(this.#refreshTimer);
    this.#refreshTimer = undefined;
    this.#refreshScheduled = false;
    await this.#refreshing?.catch(() => undefined);
    if (!this.options.enabled) return;
    const own = (item: MeshStateEntry): boolean => {
      const member = decodeParticipant(item);
      return member !== undefined && ownedHere(member, this.options.hostId) &&
        !(this.#reloadPublished && member.kind === "root" && member.id === this.options.rootId);
    };
    await Promise.allSettled(readParticipantFiles(this.mesh.root, { maxAgeMs: 0 }).filter(own)
      .map((item) => removeParticipantFileIf(this.mesh, item.key, own)));
    const owned = this.mesh.listAll(PARTICIPANT_PREFIX).filter(own);
    await Promise.allSettled(owned.map((item) => this.mesh.delete({ key: item.key, ifVersion: item.version })));
    const legacySessionKey = this.#legacySessionKey();
    if (legacySessionKey) {
      const legacy = this.mesh.get(legacySessionKey);
      if (legacy?.updatedBy.id === this.options.identity.id) {
        await this.mesh.delete({ key: legacy.key, ifVersion: legacy.version }).catch(() => undefined);
      }
    }
    // A reload leaves only its root and fixed host lease; the next session_start replaces both.
    if (this.#reloadPublished) return;
    removeHostLease(this.mesh.root, this.options.hostId);
    const hostEntry = this.mesh.get(hashedKey(HOST_PREFIX, this.options.hostId));
    if (hostEntry && decodeHost(hostEntry)?.remoteHost === undefined) {
      await this.mesh.delete({ key: hostEntry.key, ifVersion: hostEntry.version }).catch(() => undefined);
    }
  }

  // Returns whether it wrote. A change-only refresh (full false) writes nothing when no
  // published record differs from the mesh.
  async #refresh(full: boolean): Promise<boolean> {
    const now = Date.now();
    const desired = new Map<string, FabricParticipantRecord>();
    for (const source of this.#sources) {
      for (const candidate of source()) {
        const { task: _task, text: _text, error: _error, ...operational } = candidate as
          FabricParticipantRecord & { task?: unknown; text?: unknown; error?: unknown };
        const rec: FabricParticipantRecord = {
          ...operational,
          format: 1,
          ownerHostId: this.options.hostId,
          ownerIdentityId: this.options.identity.id as string,
          // A root that is shutting down takes no new steer, and says why (example-repo#1113).
          ...(this.#quiescing
            ? this.#reloadUntil !== undefined && candidate.kind === "root" && candidate.id === this.options.rootId
              ? { reloadUntil: this.#reloadUntil, status: "reloading" }
              : { capabilities: [], status: "stopping" }
            : {}),
          controlProtocol: "v1",
        };
        desired.set(rec.id, rec);
      }
    }
    // Mint before the local cache swap so self() exposes the label too.
    await this.#ensurePeerLabels(desired);
    this.#localRecords.clear();
    for (const [id, rec] of desired) this.#localRecords.set(id, rec);
    if (!this.options.enabled) return true;

    const rootRec = [...desired.values()].find(
      (member) => member.kind === "root" && member.id === this.options.rootId,
    );
    // Every write of this heartbeat goes into ONE locked state write (example-repo#367):
    // each separate put rewrote the whole shared state file under the mesh lock.
    const ops: MeshBatchOperation[] = [];
    let changed = false;
    // Before the fleet owner's switch to files, the shared state stays the record every runtime
    // reads, and each committed record is also written to its file. Afterwards, records are written
    // only to their files, and this host removes its records from the shared state, and its
    // pre-directory session entry too: every runtime then reads the records (example-repo#2004).
    const filesOnly = participantFilesOnly(this.mesh.get(LIVENESS_POLICY_KEY)?.value);
    const legacySessionKey = this.#legacySessionKey();
    if (legacySessionKey && (this.#quiescing || filesOnly)) {
      const legacy = this.mesh.get(legacySessionKey);
      if (legacy?.updatedBy.id === this.options.identity.id) {
        ops.push({ kind: "delete", key: legacy.key, onConflict: "skip", ifVersion: legacy.version });
        changed = true;
      }
    } else if (rootRec && legacySessionKey && rootRec.cwd && rootRec.sessionId) {
      const legacyValue = {
      id: rootRec.id,
      name: rootRec.label ?? `Peer ${rootRec.sessionId.slice(0, 8)}`,
      ...(rootRec.label ? { label: rootRec.label } : {}),
      kind: "peer",
      status: rootRec.status === "running" ? "running" : "idle",
      runner: "pi",
      transport: "host",
      cwd: rootRec.cwd,
      sessionId: rootRec.sessionId,
      ...(rootRec.model ? { model: rootRec.model } : {}),
      ...(rootRec.thinking ? { thinking: rootRec.thinking } : {}),
      startedAt: rootRec.startedAt,
      updatedAt: now,
      pendingMessages: rootRec.pendingMessages === true,
      local: false,
      };
      const current = this.mesh.get(legacySessionKey)?.value;
      if (JSON.stringify({ ...(isRecord(current) ? current : {}), updatedAt: undefined }) !==
        JSON.stringify({ ...legacyValue, updatedAt: undefined })) changed = true;
      ops.push({ kind: "put", key: legacySessionKey, value: legacyValue });
    }

    const ownParticipant = (item: MeshStateEntry | undefined): FabricParticipantRecord | undefined => {
      const member = item && decodeParticipant(item);
      return member && ownedHere(member, this.options.hostId) ? member : undefined;
    };
    const stateEntries = this.mesh.listAll(PARTICIPANT_PREFIX);
    const stateByKey = new Map(stateEntries.map((item) => [item.key, item]));
    const fileEntries = readParticipantFiles(this.mesh.root);
    const filesByKey = new Map(fileEntries.map((item) => [item.key, item]));
    const current = stateEntries.flatMap((item) => {
      const member = ownParticipant(item);
      return member ? [{ entry: item, participant: member }] : [];
    });
    const existingById = new Map(current.map((item) => [item.participant.id, item]));
    const oldRoots = new Map(
      this.mesh
        .listAll(LEGACY_SESSION_PREFIX)
        .flatMap((item) => {
          const rootRec = legacyRootOf(item, this.options.rootId, now);
          return rootRec ? [[rootRec.id, rootRec] as const] : [];
        }),
    );
    const legacyActorOwners = new Map(
      this.mesh
        .listAll(LEGACY_ACTOR_PREFIX)
        .flatMap((item) => {
          const actorRec = legacyActorOf(item, oldRoots);
          return actorRec ? [[actorRec.id, actorRec.ownerIdentityId] as const] : [];
        }),
    );
    // A write needs a change beyond the timestamps that sources stamp on every read (Main's
    // info() sets updatedAt to now) and the activity counters, which are carried along at most every
    // ACTIVITY_REFRESH_MS.
    const withoutTime = (raw: unknown): string =>
      JSON.stringify({ ...(isRecord(raw) ? raw : {}), ...QUIET_FIELDS });
    const activityOf = (current: FabricParticipantRecord, rec: FabricParticipantRecord): boolean =>
      JSON.stringify({ ...current, updatedAt: undefined }) !== JSON.stringify({ ...rec, updatedAt: undefined });
    let activity = false;
    // Records whose files to write: now (files only), or once the shared state committed them.
    const fileWrites: FabricParticipantRecord[] = [];
    const activityWrites: FabricParticipantRecord[] = [];
    const statePuts: Map<string, FabricParticipantRecord> = new Map();
    for (const rec of desired.values()) {
      const key = hashedKey(PARTICIPANT_PREFIX, rec.id);
      const current = existingById.get(rec.id);
      const currentFile = ownParticipant(filesByKey.get(key));
      if (filesOnly
        ? currentFile && JSON.stringify(currentFile) === JSON.stringify(rec)
        : current && JSON.stringify(current.participant) === JSON.stringify(rec)) continue;
      const stateEntry = stateByKey.get(key) ?? (filesOnly ? undefined : this.mesh.get(key));
      // Before the switch the shared state arbitrates ownership (its compare-and-swap), so it
      // decides occupancy: a stale file of this host cannot hide a newer owner there, and never
      // skips the live-owner check below (security pass S1 on #142).
      const occupied = filesOnly ? laterOf(filesByKey.get(key), stateEntry) : stateEntry ?? filesByKey.get(key);
      const occupiedParticipant = occupied && decodeParticipant(occupied);
      const legacyOwner = rec.kind === "actor" ? legacyActorOwners.get(rec.id) : undefined;
      if (!occupiedParticipant && legacyOwner && legacyOwner !== this.options.identity.id) {
        continue;
      }
      // A live owner elsewhere keeps its key; a mirrored record can never outrank a local one.
      if (
        occupiedParticipant &&
        occupiedParticipant.remoteHost === undefined &&
        occupiedParticipant.ownerHostId !== this.options.hostId &&
        this.#ownerLive(occupiedParticipant)
      ) continue;
      if (filesOnly) {
        // A file write takes no mesh lock, so it does not count as a shared change.
        if (!currentFile || withoutTime(currentFile) !== withoutTime(rec)) fileWrites.push(rec);
        else if (activityOf(currentFile, rec)) activityWrites.push(rec);
        continue;
      }
      if (!current || withoutTime(current.participant) !== withoutTime(rec)) changed = true;
      else activity ||= activityOf(current.participant, rec);
      statePuts.set(key, rec);
      ops.push({
        kind: "put",
        key,
        value: rec,
        ...(stateEntry ? { ifVersion: stateEntry.version } : {}),
        // Another host took the key in the meantime: leave it. Any other conflict fails the
        // whole heartbeat (nothing written) so the next one retries.
        onConflict: (latest) => {
          const latestParticipant = latest && decodeParticipant(latest);
          return latestParticipant && !ownedHere(latestParticipant, this.options.hostId) ? "skip" : "abort";
        },
      });
    }
    for (const item of fileEntries) {
      const member = ownParticipant(item);
      if (member && !desired.has(member.id)) {
        await removeParticipantFileIf(this.mesh, item.key, (current) => ownParticipant(current) !== undefined);
      }
    }
    for (const { entry: item, participant: member } of current) {
      if (!filesOnly && desired.has(member.id)) continue;
      changed = true;
      ops.push({ kind: "delete", key: item.key, ifVersion: item.version, onConflict: "skip" });
    }
    if (filesOnly) {
      if (activityWrites.length > 0 && now - this.#recordsWrittenAt >= ACTIVITY_REFRESH_MS) {
        fileWrites.push(...activityWrites);
        this.#recordsWrittenAt = now;
      }
      // This host's file lease goes first: a contender that sees a file of ours finds its owner
      // live, even before our first shared host record (review round 2 F1 on #142).
      if (fileWrites.length > 0 && !this.#quiescing) this.#renewFileLease();
      // Written before the state removals below commit, so a reader always finds each record.
      for (const rec of fileWrites) {
        // Under the key's lock, the file as it is now: absent, ours, or its owner gone by a fresh
        // (uncached) read of that owner's liveness. A live owner keeps it (review F1 on #142).
        // The shared state's entry for the key counts too: a runtime that writes only the state may
        // hold it (review round 4 on #142).
        await this.#writeFile(rec, (current) => {
          const taken = (item: MeshStateEntry | undefined): boolean => {
            if (!item || ownParticipant(item) !== undefined) return false;
            const holder = decodeParticipant(item);
            return holder !== undefined && holder.remoteHost === undefined && this.#ownerLive(holder);
          };
          return !taken(current) && !taken(this.mesh.get(hashedKey(PARTICIPANT_PREFIX, rec.id), { fresh: true }));
        });
      }
    }
    if (!filesOnly) {
      // A copy that failed (or was never made) is made again: each of this host's committed
      // records whose file does not hold that commit (security pass S1 on #142).
      for (const { entry: item } of current) {
        if (statePuts.has(item.key) || !desired.has(decodeParticipant(item)!.id)) continue;
        if (filesByKey.get(item.key)?.version !== item.version) await this.#copyCommitted(item.key, item.version);
      }
    }
    if (activity && now - this.#recordsWrittenAt >= ACTIVITY_REFRESH_MS) changed = true;
    if (!full && !changed) return false;                       // nothing to publish
    // The file lease is renewed first and on every heartbeat, without the mesh lock
    // (example-repo#816). Under the fleet owner's policy, a renewal that changes nothing writes
    // only the file, plus the shared host record every STATE_LEASE_RENEW_MS.
    if (!this.#quiescing || this.#reloadUntil !== undefined) {
      const leaseAt = this.#renewFileLease();
      if (!changed && fileLeasesOnly(this.mesh.get(LIVENESS_POLICY_KEY)?.value)) {
        const own = this.mesh.get(hashedKey(HOST_PREFIX, this.options.hostId));
        const hostRow = own && decodeHost(own);
        if (
          hostRow &&
          hostRow.rootId === this.options.rootId &&
          hostRow.identity.id === this.options.identity.id &&
          hostRow.startedAt === this.#startedAt &&
          leaseAt - hostRow.updatedAt < STATE_LEASE_RENEW_MS
        ) {
          // The file shows only that this host is alive. A committed heartbeat also certifies
          // that the shared state is writable (confirmedAt; peer-settle relies on it, #24), so
          // take the lock once without a write: a stalled mesh still stops confirmation.
          await this.mesh.confirmWritable();
          return true;
        }
      }
    }

    // Stamp this host's lease at commit time, under the lock: a refresh that
    // outruns its own lease must never publish an already-expired lease, which
    // would make peers — and this host's own list() — read the records it just
    // wrote as stale.
    ops.push({
      kind: "put",
      key: hashedKey(HOST_PREFIX, this.options.hostId),
      value: (leaseAt: number): FabricHostRecord => ({
        format: 1,
        id: this.options.hostId,
        rootId: this.options.rootId,
        identity: this.options.identity,
        startedAt: this.#startedAt,
        updatedAt: leaseAt,
        expiresAt: this.#reloadUntil ?? this.#leaseMs + leaseAt,
      }),
    });
    const results = await this.mesh.writeBatch({ identity: this.options.identity, ops });
    if (!filesOnly) this.#recordsWrittenAt = Date.now();
    // Each record committed to the shared state is copied to its file as well, for runtimes that read files.
    for (const result of results) {
      if (result.applied && statePuts.has(result.key)) await this.#copyCommitted(result.key, result.version);
    }
    return true;
  }

  // The copy is the committed state entry itself, with its own version and commit time, and only
  // while the state still holds exactly that write and it is this host's: a copy that is delayed past a
  // newer owner's state write is dropped and never looks newer than it (review round 4 and
  // security pass S1 on #142). A failed copy is redone by a later refresh.
  async #copyCommitted(key: string, version: number): Promise<void> {
    await writeParticipantFileIf(this.mesh, key, () => {
      const wrote = this.mesh.get(key, { fresh: true });
      const member = wrote && decodeParticipant(wrote);
      return wrote?.version === version && member && ownedHere(member, this.options.hostId)
        ? wrote : undefined;
    }).catch(() => undefined);
  }

  #renewFileLease(): number {
    const leaseAt = Date.now();
    writeHostLease(this.mesh.root, {
      id: this.options.hostId,
      rootId: this.options.rootId,
      identityId: this.options.identity.id,
      updatedAt: leaseAt,
      expiresAt: this.#reloadUntil ?? leaseAt + this.#leaseMs,
    });
    return leaseAt;
  }

  // Whether a participant's owner host is live now, by a fresh read: its shared host record (not
  // the store's read cache) plus its file lease, or, before its first shared record, its file lease
  // alone, which a host writes before any participant file (review round 2 F1 on #142).
  #ownerLive(member: FabricParticipantRecord, now = Date.now()): boolean {
    const lease = readHostLease(this.mesh.root, member.ownerHostId);
    const item = this.mesh.get(hashedKey(HOST_PREFIX, member.ownerHostId), { fresh: true });
    const hostRow = item ? decodeHost(item) : undefined;
    if (hostRow) {
      return hostRow.identity.id === member.ownerIdentityId &&
        hostLeaseExpiry(lease ? new Map([[hostRow.id, lease]]) : new Map(), hostRow) >= now;
    }
    return lease !== undefined && lease.identityId === member.ownerIdentityId &&
      lease.rootId === member.rootId && lease.expiresAt >= now;
  }

  // A files-only write, decided under the key's lock: stamped now, the time of that decision.
  #writeFile(
    rec: FabricParticipantRecord,
    allowed: (current: MeshStateEntry | undefined) => boolean,
  ): Promise<boolean> {
    const key = hashedKey(PARTICIPANT_PREFIX, rec.id);
    return writeParticipantFileIf(this.mesh, key, (current) => allowed(current) ? {
      key,
      value: rec,
      version: (current?.version ?? 0) + 1,
      updatedAt: Date.now(),
      updatedBy: this.options.identity,
    } : undefined);
  }

  /**
   * Mint missing labels for this host's root participants. Labels persist in
   * the peer's own participant record, so that every session computes the same
   * label and retired numbers are never reused even if a peer record dies.
   */
  async #ensurePeerLabels(desired: ReadonlyMap<string, FabricParticipantRecord>): Promise<void> {
    if (!this.options.enabled) return;
    for (const rec of desired.values()) {
      if (rec.kind !== "root" || rec.id !== this.options.rootId || rec.label) continue;
      const published = this.#localRecords.get(rec.id)?.label;
      if (published) {
        rec.label = published;
        continue;
      }
      const existingEntry = this.#participantEntry(hashedKey(PARTICIPANT_PREFIX, rec.id));
      const current = existingEntry ? decodeParticipant(existingEntry) : undefined;
      // Only this mesh's own record keeps a label: a mirror at the key never names a local root.
      if (current?.label && current.remoteHost === undefined) {
        rec.label = current.label;
        continue;
      }
      const seq = await this.#claimPeerSeq();
      if (seq !== undefined) rec.label = `${peerLabelPrefix(rec.cwd)}-${seq}`;
    }
  }

  /** CAS-claim the next project-wide peer sequence number. ifVersion 0 creates. */
  async #claimPeerSeq(): Promise<undefined | number> {
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const item = this.mesh.get(PEER_SEQ_KEY);
      const current =
        item && isRecord(item.value) &&
        typeof item.value.next === "number" &&
        Number.isInteger(item.value.next) &&
        item.value.next >= 1
          ? item.value.next
          : 0;
      try {
        await this.mesh.put({
          key: PEER_SEQ_KEY,
          value: { format: 1, next: current + 1 },
          identity: this.options.identity,
          ifVersion: item?.version ?? 0,
        });
        return current + 1;
      } catch (error) {
        // Only lost CAS races are retried; offline/auth failures propagate.
        if (!/compare-and-swap/.test(error instanceof Error ? error.message : String(error))) {
          throw error;
        }
      }
    }
    return undefined;
  }

  // Participant entries from their files and the shared state, the later of each key's two.
  #participantEntries(mode: { fresh?: boolean } = {}): MeshStateEntry[] {
    return this.#mergedEntries(mode).entries;
  }

  #mergedEntries(mode: { fresh?: boolean } = {}): ReturnType<typeof mergeEntries> {
    return mergeEntries(this.#participantFiles(mode), this.mesh.listAll(PARTICIPANT_PREFIX, mode));
  }

  #participantFiles(mode: { fresh?: boolean }): readonly MeshStateEntry[] {
    return readParticipantFiles(this.mesh.root, { maxAgeMs: mode.fresh ? 0 : this.mesh.readCacheMs });
  }

  #participantsOf(entries: readonly MeshStateEntry[]): FabricParticipantRecord[] {
    return entries.flatMap((item) => {
      const member = decodeParticipant(item);
      if (!member) this.#reportMalformedMirror(item);
      return member ?? [];
    });
  }

  #participantEntry(key: string, mode: { fresh?: boolean } = {}): MeshStateEntry | undefined {
    return laterOf(readParticipantFile(this.mesh.root, key), this.mesh.get(key, mode));
  }

  #legacySessionKey(): string | undefined {
    if (this.options.identity.kind !== "main") return undefined;
    return "sessions/" + (this.options.identity.sessionId ?? this.options.identity.id);
  }
}
