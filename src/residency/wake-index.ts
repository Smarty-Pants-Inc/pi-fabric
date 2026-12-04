import fs from "node:fs";
import { lstatIdentitySync, fstatIdentitySync, type IdentityStats } from "../core/file-identity.js";
import path from "node:path";
import { writeFileAtomic, syncPathNamespace } from "../core/atomic-write.js";
import type { MeshEvent } from "../mesh/event-log.js";
import type { ResidentHostConfig, ResidentHostOwner } from "./protocol.js";
import { residentProcessAlive } from "./process-identity.js";
import type { ResidentWakeRoutes } from "./wake.js";

export interface WakeDelivery { id: string; sequence?: number; deferredAt?: number }
export interface WakeSubscription { from?: string; to?: string; events?: string[] }
export const readWakeJson = <T>(file: string): T | undefined => {
  let fd: number | undefined;
  try {
    fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || (process.getuid && stat.uid !== process.getuid())) return undefined;
    return JSON.parse(fs.readFileSync(fd, "utf8")) as T;
  } catch { return undefined; }
  finally { if (fd !== undefined) fs.closeSync(fd); }
};
export const residentOwnerLive = (root: string): boolean => {
  const owner = readWakeJson<ResidentHostOwner>(path.join(root, "owner.json"));
  return !!owner && residentProcessAlive(owner.pid, owner.processStartTime);
};
export const residentOwnerSleeping = (root: string): boolean => {
  const owner = readWakeJson<ResidentHostOwner>(path.join(root, "owner.json"));
  const sleeping = readWakeJson<{ token?: string }>(path.join(root, "sleeping.json"));
  return !!owner && owner.token === sleeping?.token;
};
export const residentDirectories = (meshRoot: string): string[] => {
  const directory = path.join(meshRoot, "residency");
  try { return fs.readdirSync(directory, { withFileTypes: true }).filter(entry => entry.isDirectory())
    .map(entry => path.join(directory, entry.name)); }
  // Only a missing directory is empty; EACCES/EIO must fail the commit, never skip its wake record.
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return []; throw error; }
};
/** JSON semantics (including omitted undefined fields), with recursively sorted object keys. */
export const canonicalResidentWakeConfig = (value: unknown): string => {
  const sort = (json: unknown): unknown => Array.isArray(json) ? json.map(sort) :
    json !== null && typeof json === "object" ? Object.fromEntries(Object.entries(json)
      .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([key, field]) => [key, sort(field)])) : json;
  return JSON.stringify(sort(JSON.parse(JSON.stringify(value))));
};
export const residentWakeConfigMatches = (saved: unknown, expected: unknown): boolean => {
  if (!saved || typeof saved !== "object" || Array.isArray(saved) ||
      !expected || typeof expected !== "object" || Array.isArray(expected)) return false;
  try { return canonicalResidentWakeConfig(saved) === canonicalResidentWakeConfig(expected); }
  catch { return false; }
};

/** A restart config is never repaired or partially accepted by a delivery-owned wake. */
export class ResidentWakeConfigMismatch extends Error {
  readonly code = "RESIDENT_WAKE_CONFIG_MISMATCH";
  constructor(readonly root: string) {
    super(`Resident wake config differs from the retained restart snapshot or is unreadable: ${root}`);
    this.name = "ResidentWakeConfigMismatch";
  }
}

/** Retain delivery indexing even on config refusal; this snapshot cannot start a process. */
export const retainedRoutesAt = (root: string): ResidentWakeRoutes | undefined => {
  const routes = readWakeJson<ResidentWakeRoutes>(path.join(root, "wake-routes.json"));
  if (routes?.format !== 1 || !Array.isArray(routes.actors) || typeof routes.configJson !== "string") return undefined;
  try {
    const config = JSON.parse(routes.configJson) as ResidentHostConfig;
    if (routes.rootId !== config?.rootId || typeof config.residencyRoot !== "string" ||
        path.resolve(config.residencyRoot) !== path.resolve(root) ||
        canonicalResidentWakeConfig(config) !== routes.configJson) return undefined;
    return routes;
  } catch { return undefined; }
};
export const routesAt = (root: string): ResidentWakeRoutes | undefined => {
  const routes = retainedRoutesAt(root);
  const config = readWakeJson<ResidentHostConfig>(path.join(root, "config.json"));
  // Every field, including future authority-bearing fields, is part of admission.
  if (!routes || !residentWakeConfigMatches(config, JSON.parse(routes.configJson))) return undefined;
  return routes;
};

/** Re-read persisted config and the host's exact snapshot at each actual wake start. */
export const assertResidentWakeConfig = (root: string, launchConfig?: ResidentHostConfig): ResidentHostConfig => {
  const routes = retainedRoutesAt(root);
  const retained = routes ? JSON.parse(routes.configJson) as ResidentHostConfig : undefined;
  const config = readWakeJson<ResidentHostConfig>(path.join(root, "config.json"));
  if (!retained || !residentWakeConfigMatches(config, retained) ||
      (launchConfig !== undefined && !residentWakeConfigMatches(config, launchConfig)))
    throw new ResidentWakeConfigMismatch(root);
  return retained;
};
export const residentDeliveryMatches = (routes: ResidentWakeRoutes, event: MeshEvent, lifecycle: readonly WakeSubscription[]): boolean => {
  const command = event.topic === "fabric.control.command" ? event.data as { targetId?: string } | undefined : undefined;
  const source = event.topic === "fabric.participant.lifecycle" ? event.data as { source?: { id?: string }; event?: string } | undefined : undefined;
  return routes.actors.some(actor =>
    (command ? command.targetId === actor.id && event.to === routes.hostId :
      (event.to === actor.id || event.to === actor.name || actor.topics.includes(event.topic)) &&
      (event.from.id !== actor.id || event.to === actor.id || event.to === actor.name)) ||
    (source && lifecycle.some(subscription => subscription.to === actor.id && subscription.from === source.source?.id &&
      typeof source.event === "string" && subscription.events?.includes(source.event))));
};

// This is a nudge index, not a second inbox: one high-watermark per resident root.
// Actor cursors still drain the original archived deliveries FIFO/exactly once.
// Appends and acknowledgements take the SAME mesh lock as archival publication.
// Bounded checkpoint compaction preserves every outstanding watermark, never scans history.
export const RESIDENT_WAKE_INDEX_MAX_BYTES = 128 * 1024;
export const RESIDENT_WAKE_INDEX_MAX_ROOTS = 128;
export const residentWakeIndexPath = (meshRoot: string): string => path.join(meshRoot, "wake-unacknowledged.jsonl");
type Record = { format: 1; root: string; delivery: WakeDelivery; op: "pending" | "ack" };
type WakeRouteStamp = { dev: bigint; ino: bigint; size: bigint; mtimeNs: bigint; ctimeNs: bigint };
type WakeRouteCacheEntry = { stamp: WakeRouteStamp; cwd: string; routes: ResidentWakeRoutes };
const sameWakeRouteStamp = (left: WakeRouteStamp, right: WakeRouteStamp): boolean =>
  left.dev === right.dev && left.ino === right.ino && left.size === right.size && left.mtimeNs === right.mtimeNs && left.ctimeNs === right.ctimeNs;
const wakeRouteStamp = (file: string): WakeRouteStamp | undefined => {
  try {
    const stat = fs.lstatSync(file, { bigint: true });
    const uid = process.getuid?.();
    if (!stat.isFile() || [stat.dev, stat.ino, stat.size, stat.mtimeNs, stat.ctimeNs].some(value => typeof value !== "bigint") ||
        (uid !== undefined && (typeof stat.uid !== "bigint" || stat.uid !== BigInt(uid)))) return undefined;
    return { dev: stat.dev, ino: stat.ino, size: stat.size, mtimeNs: stat.mtimeNs, ctimeNs: stat.ctimeNs };
  } catch { return undefined; }
};
const wakeRouteWasJustWritten = (stamp: WakeRouteStamp): boolean => {
  const cutoff = BigInt(Date.now() - 10) * 1_000_000n;
  return stamp.mtimeNs >= cutoff || stamp.ctimeNs >= cutoff;
};
const wakeRoutesForAppend = (root: string, cache?: Map<string, unknown>): ResidentWakeRoutes | undefined => {
  if (!cache) return retainedRoutesAt(root);
  const file = path.join(root, "wake-routes.json");
  const stamp = wakeRouteStamp(file);
  const cacheableBeforeRead = stamp !== undefined && !wakeRouteWasJustWritten(stamp);
  const entry = cache.get(root) as WakeRouteCacheEntry | undefined;
  if (cacheableBeforeRead && entry && entry.cwd === process.cwd() && sameWakeRouteStamp(entry.stamp, stamp))
    return entry.routes;
  cache.delete(root);
  const routes = retainedRoutesAt(root);
  const postStamp = wakeRouteStamp(file);
  if (stamp && postStamp && routes && sameWakeRouteStamp(stamp, postStamp) &&
      cacheableBeforeRead && !wakeRouteWasJustWritten(postStamp))
    cache.set(root, { stamp: postStamp, cwd: process.cwd(), routes });
  return routes;
};
const covers = (ack: WakeDelivery, pending: WakeDelivery): boolean => ack.id === pending.id ||
  (ack.sequence !== undefined && pending.sequence !== undefined && ack.sequence >= pending.sequence);

class WakeIndex {
  readonly pending = new Map<string, WakeDelivery>();
  #stamp = "";
  constructor(readonly file: string, readonly meshRoot: string) {}
  refresh(): void {
    let stat: IdentityStats;
    try { stat = lstatIdentitySync(this.file); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      this.pending.clear(); this.#stamp = ""; return;
    }
    if (!stat.isFile() || (process.getuid && stat.uid !== process.getuid()) || stat.size > RESIDENT_WAKE_INDEX_MAX_BYTES)
      throw new Error("Resident wake index is unsafe or exceeds its bounded read");
    const stamp = `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeMs}:${stat.ctimeMs}`;
    if (stamp === this.#stamp) return;
    const fd = fs.openSync(this.file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
    let text: string;
    try {
      const opened = fstatIdentitySync(fd);
      if (!opened.isFile() || opened.ino !== stat.ino || opened.dev !== stat.dev ||
          opened.size > RESIDENT_WAKE_INDEX_MAX_BYTES || (process.getuid && opened.uid !== process.getuid()))
        throw new Error("Resident wake index changed during bounded read");
      text = fs.readFileSync(fd, "utf8");
    } finally { fs.closeSync(fd); }
    this.pending.clear();
    for (const line of text.split("\n")) {
      if (!line) continue;
      const record = JSON.parse(line) as Record;
      if (record.format !== 1 || !["pending", "ack"].includes(record.op) || typeof record.root !== "string" ||
          path.dirname(record.root) !== path.join(this.meshRoot, "residency") ||
          typeof record.delivery?.id !== "string" ||
          (record.delivery.sequence !== undefined && !Number.isSafeInteger(record.delivery.sequence)))
        throw new Error("Invalid resident wake index record");
      if (record.op === "pending") this.pending.set(record.root, record.delivery);
      else {
        const pending = this.pending.get(record.root);
        if (pending && covers(record.delivery, pending)) this.pending.delete(record.root);
      }
      if (this.pending.size > RESIDENT_WAKE_INDEX_MAX_ROOTS) throw new Error("Resident wake index root bound exceeded");
    }
    this.#stamp = stamp;
  }
  append(record: Record): void {
    this.refresh();
    if (record.op === "pending" && !this.pending.has(record.root) && this.pending.size >= RESIDENT_WAKE_INDEX_MAX_ROOTS)
      throw new Error("Resident wake index root bound exceeded");
    const line = JSON.stringify(record) + "\n";
    if (Buffer.byteLength(line) > 1024) throw new Error("Resident wake index record bound exceeded");
    const size = this.#stamp ? fs.statSync(this.file).size : 0;
    if (size + Buffer.byteLength(line) > RESIDENT_WAKE_INDEX_MAX_BYTES) {
      const checkpoint = [...this.pending].map(([root, delivery]) => JSON.stringify({ format: 1, op: "pending", root, delivery }) + "\n").join("");
      if (Buffer.byteLength(checkpoint + line) > RESIDENT_WAKE_INDEX_MAX_BYTES) throw new Error("Resident wake index checkpoint bound exceeded");
      writeFileAtomic(this.file, checkpoint, { durable: true });
    }
    const fd = fs.openSync(this.file, fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_APPEND | fs.constants.O_NOFOLLOW, 0o600);
    try { fs.writeFileSync(fd, line); fs.fsyncSync(fd); syncPathNamespace(this.file, fs.fstatSync(fd)); }
    finally { fs.closeSync(fd); }
    // Keep the same cache path for writers and readers, including other publishers.
    this.#stamp = ""; this.refresh();
  }
}
const indexes = new Map<string, WakeIndex>();
const indexAt = (meshRoot: string): WakeIndex => {
  let index = indexes.get(meshRoot);
  if (!index) {
    if (indexes.size >= 32) indexes.delete(indexes.keys().next().value!);
    index = new WakeIndex(residentWakeIndexPath(meshRoot), meshRoot); indexes.set(meshRoot, index);
  }
  index.refresh(); return index;
};

// Exceptional overflow is a mesh-owned nudge per root, not an unbounded journal or inbox.
// Normal dormancy admission reserves capacity; these files cover old/racing forced sleepers.
const overflowPath = (meshRoot: string, root: string): string =>
  path.join(meshRoot, "wake-overflow", `${path.basename(root)}.json`);
const readOverflow = (meshRoot: string, name: string): WakeDelivery | undefined => {
  let fd: number | undefined;
  try {
    fd = fs.openSync(path.join(meshRoot, "wake-overflow", name), fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || stat.size > 1024 || (process.getuid && stat.uid !== process.getuid()))
      throw new Error("Resident wake overflow exceeds its bounded read or is unsafe");
    // Read at most the admitted size even if another writer grows the open inode.
    const bytes = Buffer.alloc(stat.size);
    if (fs.readSync(fd, bytes, 0, bytes.length, 0) !== bytes.length)
      throw new Error("Resident wake overflow changed during bounded read");
    const record = JSON.parse(bytes.toString("utf8")) as Record;
    if (record.format !== 1 || record.op !== "pending" || typeof record.root !== "string" ||
        path.dirname(record.root) !== path.join(meshRoot, "residency") || `${path.basename(record.root)}.json` !== name ||
        typeof record.delivery?.id !== "string" ||
        (record.delivery.sequence !== undefined && !Number.isSafeInteger(record.delivery.sequence)) ||
        (record.delivery.deferredAt !== undefined && !Number.isSafeInteger(record.delivery.deferredAt)))
      throw new Error("Invalid resident wake overflow record");
    return record.delivery;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined; // racing acknowledgement
    throw error;
  } finally { if (fd !== undefined) fs.closeSync(fd); }
};

export const RESIDENT_WAKE_RECOVERY_MAX_ENTRIES = 256;
export const RESIDENT_WAKE_RECOVERY_MAX_BYTES = 4 * 1024 * 1024;
export interface ResidentWakeRecoveryBatch {
  pending: Map<string, WakeDelivery>;
  entries: number;
  /** Conservative byte budget: journal bound plus 1 KiB per overflow read. */
  bytes: number;
}

/** A single streaming pass. Neither listing nor reading grows with directory size.
 * Closing early leaves every unread/unacknowledged record durable for a later recovery. */
export class ResidentWakeRecoveryReader {
  readonly #journal: Iterator<[string, WakeDelivery]>;
  #directory: fs.Dir | undefined;
  #journalDone = false;
  #first = true;
  done = false;
  constructor(readonly meshRoot: string) {
    this.#journal = new Map(indexAt(meshRoot).pending).entries();
    try { this.#directory = fs.opendirSync(path.join(meshRoot, "wake-overflow"), { bufferSize: 1 }); }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  }
  next(maxEntries = RESIDENT_WAKE_RECOVERY_MAX_ENTRIES): ResidentWakeRecoveryBatch {
    const batch: ResidentWakeRecoveryBatch = { pending: new Map(), entries: 0,
      bytes: this.#first ? RESIDENT_WAKE_INDEX_MAX_BYTES : 0 };
    this.#first = false;
    while (!this.done && batch.entries < Math.min(maxEntries, RESIDENT_WAKE_RECOVERY_MAX_ENTRIES) &&
        batch.bytes + 1024 <= RESIDENT_WAKE_RECOVERY_MAX_BYTES) {
      if (!this.#journalDone) {
        const record = this.#journal.next();
        if (!record.done) { batch.pending.set(...record.value); batch.entries++; continue; }
        this.#journalDone = true;
      }
      const entry = this.#directory?.readSync();
      if (!entry) { this.close(); break; }
      batch.entries++; // Count temporary/non-JSON entries too: listing itself is bounded.
      if (!entry.name.endsWith(".json")) continue;
      batch.bytes += 1024;
      const delivery = readOverflow(this.meshRoot, entry.name);
      if (delivery) batch.pending.set(path.join(this.meshRoot, "residency", entry.name.slice(0, -5)), delivery);
    }
    return batch;
  }
  close(): void {
    this.done = true;
    this.#directory?.closeSync();
    this.#directory = undefined;
  }
}

/** Synchronous, under the publication lock, BEFORE any live append or wake attempt. */
export function indexResidentDeliveries(meshRoot: string, event: MeshEvent, lifecycle: readonly WakeSubscription[],
  routeCache?: Map<string, unknown>): void {
  const directories = residentDirectories(meshRoot);
  if (routeCache) {
    const liveRoots = new Set(directories);
    for (const root of routeCache.keys()) if (!liveRoots.has(root)) routeCache.delete(root);
  }
  const roots = directories.filter(root => {
    const routes = wakeRoutesForAppend(root, routeCache);
    return routes && (!residentOwnerLive(root) || residentOwnerSleeping(root)) &&
      residentDeliveryMatches(routes, event, lifecycle);
  });
  const index = indexAt(meshRoot);
  // Compute the entire matching set and remaining journal capacity before writing anything.
  let available = RESIDENT_WAKE_INDEX_MAX_ROOTS - index.pending.size;
  const records = roots.map(root => ({ format: 1 as const, op: "pending" as const, root,
    delivery: { id: event.id, sequence: event.sequence } }));
  for (const record of records) {
    const overflow = readOverflow(meshRoot, `${path.basename(record.root)}.json`);
    const prior = index.pending.get(record.root) ?? overflow;
    if (prior && covers(prior, event)) continue;
    if (index.pending.has(record.root) || (!overflow && available > 0)) {
      if (!index.pending.has(record.root)) available--;
      index.append(record);
    } else {
      // Retain the first deferral fence when a later matching delivery advances the watermark.
      const text = JSON.stringify({ ...record, delivery: { ...record.delivery,
        deferredAt: overflow?.deferredAt ?? event.sequence } });
      if (Buffer.byteLength(text) > 1024) throw new Error("Resident wake overflow record bound exceeded");
      writeFileAtomic(overflowPath(meshRoot, record.root), text, { durable: true });
    }
  }
}

/** Maintenance consumes one bounded page per sweep; retained readers carry the next-page cursor. */
export const RESIDENT_WAKE_RETRY_SCAN_MAX_PAGES = 1;
export const RESIDENT_WAKE_RETRY_SCAN_PAGE_ENTRIES = RESIDENT_WAKE_INDEX_MAX_ROOTS;
class ResidentWakeRetryCursor {
  readonly pending: ResidentWakeRecoveryReader;
  directory: fs.Dir | undefined;
  done = false;
  constructor(readonly meshRoot: string) { this.pending = new ResidentWakeRecoveryReader(meshRoot); }
  next(): string[] {
    if (!this.pending.done) {
      const batch = this.pending.next(RESIDENT_WAKE_RETRY_SCAN_PAGE_ENTRIES);
      if (batch.entries || !this.pending.done) return [...batch.pending.keys()];
    }
    // Receipt-only roots share the same streaming bound; never list/read all
    // failure receipts to discover this sweep's candidates.
    if (!this.directory) {
      try { this.directory = fs.opendirSync(path.join(this.meshRoot, "residency"), { bufferSize: 1 }); }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
    }
    const roots: string[] = [];
    for (let entries = 0; entries < RESIDENT_WAKE_RETRY_SCAN_PAGE_ENTRIES; entries++) {
      const entry = this.directory?.readSync();
      if (!entry) { this.close(); break; }
      if (entry.isDirectory()) roots.push(path.join(this.meshRoot, "residency", entry.name));
    }
    return roots;
  }
  close(): void {
    this.done = true;
    this.pending.close();
    this.directory?.closeSync();
    this.directory = undefined;
  }
}
const retryCursors = new Map<string, ResidentWakeRetryCursor>();
/** Release native directory custody when a mesh closes or its page cursor finishes. */
export function closeResidentWakeRetryCursor(meshRoot: string): void {
  const key = path.resolve(meshRoot);
  retryCursors.get(key)?.close();
  retryCursors.delete(key);
}
/** Caller holds mesh custody. Both payload reads AND directory iteration are page-bounded. */
export function residentWakeRetryCandidates(meshRoot: string): string[] {
  const key = path.resolve(meshRoot);
  let cursor = retryCursors.get(key);
  if (!cursor) {
    // An unfinished cursor belongs to its open mesh. Evicting it restarts at
    // page one and starves later pages when more meshes alternate maintenance.
    // Exhaustion/error and MeshStore.closeState release its native handles.
    cursor = new ResidentWakeRetryCursor(meshRoot);
    retryCursors.set(key, cursor);
  }
  const roots = new Set<string>();
  try {
    for (let page = 0; page < RESIDENT_WAKE_RETRY_SCAN_MAX_PAGES && !cursor.done; page++)
      for (const root of cursor.next()) roots.add(root);
    return [...roots];
  } catch (error) { closeResidentWakeRetryCursor(meshRoot); throw error; }
  finally { if (cursor.done) closeResidentWakeRetryCursor(meshRoot); }
}

/** One root only, under mesh custody: the bounded journal plus that root's keyed overflow record. */
export function residentUnacknowledgedDelivery(meshRoot: string, root: string): WakeDelivery | undefined {
  if (path.dirname(root) !== path.join(meshRoot, "residency")) throw new Error("Invalid resident wake root");
  const pending = indexAt(meshRoot).pending.get(root);
  return readOverflow(meshRoot, `${path.basename(root)}.json`) ?? pending;
}

export function residentUnacknowledgedDeliveries(meshRoot: string): Map<string, WakeDelivery> {
  // Explicit inspection/admission snapshot, never used by startup or publication dispatch.
  const reader = new ResidentWakeRecoveryReader(meshRoot);
  const pending = new Map<string, WakeDelivery>();
  try {
    while (!reader.done) for (const [root, delivery] of reader.next().pending) pending.set(root, delivery);
    return pending;
  } finally { reader.close(); }
}

/** Caller holds the mesh lock; sleeping.json reserves the slot before releasing the owner. */
export function residentWakeCapacityAvailable(meshRoot: string, root: string): boolean {
  const reserved = new Set(residentUnacknowledgedDeliveries(meshRoot).keys());
  // Count sleepers even BEFORE their first delivery: pending watermarks alone cannot
  // prevent a single future event from matching more than 128 dormant roots.
  for (const directory of residentDirectories(meshRoot)) {
    if (retainedRoutesAt(directory)?.actors.length && (!residentOwnerLive(directory) || residentOwnerSleeping(directory)))
      reserved.add(directory);
  }
  reserved.delete(root); // An already-reserved root does not consume a second slot.
  return reserved.size < RESIDENT_WAKE_INDEX_MAX_ROOTS;
}

/** Caller holds the mesh publication lock. Only durable request/receipt success may acknowledge. */
export function acknowledgeResidentDelivery(meshRoot: string, root: string, delivery: WakeDelivery): void {
  const index = indexAt(meshRoot);
  const pending = index.pending.get(root);
  if (pending && covers(delivery, pending)) index.append({ format: 1, op: "ack", root, delivery });
  const overflow = readOverflow(meshRoot, `${path.basename(root)}.json`);
  if (overflow && covers(delivery, overflow)) {
    const file = overflowPath(meshRoot, root);
    fs.unlinkSync(file);
    syncPathNamespace(path.dirname(file));
  }
}
