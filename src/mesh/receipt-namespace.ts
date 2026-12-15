import fs from "node:fs";
import path from "node:path";
import { isNamespaceRace, namespaceBarrierAvailable, namespaceIdentitySnapshot, namespaceKey, syncDirectoryChain, syncPathNamespace } from "../core/atomic-write.js";

/**
 * A checked preparation of the `event-receipts` namespace, made BEFORE `.lock` (fv2-coldpub C).
 * The complete reopenable namespace (every ancestor and symlink parent through the root) was
 * fsynced while `key` named it, so its entries are durable while the key still matches. It is
 * NOT a file or leaf receipt: every installed or unlinked receipt file still owes a fresh file
 * fsync and a fresh leaf-directory fsync. A mismatched key (recreated or retargeted directory,
 * replaced ancestor, changed symlink) uses the complete existing barrier instead.
 * Same-boot invariant: cooperating mesh writers never remove or relocate `event-receipts`,
 * the mesh root, or its ancestors; they only create, replace or unlink receipt files in it.
 */
export interface ReceiptNamespace { directory: string; key: string }

/** Idempotent. Fails closed (throws) on an I/O failure, so no append follows a failed preparation.
 * A namespace race or an unsupported platform yields no preparation: the full barrier applies. */
export const prepareReceiptNamespace = (directory: string): ReceiptNamespace | undefined => {
  if (!namespaceBarrierAvailable()) return undefined;
  fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
  try {
    const key = namespaceKey(directory);
    syncPathNamespace(directory);
    return namespaceKey(directory) === key ? { directory, key } : undefined;
  } catch (error) { if (isNamespaceRace(error)) return undefined; throw error; }
};

const unchanged = (prepared: ReceiptNamespace | undefined, directory: string): prepared is ReceiptNamespace => {
  if (!prepared || prepared.directory !== directory) return false;
  // Any lookup failure denies the fast path; the complete barrier then reports it.
  try { return namespaceKey(directory) === prepared.key; } catch { return false; }
};

/** Fresh fsync of the leaf directory itself, then a recheck that the prepared namespace still
 * names it. False means the caller must run the complete barrier. */
const syncLeaf = (prepared: ReceiptNamespace): boolean => {
  const fd = fs.openSync(prepared.directory, fs.constants.O_RDONLY);
  try {
    const opened = fs.fstatSync(fd), named = fs.statSync(prepared.directory);
    if (!opened.isDirectory() || opened.dev !== named.dev || opened.ino !== named.ino) return false;
    fs.fsyncSync(fd);
  } finally { fs.closeSync(fd); }
  return unchanged(prepared, prepared.directory);
};

/**
 * Directory barrier after a receipt-file rename or unlink in `directory`: a fresh leaf fsync when
 * the prepared namespace still matches before and after it, else the complete existing barrier
 * (whose I/O failures and namespace races propagate unchanged). With no preparation this is
 * exactly syncPathNamespace, the barrier these callers used before.
 */
export const receiptDirectoryBarrier = (prepared: ReceiptNamespace | undefined) => (directory: string): void => {
  if (!syncPreparedLeaf(prepared, directory)) syncPathNamespace(directory);
};

/**
 * The fast half of receiptDirectoryBarrier, for a single-writer file replaced repeatedly in one prepared
 * directory (the bridge checkpoint, fs-r5-bridgecost): a fresh leaf fsync while the prepared namespace still
 * names `directory` before and after it. False means nothing was proven: the caller owes the complete barrier
 * (and should prepare again).
 */
export const syncPreparedLeaf = (prepared: ReceiptNamespace | undefined, directory: string): prepared is ReceiptNamespace =>
  unchanged(prepared, directory) && syncLeaf(prepared);

type FileIdentity = Pick<fs.Stats, "dev" | "ino"> | Pick<fs.BigIntStats, "dev" | "ino">;
export type LiveNamespaceBarrier = (file: string, fd: number, receipt: FileIdentity) => void;
export type IndexDirectoryBarrier = (directory: string, archiveDir: string, meshRoot: string, sequence: number) => void;
export interface KeyedPublishPrefix {
  /** Off-lock, once per publish attempt: durably confirm the links from the common directory down to
   * the EXISTING sequence-index shard that `sequence` selects, so a locked index write into that
   * same, provably unchanged shard owes only its fresh leaf fsync. The common directory is not
   * fsynced again when the receipt preparation's fsync of it provably still holds. A missing shard
   * (rollover), a race or an ineligible arrangement records nothing: the locked writes keep the full barriers. */
  prepareArchiveShard: (archiveDir: string, sequence: number) => void;
  forArchive: (archiveDir: string, sequence: number) => {
    syncIndexDirectory: IndexDirectoryBarrier;
    syncLiveNamespace: LiveNamespaceBarrier;
  } | undefined;
}
type IdentitySnapshot = ReturnType<typeof namespaceIdentitySnapshot>;
type Mount = { id: string; dev: number };
const canonical = (directory: string): boolean => path.isAbsolute(directory) && path.resolve(directory) === directory;
const shardOf = (archiveDir: string, sequence: number): string => path.join(archiveDir, "sequence-index", String(Math.floor(sequence / 1024)));
// Inode change times come from the coarse realtime clock (one tick, at most ~10 ms, behind on
// kernels before multigrain timestamps), truncated to the filesystem's granularity: a second change
// within the same tick (or stored second) as the first can leave ctime equal. Only a ctime already
// older than its settle time when read can prove "unchanged" later: any change after the read then
// stamps a strictly newer time. The eligible filesystems store ctime to the nanosecond or to the
// whole second (ext2, and ext3/ext4 with 128-byte inodes: s_time_gran = NSEC_PER_SEC; an ext4
// inode without room for the extra time fields reloads as whole seconds). A ctime with zero
// nanoseconds may therefore be second-granular, and settles only after one second plus a tick.
const CTIME_SETTLED_NS = 200_000_000n, WHOLE_SECOND_CTIME_SETTLED_NS = 2_000_000_000n;
export const ctimeSettled = (ctimeNs: bigint, readAtNs: bigint): boolean =>
  ctimeNs < readAtNs - (ctimeNs % 1_000_000_000n === 0n ? WHOLE_SECOND_CTIME_SETTLED_NS : CTIME_SETTLED_NS);
type AncestorTime = { dev: bigint; ino: bigint; ctimeNs: bigint; settled: boolean };
/** The wall clock, then the identity and change time of `directory` and every ancestor. Any failure
 * yields nothing: no directory then skips a barrier. */
const ancestorTimes = (directory: string): Map<string, AncestorTime> | undefined => {
  const readAt = BigInt(Date.now()) * 1_000_000n;
  const times = new Map<string, AncestorTime>();
  try {
    for (let current = directory; ; current = path.dirname(current)) {
      const stat = fs.lstatSync(current, { bigint: true });
      if (!stat.isDirectory()) return undefined;
      times.set(current, { dev: stat.dev, ino: stat.ino, ctimeNs: stat.ctimeNs, settled: ctimeSettled(stat.ctimeNs, readAt) });
      if (path.dirname(current) === current) return times;
    }
  } catch { return undefined; }
};
const below = (directory: string, ancestor: string): boolean => directory === ancestor || directory.startsWith(ancestor + path.sep);
const sameDirectory = (left: IdentitySnapshot["directories"][number], right: IdentitySnapshot["directories"][number]): boolean =>
  left.directory === right.directory && left.dev === right.dev && left.ino === right.ino && left.mode === right.mode;

// Only a missing/unsupported capability denies eligibility. In particular EIO is never absence.
const capabilityAbsent = (error: unknown): boolean => ["ENOENT", "ENOTDIR", "ENOSYS", "ENOTSUP", "EOPNOTSUPP", "EACCES"].includes(
  String((error as NodeJS.ErrnoException)?.code));
const openedMount = (fd: number, dev: number): Mount | undefined => {
  try {
    // These paths inspect ONLY this invocation's own open descriptor. mnt_id is not a generation.
    const ids = [...fs.readFileSync(`/proc/self/fdinfo/${fd}`, "utf8").matchAll(/^mnt_id:\s*(\d+)\s*$/gm)];
    const kind = fs.statfsSync(`/proc/self/fd/${fd}`, { bigint: true }).type;
    if (ids.length !== 1 || (kind !== 0xef53n && kind !== 0x58465342n)) return undefined; // ext / XFS only
    return { id: ids[0]![1]!, dev };
  } catch (error) { if (capabilityAbsent(error)) return undefined; throw error; }
};
const inspect = (target: string, receipt?: FileIdentity): IdentitySnapshot | undefined => {
  try {
    const snapshot = namespaceIdentitySnapshot(target, receipt);
    if (snapshot.hasSymlinks || new Set(snapshot.directories.map(d => `${d.dev}:${d.ino}`)).size !== snapshot.directories.length) return undefined;
    return snapshot;
  } catch (error) {
    if (isNamespaceRace(error) || ["ENOENT", "ENOTDIR"].includes(String((error as NodeJS.ErrnoException)?.code))) return undefined;
    throw error;
  }
};

/** The factory itself performs the real off-lock preparation. Structural {directory,key} values,
 * snapshots, archive instances and process lifetime cannot mint this per-publish authority.
 * Only links ABOVE C are borrowed; C's contents and the whole divergent suffix are freshly paid,
 * except that prepareArchiveShard may pay the archive suffix's links (C through the shard's
 * parent) off-lock: a locked index write then owes the fresh shard leaf only while every such
 * link provably stands unchanged, else the original suffix barrier runs.
 * Hidden same-inode shared-prefix ABA retains ReceiptNamespace's existing contract limitation. */
export const prepareKeyedPublishNamespace = (meshRoot: string): {
  receiptNamespace: ReceiptNamespace | undefined; prefixScope?: KeyedPublishPrefix;
} => {
  const directory = path.join(meshRoot, "event-receipts");
  // Read BEFORE the receipt preparation fsyncs the mesh root and every ancestor: the wall clock, then
  // each one's identity and change time. A later shard preparation whose common directory still has
  // this identity and this settled time skips its own fsync of it: the receipt barrier, made after
  // this read, already holds every entry it has now (see `confirm`).
  const ancestry = process.platform === "linux" && canonical(meshRoot) ? ancestorTimes(meshRoot) : undefined;
  const receiptNamespace = prepareReceiptNamespace(directory);
  const result = { receiptNamespace };
  if (!receiptNamespace || process.platform !== "linux" || !canonical(meshRoot)) return result;
  const prepared = inspect(directory);
  if (!prepared || prepared.key !== receiptNamespace.key) return result;
  const meshIndex = prepared.directories.findIndex(d => d.directory === meshRoot);
  if (meshIndex < 0) return result;

  // Open/fstat/close failures always propagate, including when no fsync has yet been attempted.
  // Qualify only C and the relevant suffix/mesh branch: borrowed ancestors above C may be on
  // another mount (e.g. a mounted scratch tree); their actual preparation already paid them.
  // `sync: "parents"` pays every visited directory except the endpoint (a shard's own entries are
  // always paid fresh after each locked rename, never borrowed).
  // `covered`: the first directory's entries are already durable (the receipt barrier); visit, do not fsync it.
  const visit = (snapshot: IdentitySnapshot, first: number, mount?: Mount, sync: boolean | "parents" = false, covered = false): Mount | undefined => {
    let expectedMount = mount;
    const endpoint = snapshot.directories.at(-1), skip = covered ? snapshot.directories[first] : undefined;
    for (const expected of snapshot.directories.slice(first).reverse()) {
      const fd = fs.openSync(expected.directory, fs.constants.O_RDONLY);
      try {
        const opened = fs.fstatSync(fd);
        if (!opened.isDirectory() || opened.dev !== expected.dev || opened.ino !== expected.ino) return undefined;
        const actualMount = openedMount(fd, opened.dev);
        if (!actualMount || (expectedMount && (actualMount.id !== expectedMount.id || actualMount.dev !== expectedMount.dev))) return undefined;
        expectedMount ??= actualMount;
        if (expected !== skip && (sync === true || (sync === "parents" && expected !== endpoint))) fs.fsyncSync(fd);
      } finally { fs.closeSync(fd); }
    }
    return expectedMount;
  };
  const checkPrepared = (): IdentitySnapshot | undefined => {
    const current = inspect(directory);
    return current?.key === prepared.key ? current : undefined;
  };
  // Change times of C..endpoint, bound to the snapshot's identities. A rename (including a
  // same-inode rename-away-and-back) and every entry change set ctime on ext4/XFS, so a directory
  // whose settled ctime stood still has the same links it had when read. A lookup race is no proof.
  const changeTimes = (snapshot: IdentitySnapshot, first: number): bigint[] | undefined => {
    const times: bigint[] = [];
    for (const expected of snapshot.directories.slice(first)) {
      let stat: fs.BigIntStats;
      try { stat = fs.lstatSync(expected.directory, { bigint: true }); }
      catch (error) {
        if (["ENOENT", "ENOTDIR"].includes(String((error as NodeJS.ErrnoException)?.code))) return undefined;
        throw error;
      }
      if (!stat.isDirectory() || stat.dev !== BigInt(expected.dev) || stat.ino !== BigInt(expected.ino)) return undefined;
      times.push(stat.ctimeNs);
    }
    return times;
  };
  type Confirmed = { snapshot: IdentitySnapshot; common: number; mount: Mount; times?: bigint[]; settled?: boolean[] };
  const confirm = (target: string, options: { live?: { fd: number; receipt: FileIdentity } | undefined; parentsOnly?: boolean } = {}): Confirmed | undefined => {
    const { live, parentsOnly } = options;
    const currentPrepared = checkPrepared();
    const before = inspect(target, live?.receipt);
    if (!currentPrepared || !before) return undefined;
    let common = -1;
    for (let i = 0; i <= meshIndex && i < before.directories.length; i++) {
      if (!sameDirectory(prepared.directories[i]!, before.directories[i]!)) break;
      common = i;
    }
    if (common <= 0 || (live && before.directories[common]?.directory !== meshRoot)) return undefined;
    const liveMatches = (mount?: Mount): boolean => {
      if (!live) return true;
      const stat = typeof live.receipt.ino === "bigint" ? fs.fstatSync(live.fd, { bigint: true }) : fs.fstatSync(live.fd);
      if (!stat.isFile() || stat.dev !== live.receipt.dev || stat.ino !== live.receipt.ino) return false;
      if (!mount) return true;
      const actual = openedMount(live.fd, mount.dev);
      return !!actual && actual.id === mount.id && stat.dev === (typeof stat.dev === "bigint" ? BigInt(mount.dev) : mount.dev);
    };
    if (!liveMatches()) return undefined;
    // Read BEFORE the barriers: an unchanged, settled ctime later proves no change since a time
    // before them. The wall clock is read first, so "settled" is judged against an earlier instant.
    const readAt = BigInt(Date.now()) * 1_000_000n;
    const times = parentsOnly ? changeTimes(before, common) : undefined;
    if (parentsOnly && !times) return undefined;
    // The shard preparation and the receipt preparation share C. C's identity and settled time
    // unchanged since `ancestry` was read (before the receipt barrier fsynced C) mean C has had no
    // entry change since: that fsync holds them all, so this preparation does not fsync C again.
    const shared = before.directories[common]!, early = ancestry?.get(shared.directory);
    const covered = !!(times && early?.settled && early.ctimeNs === times[0] &&
      early.dev === BigInt(shared.dev) && early.ino === BigInt(shared.ino));
    const mount = visit(currentPrepared, common);
    if (!mount || !liveMatches(mount) || !visit(before, common, mount, parentsOnly ? "parents" : true, covered)) return undefined;
    const after = inspect(target, live?.receipt), afterPrepared = checkPrepared();
    if (!after || !afterPrepared || after.key !== before.key || !visit(after, common, mount) ||
        !visit(afterPrepared, common, mount) || !liveMatches(mount)) return undefined;
    // Topology inspection also opens names: finish with the same resolver's endpoint/key check,
    // so a successful-I/O replacement during that inspection cannot authorize an omission.
    return inspect(target, live?.receipt)?.key === before.key && !!checkPrepared()
      ? { snapshot: before, common, mount, ...(times ? { times, settled: times.map(time => ctimeSettled(time, readAt)) } : {}) } : undefined;
  };
  const pay = (target: string, live?: { fd: number; receipt: FileIdentity }): boolean => !!confirm(target, { live });

  // This attempt's off-lock shard proof: links C..shard parent paid while these identities held.
  let shard: { directory: string; snapshot: IdentitySnapshot; common: number; mount: Mount; times: bigint[]; settled: boolean[] } | undefined;
  // Parents (snapshot indexes) whose link to their child may have changed since the off-lock
  // barrier, or undefined when any identity changed. Renaming or replacing a child changes both
  // ctimes, so a link with an end whose settled ctime stood still is the link that barrier paid.
  // A recently changed end (the archive root, a fresh shard) never proves a link.
  const owedParents = (proof: NonNullable<typeof shard>): number[] | undefined => {
    if (!checkPrepared()) return undefined;
    const current = inspect(proof.directory);
    if (current?.key !== proof.snapshot.key) return undefined;
    const times = changeTimes(current, proof.common);
    if (!times || times.length !== proof.times.length) return undefined;
    const stood = (i: number): boolean => proof.settled[i] === true && times[i] === proof.times[i];
    const owed: number[] = [];
    for (let i = 0; i + 1 < times.length; i++) if (!stood(i) && !stood(i + 1)) owed.push(proof.common + i);
    return owed;
  };
  // A locked rename into the prepared shard: fresh fsyncs of the shard leaf and of each owed
  // parent, on the prepared mount. False: the caller runs the original suffix barrier. As with that
  // barrier, a same-inode move after a parent's fresh fsync here is outside what identity shows.
  const payShardLeaf = (target: string): boolean => {
    const proof = shard;
    if (!proof || proof.directory !== target) return false;
    const owed = owedParents(proof);
    if (!owed) return false;
    const directories = proof.snapshot.directories;
    for (const index of [directories.length - 1, ...[...owed].reverse()]) {
      const expected = directories[index]!;
      const fd = fs.openSync(expected.directory, fs.constants.O_RDONLY);
      try {
        const opened = fs.fstatSync(fd);
        if (!opened.isDirectory() || opened.dev !== expected.dev || opened.ino !== expected.ino) return false;
        const mount = openedMount(fd, opened.dev);
        if (!mount || mount.id !== proof.mount.id || mount.dev !== proof.mount.dev) return false;
        fs.fsyncSync(fd);
      } finally { fs.closeSync(fd); }
    }
    const after = owedParents(proof);
    return !!after && after.every(index => owed.includes(index));
  };
  const eligible = (archiveDir: string, sequence: number): boolean =>
    canonical(archiveDir) && !below(archiveDir, directory) && Number.isSafeInteger(sequence) && sequence >= 1;
  return { receiptNamespace, prefixScope: {
    prepareArchiveShard: (archiveDir, sequence) => {
      shard = undefined;
      if (!eligible(archiveDir, sequence)) return;
      const target = shardOf(archiveDir, sequence);
      const confirmed = confirm(target, { parentsOnly: true });
      // The common directory must be a proper ancestor: the shard leaf itself is never borrowed.
      if (confirmed?.times && confirmed.settled && confirmed.common < confirmed.snapshot.directories.length - 1) {
        shard = { directory: target, snapshot: confirmed.snapshot, common: confirmed.common, mount: confirmed.mount,
          times: confirmed.times, settled: confirmed.settled };
      }
    },
    forArchive: (archiveDir, sequence) => {
      if (!eligible(archiveDir, sequence)) return undefined;
      const expected = shardOf(archiveDir, sequence);
      const liveFile = path.join(meshRoot, "events.jsonl");
      return {
        syncIndexDirectory: (target, actualArchive, actualRoot, actualSequence) => {
          if (target !== expected || actualArchive !== archiveDir || actualRoot !== meshRoot || actualSequence !== sequence ||
              !(payShardLeaf(target) || pay(target))) syncDirectoryChain(target);
        },
        syncLiveNamespace: (file, fd, receipt) => {
          if (file !== liveFile || !pay(file, { fd, receipt })) syncPathNamespace(file, receipt);
        },
      };
    },
  } };
};
