import { createHash } from "node:crypto";
import fs from "node:fs";
import { basename, dirname, join, relative, sep } from "node:path";

const traceDirectory = /^(?:main-(?:followups|restart|delivery)|follow-ups|journal|delivery-outcomes|terminal-notices)$/i;

// A session need not have a complete header (or even a first byte). Match by
// name, including atomic-write staging files, never by parsing the payload.
export function isTestTrace(path: string): boolean {
  const name = basename(path);
  // A delivery index can outlive the journal and need not have a JSON suffix.
  if (/\.(?:jsonl|delivered)(?:\.|~|$)/i.test(name)) return true;
  // A worker's captured stderr is a run trace, also when it stands alone (the relay guard's only output).
  if (name === "worker-stderr.log") return true;
  // A child guard can archive inside a fixture its parent later removes.
  // Retain the manifest and every pin, even if the original name is opaque.
  const parents = dirname(path).split(sep);
  if (name === ".pins" || parents.some(part => part.startsWith("kept-"))) return true;
  // Main mailbox keys can also be opaque, including extensionless names.
  if (!/\.json/i.test(name)) return parents.some(part => /^main-(?:followups|delivery)$/i.test(part));
  // Match the journal prefix, not SQLite's -journal suffix or arbitrary JSON metadata.
  if (/^(?:main-)?journal/i.test(name) || /(?:^|-)followups\.json/i.test(name)
    || /^main-(?:restart|delivery)\.json/i.test(name)) return true;
  // Main also stores opaque record names under routes, successors and rotations.
  // Check ancestors even when cleanup starts below the mailbox itself.
  if (parents.some(part => traceDirectory.test(part))) return true;
  // Standalone Main drains can supply their own journal names instead of the mesh layout.
  return /^(?:root|reload|file|unflushed|memory|incremental|main-agent-abort-wake-.*)\.json/i.test(name);
}

// Guard reads must not count as product activity or consume a fixture's
// injected marker checks, even when cleanup starts at a nonexistent leaf.
const listDirectory = fs.readdirSync;
const inspect = fs.lstatSync;
function* traceFiles(path: string): Generator<string> {
  const entry = inspect(path, { throwIfNoEntry: false });
  if (!entry) return;
  if (entry.isSymbolicLink() || !entry.isDirectory()) {
    if (isTestTrace(path)) yield path;
    return;
  }
  const pending = [path];
  while (pending.length) {
    const directory = pending.pop()!;
    for (const child of listDirectory(directory, { withFileTypes: true })) {
      // Bun drops Dirents with encoding:buffer. Reject even a possible lossy decode.
      const name = child.name;
      if (name.includes("\uFFFD")) throw new Error("undecodable directory entry");
      const target = join(directory, name);
      // Never follow links. A trace-named link might point elsewhere in this same tree.
      if (child.isDirectory() && !child.isSymbolicLink()) pending.push(target);
      else if (isTestTrace(target)) yield target;
    }
  }
}

/** Shared by worker fs, config teardown, fleet exit and the launcher (including stale-root cleanup). */
export function keepTraceTree(path: string): boolean {
  try {
    if (traceFiles(path).next().done) return false;
    process.stderr.write(`TEST_TRACE_KEPT: ${JSON.stringify(path)}\n`);
    return true;
  } catch (cause) {
    throw new Error(`Refusing recursive cleanup: cannot rule out test traces in ${path}`, { cause });
  }
}

const stat = (path: string) => inspect(path, { bigint: true });
const unchanged = (before: fs.BigIntStats, after: fs.BigIntStats) =>
  (before.isSymbolicLink() ? after.isSymbolicLink() : after.isFile())
  && before.dev === after.dev && before.ino === after.ino && before.size === after.size && before.mtimeNs === after.mtimeNs;

// One private archive per guard realm, outside every removable fixture.
// Remember only its own identity, not test paths, callbacks or handles.
let archive: { path: string; dev: bigint; ino: bigint } | undefined;
function archiveFor(root: string): string {
  if (!archive) {
    const path = fs.mkdtempSync(join(root, "kept-"));
    const { dev, ino } = stat(path);
    archive = { path, dev, ino };
  }
  const current = stat(archive.path);
  if (dirname(archive.path) !== root || !current.isDirectory() || current.dev !== archive.dev || current.ino !== archive.ino)
    throw new Error("Replaced trace archive");
  return archive.path;
}

function retainFile(root: string, file: string, links?: Map<string, string>): fs.BigIntStats {
  const before = stat(file);
  const kept = archiveFor(root);
  const sourceName = relative(root, file);
  if (file.startsWith(kept + sep)) throw new Error("Cannot remove retained evidence");
  if (before.isSymbolicLink()) {
    // Record a symlink or Windows junction as inert metadata, never as a traversable
    // archive path. A trace at the target is pinned only under its own name.
    const raw = fs.readlinkSync(file, { encoding: "buffer" });
    const target = raw.toString("utf8");
    const after = stat(file);
    if (!unchanged(before, after) || before.ctimeNs !== after.ctimeNs) throw new Error(`Changed trace link: ${file}`);
    fs.appendFileSync(join(kept, ".links.jsonl"), JSON.stringify({ sourceName,
      sourceDev: String(before.dev), sourceIno: String(before.ino),
      ...(Buffer.from(target).equals(raw) ? { target } : { targetBase64: raw.toString("base64") }),
    }) + "\n", { mode: 0o600 });
    return after;
  }
  if (!before.isFile()) throw new Error(`Not a regular trace: ${file}`);
  const identity = `${before.dev}-${before.ino}`;
  // Creating a second link for an alias would itself change the first pin's
  // ctime during the walk. Record both names against the same verified link.
  const alias = links?.get(identity);
  let name = alias ?? sourceName;
  let destination = join(kept, name);
  if (!alias) {
    // Native async rm may call guarded unlink after the tree has been pinned.
    // Reuse only an actual link to this inode, never just a matching filename.
    let existing = inspect(destination, { bigint: true, throwIfNoEntry: false });
    if (existing && !unchanged(before, existing)) {
      name = `${sourceName}.rev-${identity}`;
      destination = join(kept, name);
      existing = inspect(destination, { bigint: true, throwIfNoEntry: false });
    }
    if (existing && unchanged(before, existing)) {
      links?.set(identity, name);
      return before;
    }
    fs.mkdirSync(dirname(destination), { recursive: true, mode: 0o700 });
  }
  let copied = false;
  try { if (!alias) fs.linkSync(file, destination); }
  catch (error) {
    // Never retry collisions or unclassified failures as a copy. On a volume
    // without hard links require a stable source and compare the complete bytes.
    if (!["EXDEV", "ENOTSUP", "EOPNOTSUPP", "ENOSYS", "EPERM", "EMLINK"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
    // Only copies can share storage by content: separate live inodes may
    // still receive independent writes. A digest selects, never verifies.
    const bytes = fs.readFileSync(file);
    name = join(".copies", `${createHash("sha256").update(bytes).digest("hex")}.jsonl`);
    destination = join(kept, name);
    fs.mkdirSync(dirname(destination), { recursive: true, mode: 0o700 });
    const prior = inspect(destination, { bigint: true, throwIfNoEntry: false });
    if (!prior) fs.copyFileSync(file, destination, fs.constants.COPYFILE_EXCL);
    else if (!prior.isFile()) throw new Error(`Invalid retained copy: ${destination}`);
    if (!bytes.equals(fs.readFileSync(destination)) || !bytes.equals(fs.readFileSync(file))) throw new Error(`Trace copy mismatch: ${file}`);
    copied = true;
  }
  const saved = stat(destination);
  const after = stat(file);
  if (!unchanged(before, after) || !saved.isFile() || saved.size !== before.size
    || (copied ? before.ctimeNs !== after.ctimeNs : !unchanged(before, saved))) {
    throw new Error(`Unstable test trace: ${file}`);
  }
  if (!copied) links?.set(identity, name);
  // Record both names and identities, never contents, for postflight verification.
  fs.appendFileSync(join(kept, ".pins"), JSON.stringify({ name, sourceName, copied, sourceDev: String(before.dev), sourceIno: String(before.ino),
    dev: String(saved.dev), ino: String(saved.ino), bytes: String(saved.size) }) + "\n", { mode: 0o600 });
  return after;
}

/** Pin every trace inode before the first native deletion, outside the removed subtree. */
export function pinTraceTree(root: string, path: string): void {
  try {
    if (path === root) throw new Error("Cannot retain traces outside the private test root");
    const pinned = new Map<string, fs.BigIntStats>();
    const links = new Map<string, string>();
    for (const file of traceFiles(path)) pinned.set(file, retainFile(root, file, links));
    // A live caller must have joined its writers. If that assumption was false,
    // even a new name or a change to the first file while pinning the last
    // must prevent native removal of the tree.
    for (const file of traceFiles(path)) {
      const saved = pinned.get(file);
      const current = stat(file);
      if (!saved || !unchanged(saved, current) || saved.ctimeNs !== current.ctimeNs) throw new Error(`Changed trace: ${file}`);
      pinned.delete(file);
    }
    if (pinned.size) throw new Error(`Trace disappeared during retention: ${path}`);
  } catch (cause) {
    throw new Error(`Refusing recursive cleanup: cannot retain test traces in ${path}`, { cause });
  }
}

/** Main removes confirmed journals and atomically replaces earlier revisions.
 * Keep another name for the original inode before allowing that single-file
 * operation without adding entries to a fixture's own directory. */
export function pinTraceVersion(root: string, path: string): void {
  if (!isTestTrace(path)) return;
  try {
    const entry = inspect(path, { throwIfNoEntry: false });
    if (entry?.isFile() || entry?.isSymbolicLink()) retainFile(root, path);
  } catch (cause) {
    throw new Error(`Refusing to remove or replace test trace: cannot retain ${path}`, { cause });
  }
}
