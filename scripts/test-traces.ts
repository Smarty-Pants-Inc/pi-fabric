import fs from "node:fs";
import { basename, dirname, join, relative, sep } from "node:path";

const traceDirectory = /^(?:main-(?:followups|restart|delivery)|follow-ups|journal|delivery-outcomes|terminal-notices)$/i;

// A session need not have a complete header (or even a first byte). Match by
// name, including atomic-write staging files, never by parsing the payload.
export function isTestTrace(path: string): boolean {
  const name = basename(path);
  // A delivery index can outlive the journal and need not have a JSON suffix.
  if (/\.(?:jsonl|delivered)(?:\.|~|$)/i.test(name)) return true;
  if (!/\.json/i.test(name)) return false;
  // Match the journal prefix, not SQLite's -journal suffix or arbitrary JSON metadata.
  if (/^(?:main-)?journal/i.test(name) || /(?:^|-)followups\.json/i.test(name)
    || /^main-(?:restart|delivery)\.json/i.test(name)) return true;
  // Main also stores opaque record names under routes, successors and rotations.
  // Check ancestors even when cleanup starts below the mailbox itself.
  if (dirname(path).split(sep).some(part => traceDirectory.test(part))) return true;
  // Standalone Main drains can supply their own journal names instead of the mesh layout.
  return /^(?:root|reload|file|unflushed|memory|incremental|main-agent-abort-wake-.*)\.json/i.test(name);
}

// Inspect through the original directory reader, not product instrumentation
// installed after setup (e.g. counters proving no mesh archive scans).
const listDirectory = fs.readdirSync;
function* traceFiles(path: string): Generator<string> {
  const entry = fs.lstatSync(path, { throwIfNoEntry: false });
  if (!entry || entry.isSymbolicLink()) return;
  if (!entry.isDirectory()) {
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

// Shared by Vitest and the native preload. Only mark an operation whose
// postcondition requires the original path to disappear, never teardown.
export const pinBeforeRemoval = Symbol.for("pi-fabric.test-pin-before-removal");
export const removeAfterPinning = { recursive: true, force: true, [pinBeforeRemoval]: true };

const stat = (path: string) => fs.lstatSync(path, { bigint: true });
const unchanged = (before: fs.BigIntStats, after: fs.BigIntStats) => after.isFile()
  && before.dev === after.dev && before.ino === after.ino && before.size === after.size && before.mtimeNs === after.mtimeNs;

function retainFile(root: string, kept: string, file: string): fs.BigIntStats {
  const name = relative(root, file);
  const destination = join(kept, name);
  const before = stat(file);
  if (!before.isFile()) throw new Error(`Not a regular trace: ${file}`);
  fs.mkdirSync(dirname(destination), { recursive: true, mode: 0o700 });
  let copied = false;
  try { fs.linkSync(file, destination); }
  catch (error) {
    // Never retry collisions or unclassified failures as a copy. On a volume
    // without hard links require a stable source and compare the complete bytes.
    if (!["EXDEV", "ENOTSUP", "EOPNOTSUPP", "ENOSYS", "EPERM", "EMLINK"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
    fs.copyFileSync(file, destination, fs.constants.COPYFILE_EXCL);
    if (!fs.readFileSync(file).equals(fs.readFileSync(destination))) throw new Error(`Trace copy mismatch: ${file}`);
    copied = true;
  }
  const saved = stat(destination);
  const after = stat(file);
  if (!unchanged(before, after) || !saved.isFile() || saved.size !== before.size
    || (copied ? before.ctimeNs !== after.ctimeNs : !unchanged(before, saved))) {
    throw new Error(`Unstable test trace: ${file}`);
  }
  // The fresh private directory is unique per operation. Record identities,
  // never contents, so a caller can verify retention after the process exits.
  fs.appendFileSync(join(kept, ".pins"), JSON.stringify({ name, copied, sourceDev: String(before.dev), sourceIno: String(before.ino),
    dev: String(saved.dev), ino: String(saved.ino), bytes: String(saved.size) }) + "\n", { mode: 0o600 });
  return after;
}

/** Pin every trace inode before the first native deletion, outside the removed subtree. */
export function pinTraceTree(root: string, path: string): void {
  try {
    if (path === root) throw new Error("Cannot retain traces outside the private test root");
    let kept: string | undefined;
    const pinned = new Map<string, fs.BigIntStats>();
    for (const file of traceFiles(path)) {
      kept ??= fs.mkdtempSync(join(root, "kept-"));
      pinned.set(file, retainFile(root, kept, file));
    }
    // These callers have joined their writers. If that assumption was false,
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
 * operation. A fresh private directory preserves the run-relative provenance
 * without adding entries to a fixture's own directory. */
export function pinTraceVersion(root: string, path: string): void {
  if (!isTestTrace(path)) return;
  try {
    if (!fs.lstatSync(path, { throwIfNoEntry: false })?.isFile()) return;
    retainFile(root, fs.mkdtempSync(join(root, "kept-")), path);
  } catch (cause) {
    throw new Error(`Refusing to remove or replace test trace: cannot retain ${path}`, { cause });
  }
}
