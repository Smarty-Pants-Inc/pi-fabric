import fs from "node:fs";
import { basename, dirname, join, relative } from "node:path";

// A session need not have a complete header (or even a first byte). Match by
// name, including atomic-write staging files, never by parsing the payload.
function isTestTrace(path: string): boolean {
  const name = basename(path);
  if (/\.(?:jsonl|delivered)(?:\.|$)/i.test(name)) return true;
  if (!/\.json/i.test(name)) return false;
  if (/followups|journal/i.test(name) || /^(?:main-followups|journal)$/i.test(basename(dirname(path)))) return true;
  // Standalone Main drains can supply their own journal names instead of the mesh layout.
  return /^(?:root|reload|file|unflushed|memory|incremental|main-agent-abort-wake-.*)\.json/i.test(name);
}

function containsTrace(path: string): boolean {
  const entry = fs.lstatSync(path, { throwIfNoEntry: false });
  if (!entry || entry.isSymbolicLink()) return false;
  if (!entry.isDirectory()) return isTestTrace(path);
  const pending = [path];
  while (pending.length) {
    const directory = pending.pop()!;
    for (const child of fs.readdirSync(directory, { withFileTypes: true })) {
      // Bun drops Dirents with encoding:buffer. Reject even a possible lossy decode.
      const name = child.name;
      if (name.includes("\uFFFD")) throw new Error("undecodable directory entry");
      const target = join(directory, name);
      // Never follow links. A trace-named link might point elsewhere in this same tree.
      if (child.isDirectory() && !child.isSymbolicLink()) pending.push(target);
      else if (isTestTrace(target)) return true;
    }
  }
  return false;
}

/** Shared by worker fs, config teardown, fleet exit and the launcher (including stale-root cleanup). */
export function keepTraceTree(path: string): boolean {
  try {
    if (!containsTrace(path)) return false;
    process.stderr.write(`TEST_TRACE_KEPT: ${JSON.stringify(path)}\n`);
    return true;
  } catch (cause) {
    throw new Error(`Refusing recursive cleanup: cannot rule out test traces in ${path}`, { cause });
  }
}

/** Main removes confirmed journals and atomically replaces earlier revisions.
 * Keep another name for the original inode before allowing that single-file
 * operation. A fresh private directory preserves the run-relative provenance
 * without adding entries to a fixture's own directory or copying partial data. */
export function pinTraceVersion(root: string, path: string): void {
  if (!isTestTrace(path)) return;
  try {
    if (!fs.lstatSync(path, { throwIfNoEntry: false })?.isFile()) return;
    const kept = join(fs.mkdtempSync(join(root, "kept-")), relative(root, path));
    fs.mkdirSync(dirname(kept), { recursive: true, mode: 0o700 });
    fs.linkSync(path, kept);
  } catch (cause) {
    throw new Error(`Refusing to remove or replace test trace: cannot retain ${path}`, { cause });
  }
}
