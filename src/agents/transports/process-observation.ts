import fs from "node:fs";

/** An observation is not a signal/exit receipt. Callers keep their full census
 * for stop, signal, and exit confirmation, including recycled group checks. */
interface Member { pid: number; parent: number; group: number; started: string; state: string }
const WALK_LIMIT = 4_096;
const gone = (error: unknown): boolean => ["ENOENT", "ESRCH"].includes((error as NodeJS.ErrnoException).code ?? "");

/** Walk only birth-checked retained roots and their children across all threads.
 * undefined asks the caller for its conservative full census: missing/recycled
 * roots, disappearing threads/nodes, unsupported proc children, or a partial
 * walk can hide reparented children. Never use a partial view to confirm exit.
 * This has no time cache: every observation reads fresh identities. */
export const observeLinuxDescendants = <T extends Member>(
  roots: ReadonlyMap<number, string>,
  member: (pid: number) => T | undefined,
): T[] | undefined => {
  if (!roots.size) return undefined;
  const seen = new Set<number>();
  const found: T[] = [];
  const queue: Array<{ pid: number; parent?: number }> = [...roots.keys()].map(pid => ({ pid }));
  try {
    for (let index = 0; index < queue.length; index++) {
      const { pid, parent } = queue[index]!;
      if (seen.has(pid)) continue;
      if (seen.size >= WALK_LIMIT) return undefined;
      seen.add(pid);
      const value = member(pid);
      if (!value || ["Z", "X"].includes(value.state) ||
          (roots.has(pid) && roots.get(pid) !== value.started) ||
          (parent !== undefined && value.parent !== parent)) return undefined;
      found.push(value);
      for (const thread of fs.readdirSync(`/proc/${pid}/task`)) {
        const children = fs.readFileSync(`/proc/${pid}/task/${thread}/children`, "utf8").trim();
        if (!children) continue;
        for (const child of children.split(/\s+/)) {
          const childPid = Number(child);
          if (!Number.isSafeInteger(childPid) || childPid <= 0) return undefined;
          queue.push({ pid: childPid, parent: pid });
        }
      }
      // Bracket the children read: a recycled/moved parent is not a tree edge.
      const current = member(pid);
      if (!current || current.started !== value.started || current.parent !== value.parent ||
          current.group !== value.group || ["Z", "X"].includes(current.state)) return undefined;
    }
    return found;
  } catch (error) {
    if (gone(error)) return undefined;
    throw error; // Unknown identity stays unknown, never an empty observation.
  }
};
