import type { ChildProcess } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import type { Writable } from "node:stream";

/** The worker's own stderr, kept beside its run log for failures before a status record exists. */
export const WORKER_STDERR_FILE = "worker-stderr.log";
/** Launcher-set byte budget left for this attempt; a Fabric worker stops writing past it. */
export const WORKER_STDERR_LIMIT_ENV = "FABRIC_WORKER_STDERR_LIMIT";
/** Byte budget of one run's captured stderr file, across its startup and every retry. */
export const WORKER_STDERR_MAX_BYTES = 64 * 1024;
const TAIL_BYTES = 4 * 1024;
/** Upper bound on waiting for a relay to drain after its worker exited (a leaked
 * grandchild can keep the pipe open; the file is then read as it stands). */
const RELAY_SETTLE_MS = 2_000;

/**
 * The child never gets the file itself. Its stderr is a pipe into a small relay that
 * appends at most the run's remaining budget and then discards the rest, so the bound
 * holds for any worker: custom and older ones, and failures before a worker's own code
 * runs.
 *
 * Lifetime: the relay shares the worker's fate. On POSIX it is detached (its own session), so
 * a restarted Main does not end it, but it is not escaped from a supervisor that kills the
 * whole control group: a stopped systemd unit (default KillMode=control-group) ends relay and
 * worker together. On Windows it is not detached, only unref'd and hidden, and it is the worker's
 * sibling, not a child: a tree kill of the worker's pid does not reach it. It ends when the last
 * writer closes the pipe, as on POSIX. Whatever it appended before it ended stays in the file.
 * It exits when the last writer closes the pipe, so a grandchild that inherited
 * fd 2 keeps it (and its reserved budget) alive after the worker exits; readers wait for
 * it at most RELAY_SETTLE_MS and only once the worker itself has exited.
 * EPIPE: after its budget the relay keeps draining instead of exiting, so a writer never
 * meets a closed pipe while the relay lives. If the relay is killed, the next write to
 * fd 2 fails with EPIPE; the Fabric worker ignores that (capCapturedStderr), while a
 * custom worker sees what it would see with any closed stderr.
 * Windows: the relay is `<runtime> -e <script>` spawned without a shell. A runtime that
 * is a .cmd/.bat shim cannot be spawned that way (EINVAL); the relay is then skipped and
 * this attempt's stderr is discarded. The Windows relay opens the file only per chunk, so
 * it never holds a handle that would block renaming the live run directory. An open that
 * fails during such a rename is retried with the next chunk and at end of input; a chunk
 * that arrives after the rename completed finds the old path gone and is dropped, since the
 * relay cannot follow the moved directory (what was appended earlier moved with it).
 */
const POSIX_RELAY = '"$3" -c "$1" >> "$2"; exec "$4" > /dev/null';
let posixTools: { head: string; cat: string } | undefined;
/** Absolute tools, independent of the child's (possibly empty) PATH. Without them the
 * relay could exit early and the worker would write into a closed pipe. */
const relayTools = (): { head: string; cat: string } | undefined => {
  if (posixTools) return posixTools;
  const directories = ["/usr/bin", "/bin", ...(process.env.PATH ?? "").split(path.delimiter).filter(path.isAbsolute)];
  const find = (name: string): string | undefined => directories.map(directory => path.join(directory, name)).find(file => {
    try { fs.accessSync(file, fs.constants.X_OK); return fs.statSync(file).isFile(); } catch { return false; }
  });
  const head = find("head");
  const cat = find("cat");
  return head && cat ? posixTools = { head, cat } : undefined;
};
/** The Windows relay program, exported so a test can run it as the real `node -e` process. */
export const WORKER_STDERR_SCRIPT_RELAY = [
  "const fs = require(\"node:fs\");",
  "let left = Number(process.env.FABRIC_STDERR_RELAY_LIMIT);",
  "const file = process.env.FABRIC_STDERR_RELAY_FILE;",
  // An open can fail while the run directory is being renamed (Windows: EBUSY/EPERM). The chunk is then held, within
  // the same byte budget, and goes out first with the next chunk or at end of input; nothing sleeps.
  "let held = [];",
  // Written bytes are dropped from the held chunk as they land, so a failure after a partial write never replays them.
  "const flush = () => { if (!held.length) return; let data = Buffer.concat(held); held = [data]; let fd; try { fd = fs.openSync(file, \"a\"); while (data.length) { data = data.subarray(fs.writeSync(fd, data)); held = [data]; } held = []; } catch {} finally { if (fd !== undefined) try { fs.closeSync(fd); } catch {} } };",
  "process.stdin.on(\"data\", chunk => { if (left > 0) { const part = chunk.subarray(0, left); left -= part.length; held.push(part); flush(); } });",
  "process.stdin.on(\"end\", flush);",
].join("\n");

/** The relay is not a worker launch. It starts through its own handle on the built-in
 * module, so code that observes or intercepts worker spawns (custody probes, recorded
 * launches) still sees exactly one launch per attempt. */
const relaySpawn = (...args: Parameters<typeof import("node:child_process").spawn>): ChildProcess =>
  process.getBuiltinModule("node:child_process").spawn(...args);

type Relay = { budget: number; exited: Promise<void> };
/** Relays still able to write, per file. Their whole budget stays reserved until they exit. */
const liveRelays = new Map<string, Set<Relay>>();

const reserved = (file: string): number => {
  let total = 0;
  for (const relay of liveRelays.get(file) ?? []) total += relay.budget;
  return total;
};

/** Resolve once earlier relays for this file drained (bounded), so a retry sees their bytes. */
export const workerStderrSettled = async (file: string): Promise<void> => {
  const pending = [...liveRelays.get(file) ?? []].map(relay => relay.exited);
  if (!pending.length) return;
  let timer: ReturnType<typeof setTimeout> | undefined;
  await Promise.race([
    Promise.all(pending),
    new Promise<void>(resolve => { timer = setTimeout(resolve, RELAY_SETTLE_MS); timer.unref?.(); }),
  ]);
  clearTimeout(timer);
};

export interface CapturedStderr {
  /** The child's stderr slot: the relay's input pipe, or "ignore" once the budget is spent. */
  readonly stdio: Writable | "ignore";
  /** Spawn the child, then always drop the launcher's copy of the pipe: only the child holds it. */
  during<T>(launch: () => T): T;
  /** The run's budget was already spent: this attempt's stderr is not kept at all. */
  readonly budgetSpent?: true;
}

const ignored: CapturedStderr = { stdio: "ignore", during: launch => launch() };
const spent: CapturedStderr = { ...ignored, budgetSpent: true };

/** Launcher side, synchronous so it never widens the authorization-to-spawn window. */
export const captureWorkerStderr = (file: string | undefined, environment: NodeJS.ProcessEnv, runtime: string): CapturedStderr => {
  // Bun's child_process cannot hand one child's pipe to another: keep stderr discarded there.
  if (!file || typeof process.versions.bun === "string") return ignored;
  let size: number;
  try {
    const fd = fs.openSync(file, fs.constants.O_WRONLY | fs.constants.O_APPEND | fs.constants.O_CREAT, 0o600);
    try { size = fs.fstatSync(fd).size; } finally { fs.closeSync(fd); }
  } catch {
    return ignored;
  }
  // Bytes already written plus every live relay's full budget: never more than the run budget.
  const budget = WORKER_STDERR_MAX_BYTES - size - reserved(file);
  if (budget <= 0) return spent;
  const tools = process.platform === "win32" ? undefined : relayTools();
  if (process.platform !== "win32" && !tools) return ignored;
  let relay: ChildProcess;
  try {
    relay = !tools
      ? relaySpawn(runtime, ["-e", WORKER_STDERR_SCRIPT_RELAY], {
          stdio: ["pipe", "ignore", "ignore"], windowsHide: true,
          env: { ...process.env, FABRIC_STDERR_RELAY_FILE: file, FABRIC_STDERR_RELAY_LIMIT: String(budget) },
        })
      : relaySpawn("/bin/sh", ["-c", POSIX_RELAY, "fabric-worker-stderr", String(budget), file, tools.head, tools.cat], {
          stdio: ["pipe", "ignore", "ignore"], detached: true,
        });
  } catch {
    return ignored;
  }
  const input = relay.stdin;
  if (!input || !relay.pid) {
    input?.destroy();
    relay.once("error", () => undefined);
    return ignored;
  }
  input.on("error", () => undefined);
  const entry: Relay = { budget, exited: Promise.resolve() };
  entry.exited = new Promise<void>(resolve => {
    const done = (): void => {
      const live = liveRelays.get(file);
      live?.delete(entry);
      if (live && !live.size) liveRelays.delete(file);
      resolve();
    };
    relay.once("exit", done);
    relay.once("error", done);
  });
  let live = liveRelays.get(file);
  if (!live) liveRelays.set(file, live = new Set());
  live.add(entry);
  relay.unref();
  environment[WORKER_STDERR_LIMIT_ENV] = String(budget);
  return {
    stdio: input,
    during: launch => { try { return launch(); } finally { input.destroy(); } },
  };
};

/** Bounded tail of the captured worker stderr; empty when absent or unreadable. */
export const readWorkerStderrTail = (file: string, bytes = TAIL_BYTES): string => {
  let fd: number | undefined;
  try {
    fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK);
    const size = fs.fstatSync(fd).size;
    const length = Math.min(size, bytes);
    const buffer = Buffer.alloc(length);
    const read = fs.readSync(fd, buffer, 0, length, size - length);
    return buffer.toString("utf8", 0, read);
  } catch {
    return "";
  } finally {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch { /* diagnostic only */ } }
  }
};

/** The tail for a transport handle. Only after the worker exited does it wait (bounded)
 * for the relays to drain, so a just-exited worker's last lines are included; a worker
 * that is still alive (e.g. a run whose contact was lost) is read at once, never waited on.
 * When this attempt's stderr was not kept, an earlier attempt's tail is labelled as such. */
export const readCapturedWorkerStderr = async (
  file: string,
  options: { workerExited: boolean; budgetSpent?: boolean },
): Promise<string> => {
  if (options.workerExited) await workerStderrSettled(file);
  const tail = readWorkerStderrTail(file);
  return options.budgetSpent && tail.trim()
    ? `[this attempt's stderr was not kept: the run's ${WORKER_STDERR_MAX_BYTES / 1024} KiB stderr budget is spent; earlier attempts:]\n${tail}`
    : tail;
};

/** In the worker: stop writing past the launcher's remaining budget (the relay enforces it
 * regardless) and never die on a closed capture pipe.
 * Removes the variable so the worker's own children never inherit it. */
export const capCapturedStderr = (environment: NodeJS.ProcessEnv = process.env): void => {
  const limit = Number(environment[WORKER_STDERR_LIMIT_ENV]);
  delete environment[WORKER_STDERR_LIMIT_ENV];
  if (!Number.isSafeInteger(limit) || limit <= 0) return;
  process.stderr.on("error", () => undefined);
  let used = 0;
  let truncated = false;
  const write = process.stderr.write.bind(process.stderr) as (...args: unknown[]) => boolean;
  process.stderr.write = ((chunk: unknown, ...rest: unknown[]) => {
    const size = typeof chunk === "string" ? Buffer.byteLength(chunk) : (chunk as Uint8Array | undefined)?.byteLength ?? 0;
    if (used + size <= limit) {
      used += size;
      return write(chunk, ...rest);
    }
    const callback = rest.find(value => typeof value === "function") as (() => void) | undefined;
    if (!truncated) {
      truncated = true;
      return write("[pi-fabric] worker stderr limit reached; further output is in the run log\n", callback);
    }
    if (callback) queueMicrotask(callback);
    return true;
  }) as typeof process.stderr.write;
};
