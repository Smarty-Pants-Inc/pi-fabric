import fs from "node:fs";

/** The worker's own stderr, kept beside its run log for failures before a status record exists. */
export const WORKER_STDERR_FILE = "worker-stderr.log";
/** Launcher-set byte budget for that file; the worker enforces it once its code is running. */
export const WORKER_STDERR_LIMIT_ENV = "FABRIC_WORKER_STDERR_LIMIT";
export const WORKER_STDERR_MAX_BYTES = 64 * 1024;
const TAIL_BYTES = 4 * 1024;

/** Launcher side: an append descriptor for the child's stderr, or "ignore" when it cannot be opened.
 * The caller closes a numeric descriptor once the child is spawned. */
export const openCapturedStderr = (file: string | undefined, environment: NodeJS.ProcessEnv): number | "ignore" => {
  if (!file) return "ignore";
  try {
    const fd = fs.openSync(file, fs.constants.O_WRONLY | fs.constants.O_APPEND | fs.constants.O_CREAT, 0o600);
    environment[WORKER_STDERR_LIMIT_ENV] = String(WORKER_STDERR_MAX_BYTES);
    return fd;
  } catch {
    return "ignore";
  }
};

export const closeCapturedStderr = (stderr: number | "ignore"): void => {
  if (typeof stderr === "number") { try { fs.closeSync(stderr); } catch { /* the child holds its own copy */ } }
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

/** In the worker: stop writing to a launcher-captured stderr file past its budget.
 * Removes the variable so the worker's own children never inherit it. */
export const capCapturedStderr = (environment: NodeJS.ProcessEnv = process.env): void => {
  const limit = Number(environment[WORKER_STDERR_LIMIT_ENV]);
  delete environment[WORKER_STDERR_LIMIT_ENV];
  if (!Number.isSafeInteger(limit) || limit <= 0) return;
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
