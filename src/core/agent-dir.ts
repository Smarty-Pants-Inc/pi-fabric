import fs, { existsSync } from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { format } from "node:util";

// Local mirror of `getAgentDir` from @earendil-works/pi-coding-agent (0.84.2).
// Kept identical so Fabric resolves the same config directory without
// importing the host package during extension load.

const ENV_AGENT_DIR = "PI_CODING_AGENT_DIR";
export const CONFIG_DIR_NAME = ".pi";

const expandEnvDir = (envDir: string): string => {
  if (/^file:\/\//.test(envDir)) return fileURLToPath(envDir);
  if (envDir === "~") return homedir();
  if (envDir.startsWith("~/") || (process.platform === "win32" && envDir.startsWith("~\\"))) {
    return path.join(homedir(), envDir.slice(2));
  }
  return envDir;
};

export const resolveAgentDir = (envDir = process.env[ENV_AGENT_DIR]): string => {
  if (envDir) return expandEnvDir(envDir);
  return path.join(homedir(), CONFIG_DIR_NAME, "agent");
};

// Keep this live settings check in the existing core chunk to avoid another eager startup chunk.
/** Only an explicit zero, with no disable file, opts out of alpha mode. */
export function alphaModeEnabled(
  env: Readonly<Record<string, string | undefined>> = process.env,
): boolean {
  const disabled = existsSync(path.join(homedir(), ".config/smarty/bash-guard.disabled"));
  return env.SMARTY_ALPHA !== "0" || disabled;
}

// Shared with self-reload and the release census. Kept in this existing cheap core module so
// code splitting does not create an additional eager startup chunk for release selectors.
export const SELF_RELOAD_COMMAND = "fabric-release-reload";

const isFabricPackage = (root: string): boolean => {
  try {
    return (JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8")) as { name?: unknown }).name === "pi-fabric";
  } catch {
    return false;
  }
};

const real = (value: string): string => {
  try { return fs.realpathSync(value); } catch { return path.resolve(value); }
};

/** The Fabric package root this code loaded from: the nearest pi-fabric package.json above it. */
export const loadedFabricRoot = (moduleUrl: string): string | undefined => {
  let directory: string;
  try { directory = path.dirname(fileURLToPath(moduleUrl)); } catch { return undefined; }
  for (;;) {
    if (isFabricPackage(directory)) return real(directory);
    const parent = path.dirname(directory);
    if (parent === directory) return undefined;
    directory = parent;
  }
};

/** The local Fabric package the profile's settings.json activates, if exactly one. */
export const activeFabricRoot = (settingsPath: string): string | undefined => {
  let packages: unknown;
  try {
    packages = (JSON.parse(fs.readFileSync(settingsPath, "utf8")) as { packages?: unknown }).packages;
  } catch {
    return undefined;
  }
  if (!Array.isArray(packages)) return undefined;
  const base = path.dirname(settingsPath);
  const roots = packages.flatMap((entry) => {
    const source = typeof entry === "string" ? entry : (entry as { source?: unknown } | null)?.source;
    if (typeof source !== "string" || /^(npm|git|https?):/.test(source)) return [];
    const expanded = source.startsWith("~/") ? path.join(process.env.HOME ?? "", source.slice(2)) : source;
    const root = path.resolve(base, expanded);
    return isFabricPackage(root) ? [real(root)] : [];
  });
  return roots.length === 1 ? roots[0] : undefined;
};

export const releaseLabel = (root: string): string => path.basename(root);

// Profile-scoped diagnostics share this existing core entry, as release selectors do,
// to avoid a separate eager shared chunk. The normal file sink remains first-use lazy.
export const DIAGNOSTICS_MAX_BYTES = 1024 * 1024;
type Level = "warning" | "error" | "info";
type QueuedLine = { id: string | undefined; line: string; bytes: number };
let sessionId: string | undefined;
let pending: QueuedLine[] = [];
let pendingBytes = 0;
let draining: Promise<void> | undefined;
let exitFlushRegistered = false;

export const isPrincipalDiagnostics = (): boolean => process.env.SMARTY_ROLE?.startsWith("org-agent") === true;
let terminalOwnedByUi = false;
type DeferredTerminalDiagnostic =
  | { kind: "log"; level: "warning" | "error"; source: string; args: unknown[] }
  | { kind: "consoleWarn"; source: string; args: unknown[] }
  | { kind: "stderr"; source: string; text: string }
  | { kind: "consoleStderr"; source: string; text: string };
const MAX_DEFERRED_TERMINAL_DIAGNOSTICS = 200;
let deferUntilTerminalOwned = false;
let deferredTerminalDiagnostics: DeferredTerminalDiagnostic[] = [];
let droppedDeferredTerminalDiagnostics = 0;
/** Extension setup runs before session_start says whether an interactive TUI owns the terminal. Hold
 * terminal diagnostics for that short window instead of guessing, then replay them through the known route. */
let deferredExitFlushRegistered = false;
export const deferDiagnosticsUntilTerminalOwned = (): void => {
  deferUntilTerminalOwned = true;
  // Only a deferring process can hold rows; register the exit flush then, never at import.
  if (deferredExitFlushRegistered || typeof process.prependListener !== "function") return;
  deferredExitFlushRegistered = true;
  process.prependListener("exit", () => flushDeferredDiagnosticsOnExit());
};
const holdTerminalDiagnostic = (row: DeferredTerminalDiagnostic): void => {
  if (deferredTerminalDiagnostics.length >= MAX_DEFERRED_TERMINAL_DIAGNOSTICS) {
    droppedDeferredTerminalDiagnostics += 1;
    return;
  }
  deferredTerminalDiagnostics.push(row);
};
const takeDeferredTerminalDiagnostics = (): DeferredTerminalDiagnostic[] => {
  const held = deferredTerminalDiagnostics;
  deferredTerminalDiagnostics = [];
  const dropped = droppedDeferredTerminalDiagnostics;
  droppedDeferredTerminalDiagnostics = 0;
  if (dropped > 0) {
    held.push({ kind: "log", level: "warning", source: "src/core/agent-dir.ts",
      args: [`[pi-fabric] dropped ${dropped} deferred terminal diagnostic warning(s): `
        + `held limit ${MAX_DEFERRED_TERMINAL_DIAGNOSTICS} reached before session_start`] });
  }
  return held;
};
const writeConsoleWarn = (source: string, args: unknown[]): void => {
  if (!terminalOwnedByUi) { console.warn(...args); return; }
  try { enqueue("warning", source, format(...args)); } catch {}
};
const writeConsoleStderr = (source: string, text: string): void => {
  if (!terminalOwnedByUi) { process.stderr.write(text); return; }
  try { enqueue("warning", source, text); } catch {}
};
/** An interactive TUI owns the terminal. A raw console write lands outside its frame, is never repainted and
 * stays on screen long after its condition clears, so a stale alarm reads as live. Divert to the private log. */
export const setDiagnosticsTerminalOwned = (owned: boolean): void => {
  terminalOwnedByUi = owned;
  if (!deferUntilTerminalOwned) return;
  deferUntilTerminalOwned = false;
  const held = takeDeferredTerminalDiagnostics();
  for (const row of held) {
    if (row.kind === "log") log(row.level, row.source, row.args);
    else if (row.kind === "consoleWarn") writeConsoleWarn(row.source, row.args);
    else if (row.kind === "stderr") {
      if (divertDiagnostics()) log("warning", row.source, [row.text]);
      else process.stderr.write(row.text);
    } else writeConsoleStderr(row.source, row.text);
  }
};
/** Process exit before session_start still owes the operator those startup warnings. Terminal ownership
 * is unknown and the process is leaving, so raw stderr is safe; a principal's rows go to its private log. */
const flushDeferredDiagnosticsOnExit = (): void => {
  if (!deferUntilTerminalOwned) return;
  deferUntilTerminalOwned = false;
  const held = takeDeferredTerminalDiagnostics();
  if (divertDiagnostics()) {
    for (const row of held) {
      const level = row.kind === "log" ? row.level : "warning";
      try { enqueue(level, row.source, row.kind === "log" || row.kind === "consoleWarn" ? format(...row.args) : row.text); } catch {}
    }
    // An exit listener added during this emission would not run: write the private log synchronously now.
    for (const row of pending) {
      try { appendDiagnosticSync(row.id ?? `process-${process.pid}`, row.line, row.bytes); } catch {}
    }
    pending = [];
    pendingBytes = 0;
    return;
  }
  // Synchronous writes: an exiting process may not drain an asynchronous stderr stream.
  for (const row of held) {
    const text = row.kind === "log" || row.kind === "consoleWarn" ? `${format(...row.args)}\n` : row.text;
    try { fs.writeSync(2, text); } catch {}
  }
};
const divertDiagnostics = (): boolean => terminalOwnedByUi || isPrincipalDiagnostics();
/** Background progress stays quiet; an owed Main return failure must remain visible. */
export const setPrewalkStatus = (
  context: { ui: { setStatus(key: string, text: string | undefined): void } },
  text: string | undefined,
  options: { returnFailure?: {
    model: string;
    reason: "model unavailable" | "authentication failed" | "policy refused";
  } } = {},
): void => {
  if (!isPrincipalDiagnostics()) {
    context.ui.setStatus("fabric-prewalk", text);
    return;
  }
  const failure = options.returnFailure;
  // Render only the captured model and a fixed reason, never a provider error.
  const model = failure?.model.replace(/[\u0000-\u001f\u007f-\u009f]/g, " ").trim() || "unknown model";
  context.ui.setStatus("fabric-prewalk", failure
    ? `RETURN FAILURE → ${model}: ${failure.reason} (Main remains on executor)`
    : undefined);
};

export const fabricDiagnosticsFile = (id: string): string =>
  path.join(resolveAgentDir(), "fabric", "diagnostics", `${encodeURIComponent(id)}.jsonl`);

/** Minimal synchronous fallback used only by process.exit; the normal sink stays in diagnostics-log.js. */
export const appendDiagnosticSync = (id: string, line: string, bytes: number): void => {
  let fd: number | undefined;
  try {
    const file = fabricDiagnosticsFile(id);
    fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
    fd = fs.openSync(file, fs.constants.O_CREAT | fs.constants.O_APPEND | fs.constants.O_WRONLY | (fs.constants.O_NOFOLLOW ?? 0), 0o600);
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || stat.nlink !== 1) return;
    fs.fchmodSync(fd, 0o600);
    if (stat.size + bytes > DIAGNOSTICS_MAX_BYTES) {
      fs.closeSync(fd);
      fd = undefined;
      fs.renameSync(file, `${file}.1`);
      fd = fs.openSync(file, fs.constants.O_CREAT | fs.constants.O_EXCL | fs.constants.O_WRONLY, 0o600);
    }
    fs.appendFileSync(fd, line);
  } catch {
    // A failed diagnostic write must not break the operation or reach the principal's pane.
  } finally {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch {} }
  }
};

const drain = (): void => {
  if (draining || !pending.some(row => row.id)) return;
  // Actual first diverted diagnostic, never registration or an idle lifecycle hook.
  draining = import("./diagnostics-log.js").then(({ appendDiagnostic }) => {
    pendingBytes = 0;
    for (const row of pending.splice(0)) {
      if (row.id) appendDiagnostic(row.id, row.line, row.bytes);
      else { pending.push(row); pendingBytes += row.bytes; }
    }
  }).then(() => {
    draining = undefined;
    drain(); // Include lines queued between the import's resolution and this continuation.
  }, () => {
    // Keep the bounded queue for a future diagnostic to retry; never fall back to the pane.
    draining = undefined;
  });
};

const enqueue = (level: Level, source: string, message: string): void => {
  // JSON escaping expands each character at most sixfold, still below the file cap.
  const line = `${JSON.stringify({ at: new Date().toISOString(), level,
    source: source.slice(0, 1024), message: message.slice(0, 64 * 1024) })}\n`;
  const bytes = Buffer.byteLength(line);
  while (pending.length && pendingBytes + bytes > DIAGNOSTICS_MAX_BYTES) pendingBytes -= pending.shift()!.bytes;
  // Principals keep pre-session rows bindable; sessionless workers persist at first use.
  pending.push({ id: sessionId ?? (process.env.PI_FABRIC_SESSION_ID?.trim() ||
    (isPrincipalDiagnostics() ? undefined : `process-${process.pid}`)), line, bytes });
  pendingBytes += bytes;
  if (!exitFlushRegistered) {
    exitFlushRegistered = true;
    // An exit handler cannot await the lazy import. Use the same bounded, private writer.
    process.once("exit", () => {
      for (const row of pending) appendDiagnosticSync(row.id ?? `process-${process.pid}`, row.line, row.bytes);
      pending = [];
      pendingBytes = 0;
    });
  }
  drain();
};

export const configureFabricDiagnostics = (id: string): void => {
  if (!id) return;
  sessionId = id;
  for (const row of pending) row.id ??= id;
  drain();
};

/** Log-only internal diagnostic for every role; never falls back to console or UI. */
export const logDiagnostic = (source: string, message: string, level: Level = "warning"): void => {
  try { enqueue(level, source, message); } catch {}
};

/** Await already-requested writes for checks/shutdown; does not activate an idle sink. */
export const flushFabricDiagnostics = async (): Promise<void> => { while (draining) await draining; };

const log = (level: "warning" | "error", source: string, args: unknown[]): void => {
  if (deferUntilTerminalOwned) { holdTerminalDiagnostic({ kind: "log", level, source, args }); return; }
  if (!divertDiagnostics()) {
    if (level === "warning") console.warn(...args);
    else console.error(...args);
    return;
  }
  try { enqueue(level, source, format(...args)); } catch {}
};

/** Whether a diagnostics.warn/error line is written to this process's stderr (not diverted to the private log). */
export const diagnosticsReachStderr = (): boolean => !divertDiagnostics();

export const diagnostics = {
  warn: (source: string, ...args: unknown[]): void => log("warning", source, args),
  /** A warning that used to be a direct console.warn. It keeps that stderr destination (a headless resident's
   * captured child log, a journal-backed stderr, a CI log) and is diverted only while an interactive TUI owns
   * the terminal, where a raw write would land outside the frame and never be repainted. */
  consoleWarn: (source: string, ...args: unknown[]): void => {
    if (deferUntilTerminalOwned) { holdTerminalDiagnostic({ kind: "consoleWarn", source, args }); return; }
    writeConsoleWarn(source, args);
  },
  /** Raw stderr that must bypass application console spies. It keeps that stderr destination and is diverted
   * only while an interactive TUI owns the terminal. */
  consoleStderr: (source: string, text: string): void => {
    if (deferUntilTerminalOwned) { holdTerminalDiagnostic({ kind: "consoleStderr", source, text }); return; }
    writeConsoleStderr(source, text);
  },
  error: (source: string, ...args: unknown[]): void => log("error", source, args),
  stderr: (source: string, text: string): void => {
    if (deferUntilTerminalOwned) { holdTerminalDiagnostic({ kind: "stderr", source, text }); return; }
    if (divertDiagnostics()) log("warning", source, [text]);
    else process.stderr.write(text);
  },
};

/** Internal notifications are private by default; explicit command/approval feedback stays visible. */
export const notifyDiagnostic = (
  context: { ui: { notify(message: string, level?: Level): void }; sessionManager?: { getSessionId?(): string } },
  source: string,
  message: string,
  level: Level = "warning",
  options: { principalVisible?: boolean } = {},
): void => {
  if (!isPrincipalDiagnostics() || options.principalVisible === true) {
    context.ui.notify(message, level);
    return;
  }
  try {
    const id = context.sessionManager?.getSessionId?.();
    if (id) configureFabricDiagnostics(id);
    enqueue(level, source, message);
  } catch {}
};

// Own-turn notices may be observed both at turn_end and agent_settled. Keep the de-duplication
// state on the resident Pi object so the two hooks share one marker without making actor notices
// globally visible. A new input/run/session clears the marker at the owning call site.
type PrincipalNoticeState = { sessionId: string | undefined; keys: Set<string> };
const PRINCIPAL_NOTICE_STATE = Symbol.for("pi-fabric.principal-notice-state.v1");
const principalNoticeStates = (): WeakMap<object, PrincipalNoticeState> =>
  ((globalThis as Record<symbol, unknown>)[PRINCIPAL_NOTICE_STATE] ??= new WeakMap<object, PrincipalNoticeState>()) as WeakMap<object, PrincipalNoticeState>;

const principalNoticeState = (
  owner: object,
  context: { sessionManager?: { getSessionId?(): string } },
): PrincipalNoticeState => {
  const states = principalNoticeStates();
  const sessionId = context.sessionManager?.getSessionId?.();
  let state = states.get(owner);
  if (!state || state.sessionId !== sessionId) {
    state = { sessionId, keys: new Set<string>() };
    states.set(owner, state);
  }
  return state;
};

/** Clear own-turn visible notice markers at a real new run/input/session boundary. */
export const resetPrincipalDiagnosticTurn = (
  owner: object,
  context: { sessionManager?: { getSessionId?(): string } },
): void => { principalNoticeState(owner, context).keys.clear(); };

/** Show one allowlisted own-turn notice, shared by Main's turn_end and settlement fallback. */
export const notifyPrincipalDiagnosticOnce = (
  owner: object,
  context: { ui: { notify(message: string, level?: Level): void }; sessionManager?: { getSessionId?(): string } },
  key: string,
  message: string,
  level: Level = "warning",
): boolean => {
  const state = principalNoticeState(owner, context);
  if (state.keys.has(key)) return false;
  try {
    context.ui.notify(message, level);
    state.keys.add(key);
    return true;
  } catch {
    return false;
  }
};
