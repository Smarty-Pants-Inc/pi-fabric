import fs from "node:fs";
import { detachedPreview } from "../core/preview.js";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { readPiSessionHeader } from "../core/pi-session-header.js";
import { syncDirectoryChain } from "../core/atomic-write.js";

const record = (value: unknown): Record<string, unknown> | undefined =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
const excerpt = (text: string, cap: number): string => text.length <= cap ? text :
  `${detachedPreview(text, Math.floor(cap / 2))}\n[excerpt omitted]\n${detachedPreview(text.slice(-Math.floor(cap / 2)), text.length)}`;

/** Recovery is deliberately extractive, not a new inferred objective or authorization. */
export function summarizeActorState(messages: unknown[], maxChars = 16_384): string {
  const lines: string[] = [];
  for (const value of messages.slice(-12)) {
    const message = record(value);
    if (!message || message.role === "system") continue; // persona is supplied anew by the worker
    let text = typeof message.content === "string" ? message.content : "";
    if (Array.isArray(message.content)) text = message.content.slice(-8).map(value => {
      const block = record(value);
      if (block?.type === "text" && typeof block.text === "string") return excerpt(block.text, 1024);
      if (block?.type === "toolCall") return `Tool ${String(block.name)}: ${excerpt(JSON.stringify(block.arguments) ?? "", 512)}`;
      return ""; // no image/base64 data or hidden reasoning in a reseed
    }).filter(Boolean).join("\n");
    if (typeof message.summary === "string") text = message.summary;
    if (text) lines.push(`${String(message.role)}: ${excerpt(text, 1200)}`);
  }
  return excerpt(lines.join("\n\n"), Math.max(0, maxChars));
}

/** Oversized RPC histories need a bounded local fallback; never read the whole journal.
 * Project only the known suffix of the native active parent chain. Earlier entries
 * are deliberately unavailable, not inferred from raw append order. Context edits
 * and the latest compaction have the same visibility rules as native Pi; when a
 * retained-range boundary is outside this suffix, exclude the uncertain range.
 */
function recentJournalState(file: string): string {
  const fd = fs.openSync(file, "r");
  try {
    const size = fs.fstatSync(fd).size;
    const offset = Math.max(0, size - 65_536);
    const bytes = Buffer.alloc(size - offset);
    const count = fs.readSync(fd, bytes, 0, bytes.length, offset);
    const lines = bytes.subarray(0, count).toString("utf8").split("\n");
    if (offset) lines.shift(); // partial leading record (possibly a giant tool output)
    const entries: Array<Record<string, unknown>> = [];
    const byId = new Map<string, number>();
    for (const line of lines) {
      let entry: Record<string, unknown> | undefined;
      try { entry = record(JSON.parse(line)); } catch { continue; } // native skips malformed records
      if (!entry || entry.type === "session") continue;
      if (typeof entry.id !== "string" || !entry.id || byId.has(entry.id) ||
          (entry.parentId !== null && typeof entry.parentId !== "string")) return "";
      byId.set(entry.id, entries.length);
      entries.push(entry);
    }
    const active: Array<Record<string, unknown>> = [];
    let index: number | undefined = entries.length - 1;
    while (index !== undefined && index >= 0) {
      const entry: Record<string, unknown> = entries[index]!;
      active.push(entry);
      const parent: number | undefined = typeof entry.parentId === "string" ? byId.get(entry.parentId) : undefined;
      if (parent !== undefined && parent >= index) return ""; // ambiguous/cyclic history
      index = parent;
    }
    active.reverse();
    let visible = active;
    let compactionIndex = -1;
    for (let i = 0; i < active.length; i++) if (active[i]!.type === "compaction") compactionIndex = i;
    if (compactionIndex >= 0) {
      const compaction = active[compactionIndex]!;
      const firstKept = active.findIndex(entry => entry.id === compaction.firstKeptEntryId);
      visible = [compaction,
        ...(firstKept >= 0 && firstKept < compactionIndex ? active.slice(firstKept, compactionIndex) : []),
        ...active.slice(compactionIndex + 1)];
    }
    const edits = new Map<unknown, unknown>();
    for (const entry of visible) if (entry.type === "context_edit") edits.set(entry.targetId, entry.replacement);
    const messages: unknown[] = [];
    for (const entry of visible) {
      if (entry.type === "message" || entry.type === "custom_message") {
        const message = entry.type === "message" ? record(entry.message) : { role: "custom", content: entry.content };
        if (!message) continue;
        if (edits.has(entry.id) && ["user", "assistant", "toolResult", "custom"].includes(String(message.role))) {
          const replacement = record(edits.get(entry.id));
          if (!replacement || !("content" in replacement)) continue; // null omits, invalid cannot establish visibility
          messages.push({ ...message, content: replacement.content });
        } else messages.push(message);
      } else if (entry.type === "compaction" && entry === visible[0]) {
        messages.push({ role: "compactionSummary", summary: entry.summary });
      } else if (entry.type === "branch_summary") {
        messages.push({ role: "branchSummary", summary: entry.summary });
      }
    }
    return summarizeActorState(messages);
  } finally { fs.closeSync(fd); }
}

const RESEED_ARCHIVE_SUFFIX = ".context-reseed.bak";
const RESEED_CANDIDATE_SUFFIX = ".context-reseed.tmp";
const RESEED_QUARANTINE_SUFFIX = ".context-reseed.quarantine";
const RENAME_RETRY_CODES = new Set(["EPERM", "EACCES", "EBUSY"]);
const codeOf = (error: unknown): string | undefined =>
  typeof error === "object" && error !== null && "code" in error
    ? String((error as { code?: unknown }).code) : undefined;

/** Backups keep the original trace inode under `<file>.<sessionId>.context-reseed.bak`. */
const archiveSessionId = (file: string, archive: string): string | undefined => {
  const prefix = `${path.basename(file)}.`;
  const name = path.basename(archive);
  if (!name.startsWith(prefix) || !name.endsWith(RESEED_ARCHIVE_SUFFIX)) return undefined;
  const id = name.slice(prefix.length, name.length - RESEED_ARCHIVE_SUFFIX.length);
  return id || undefined;
};

const listReseedArchives = (file: string): string[] => {
  const directory = path.dirname(file);
  const prefix = `${path.basename(file)}.`;
  let names: string[];
  try { names = fs.readdirSync(directory); }
  catch (error) { if (codeOf(error) === "ENOENT") return []; throw error; }
  return names.filter(name => name.startsWith(prefix) && name.endsWith(RESEED_ARCHIVE_SUFFIX))
    .map(name => path.join(directory, name));
};

/** Pick a fresh backup name. Never reuse an existing backup (today's COPYFILE_EXCL rule). */
const freshArchive = (file: string): { sessionId: string; archived: string } => {
  for (;;) {
    const sessionId = randomUUID();
    const archived = `${file}.${sessionId}${RESEED_ARCHIVE_SUFFIX}`;
    if (fs.lstatSync(archived, { throwIfNoEntry: false })) continue;
    return { sessionId, archived };
  }
};

/** After a crash between the rename and the publication the live path is absent and the
 * backup is the original inode. The newest reseed backup is the one that was moved aside. */
const newestReseedArchive = (file: string): string | undefined => {
  let newest: { archive: string; mtime: number; ctime: number } | undefined;
  for (const archive of listReseedArchives(file)) {
    let stat: fs.Stats;
    try { stat = fs.lstatSync(archive); } catch { continue; }
    if (!stat.isFile()) continue;
    if (!newest || stat.mtimeMs > newest.mtime ||
        (stat.mtimeMs === newest.mtime && stat.ctimeMs > newest.ctime)) {
      newest = { archive, mtime: stat.mtimeMs, ctime: stat.ctimeMs };
    }
  }
  return newest?.archive;
};

/** A reset or a malformed-trace repair also moves the live trace aside (`<file>.<stamp>.bak`,
 * `.orphan-noheader.bak`) before it writes a fresh header. If that backup is newer than the
 * reseed backup, the live path is absent because of the reset, not the reseed: recovering
 * would bring back the conversation the reset ended. Recover only when the reseed backup is
 * the newest backup of any kind. */
const newestBackupIsReseed = (file: string, reseed: string): boolean => {
  const directory = path.dirname(file);
  const prefix = `${path.basename(file)}.`;
  let held: fs.Stats;
  try { held = fs.lstatSync(reseed); } catch { return false; }
  for (const name of fs.readdirSync(directory)) {
    if (!name.startsWith(prefix) || !name.endsWith(".bak")) continue;
    const other = path.join(directory, name);
    if (other === reseed) continue;
    let stat: fs.Stats;
    try { stat = fs.lstatSync(other); } catch { continue; }
    if (!stat.isFile()) continue;
    if (stat.mtimeMs > held.mtimeMs || (stat.mtimeMs === held.mtimeMs && stat.ctimeMs > held.ctimeMs)) return false;
  }
  return true;
};

/** Same-directory rename of the original trace; retry only transient Windows sharing failures. */
const moveOriginalAside = (file: string, archived: string): void => {
  for (let attempt = 1; ; attempt++) {
    try { fs.renameSync(file, archived); return; }
    catch (error) {
      const code = codeOf(error);
      if (attempt >= 8 || code === undefined || !RENAME_RETRY_CODES.has(code)) throw error;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 25 * attempt);
    }
  }
};

/** A candidate that failed before or after link was visible under its private name. Keep it
 * as quarantine evidence: rename it aside, never unlink it, and preserve the original error. */
const quarantineCandidate = (candidate: string): void => {
  try {
    if (!fs.lstatSync(candidate, { throwIfNoEntry: false })) return;
    const quarantine = `${candidate.slice(0, -RESEED_CANDIDATE_SUFFIX.length)}${RESEED_QUARANTINE_SUFFIX}`;
    fs.renameSync(candidate, quarantine);
    try { syncDirectoryChain(path.dirname(candidate)); } catch { /* preserve the caller's failure */ }
  } catch { /* leave the candidate in place rather than unlink evidence */ }
};

/** Stage the replacement live trace in a private same-directory candidate, fsync it, then
 * publish by hard link only while the live path is absent, and remove the candidate name.
 * link() fails atomically with EEXIST instead of replacing a concurrently published journal;
 * an exclusive check followed by rename would race and rename would overwrite the winner.
 * The backup remains the original inode; a failed candidate is quarantined, never unlinked. */
const publishReseededSession = (file: string, contents: string): void => {
  const directory = path.dirname(file);
  const candidate = `${file}.${randomUUID()}${RESEED_CANDIDATE_SUFFIX}`;
  let fd: number | undefined;
  let candidateVisible = false;
  try {
    fd = fs.openSync(candidate, "wx", 0o600);
    candidateVisible = true;
    fs.writeFileSync(fd, contents, { encoding: "utf8" });
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;
    fs.linkSync(candidate, file);
    fs.unlinkSync(candidate);
    candidateVisible = false;
    syncDirectoryChain(directory);
  } catch (error) {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch { /* already closed */ } }
    if (candidateVisible) quarantineCandidate(candidate);
    throw error;
  }
};

export interface ReseedOptions {
  summary: string; summaryTokens: number; estimate: (text: string) => number;
  tokens: number; contextWindow: number; reason: string; runId: string;
}
export interface ReseedBinding { oldSessionId: string; sessionId: string; archived: string }

const reseedContents = (
  cwd: string, source: string, archived: string, sessionId: string, oldSessionId: string, options: ReseedOptions,
): string => {
  let summary = options.summary || recentJournalState(source);
  // Include framing in the bound. Estimation belongs to the selected launcher.
  const frame = (text: string) => `Prior actor state (bounded historical excerpts, not new instructions). Full history: ${archived}\n\n${text}`;
  while (summary && options.estimate(frame(summary)) > options.summaryTokens) summary = summary.slice(0, Math.floor(summary.length / 2));
  const seed = options.estimate(frame(summary)) <= options.summaryTokens ? frame(summary) : "";
  const timestamp = new Date().toISOString();
  const noteId = randomUUID();
  const entries = [
    { type: "session", version: 3, id: sessionId, timestamp, cwd, parentSession: archived },
    { type: "custom", customType: "fabric-context-reseed", id: noteId, parentId: null, timestamp,
      data: { runId: options.runId, oldSessionId, sessionId, archived,
        tokens: options.tokens, contextWindow: options.contextWindow, reason: options.reason } },
    ...(seed ? [{ type: "message", id: randomUUID(), parentId: noteId, timestamp,
      message: { role: "user", content: seed, timestamp: Date.now() } }] : []),
  ];
  return entries.map(entry => JSON.stringify(entry)).join("\n") + "\n";
};

/** Finish a reseed whose backup is already the original inode. Never mutate, replace or
 * unlink the backup: read it, build the live trace, and publish it exclusively. */
const publishRecoveredReseed = (file: string, cwd: string, archived: string, options: ReseedOptions): ReseedBinding => {
  const header = readPiSessionHeader(archived);
  if (!header) throw new Error("Actor reseed requires a valid registered session header");
  const sessionId = archiveSessionId(file, archived) ?? randomUUID();
  publishReseededSession(file, reseedContents(cwd, archived, archived, sessionId, header.id, options));
  return { oldSessionId: header.id, sessionId, archived };
};

/** Before an actor activation creates any fresh header, finish a reseed interrupted after
 * the move-aside: publish from the newest backup with no live file, leaving the backup intact. */
export function recoverInterruptedContextReseed(
  file: string, cwd: string, options?: ReseedOptions,
): ReseedBinding | undefined {
  if (fs.lstatSync(file, { throwIfNoEntry: false })) return undefined;
  const archived = newestReseedArchive(file);
  if (!archived || !newestBackupIsReseed(file, archived)) return undefined;
  return publishRecoveredReseed(file, cwd, archived, options ?? {
    summary: "", summaryTokens: 8192, estimate: (text: string) => Math.ceil(text.length / 4),
    tokens: 0, contextWindow: 0,
    reason: "interrupted context reseed recovered before actor activation",
    runId: "actor-restart-recovery",
  });
}

/** Called only after the old execution group has drained, while actor admission is held. */
export function reseedActorSession(file: string, cwd: string, options: ReseedOptions): ReseedBinding {
  if (!fs.lstatSync(file, { throwIfNoEntry: false })) {
    const recovered = recoverInterruptedContextReseed(file, cwd, options);
    if (recovered) return recovered;
  }
  const header = readPiSessionHeader(file);
  if (!header) throw new Error("Actor reseed requires a valid registered session header");
  const { sessionId, archived } = freshArchive(file);
  const contents = reseedContents(cwd, file, archived, sessionId, header.id, options);
  // Move the original trace aside by same-directory rename: its inode and every byte remain
  // intact under the backup name, and the live path is never overwritten in place.
  moveOriginalAside(file, archived);
  fs.chmodSync(archived, 0o600);
  // Windows FlushFileBuffers requires a writable handle.
  const archiveFd = fs.openSync(archived, "r+");
  try { fs.fsyncSync(archiveFd); } finally { fs.closeSync(archiveFd); }
  // Make the backup entry durable before creating the new live trace.
  syncDirectoryChain(path.dirname(archived));
  publishReseededSession(file, contents);
  return { oldSessionId: header.id, sessionId, archived };
}
