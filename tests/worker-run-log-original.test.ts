import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { canRemoveTerminalRun, compactTerminalRunEvents, isSettledTerminalRun, pruneActorRunArchives, removeRunTreeAndShortTmpdir,
  removeUnreferencedRun, runTreeExitVeto, runTreeRemovalVeto, runTreeResourceVeto } from "../src/storage/retention.js";
import { ResidentRequestRetention, sweepResidentRuns } from "../src/residency/retention.js";

const roots: string[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

describe("retention of original run logs", () => {
  const day = 24 * 60 * 60 * 1000;
  const now = Date.now();
  const retained = () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "run-log-original-"));
    roots.push(root);
    const runs = path.join(root, "runs");
    const run = path.join(runs, "history");
    fs.mkdirSync(run, { recursive: true, mode: 0o700 });
    const events = path.join(run, "events.jsonl");
    const result = { content: [{ type: "text", text: "λ" + "x".repeat(9 * 1024) }] };
    const end = { type: "tool_execution_end", toolCallId: "synthetic", toolName: "bash", result };
    const canonical = { type: "message_end", message: { role: "toolResult", toolCallId: end.toolCallId,
      toolName: end.toolName, content: result.content } };
    const original = Buffer.from(`${JSON.stringify(end).replaceAll("λ", "\\u03bb")}\r\n${JSON.stringify(canonical)}\n`);
    fs.writeFileSync(events, `${JSON.stringify({ ...end, result: { elided: true, bytes: Buffer.byteLength(JSON.stringify(result)) } })}\n${JSON.stringify(canonical)}\n`, { mode: 0o600 });
    fs.writeFileSync(path.join(run, "status.json"), JSON.stringify({ status: "completed",
      transport: "process", sessionId: "2147483647", finishedAt: now - 8 * day }));
    expect(canRemoveTerminalRun(run)).toBe(true);
    // Existing runs may have a compacted view and a separate preserved inode.
    fs.writeFileSync(`${events}.original`, original, { mode: 0o600 });
    fs.utimesSync(run, (now - 8 * day) / 1000, (now - 8 * day) / 1000);
    return { root, runs, run, events, original };
  };

  it("vetoes event-tail compaction and actor run pruning without changing resource cleanup", () => {
    const { runs, run, events, original } = retained();
    const compacted = fs.readFileSync(events);
    expect(runTreeExitVeto(run)).toBeUndefined();
    expect(runTreeRemovalVeto(run)).toBe("original run log is retained");
    expect(runTreeResourceVeto(run)).toBeUndefined();
    expect(isSettledTerminalRun(run)).toBe(true);
    expect(canRemoveTerminalRun(run)).toBe(false);
    expect(compactTerminalRunEvents(run, { now, terminalRunEventsAgeMs: 0,
      terminalRunEventsMaxBytes: 100 })).toBe(false);
    expect(pruneActorRunArchives({ runsDirectory: runs, now, retentionMs: 0 })).toEqual([]);
    expect(fs.readFileSync(events)).toEqual(compacted);
    expect(fs.readFileSync(`${events}.original`)).toEqual(original);
  });

  it("keeps originals at both shared run-tree removal entry points", () => {
    const { run, events, original } = retained();
    const judged = fs.statSync(run);
    expect(removeUnreferencedRun(run, judged)).toBe(false);
    expect(removeRunTreeAndShortTmpdir(run, judged, { deleter: "fixture",
      fallback: () => { fs.rmSync(run, { recursive: true }); return true; } })).toBe(false);
    expect(fs.readFileSync(`${events}.original`)).toEqual(original);
  });

  it.each([false, true])("keeps raw bytes through resident retention (retainRuns=%s)", retainRuns => {
    const { root, runs, events, original } = retained();
    const compacted = fs.readFileSync(events);
    expect(sweepResidentRuns(runs, now, 10_000, { retainRuns, retentionMs: 0,
      terminalRunEventsAgeMs: 0, terminalRunEventsMaxBytes: 100 })).toEqual([]);
    const collector = new ResidentRequestRetention(root, [], {
      terminalRunEventsAgeMs: 0, terminalRunEventsMaxBytes: 100 });
    try { collector.sweep(now, new Set(), 10_000); } finally { collector.close(); }
    expect(fs.readFileSync(events)).toEqual(compacted);
    expect(fs.readFileSync(`${events}.original`)).toEqual(original);
  });

  it("propagates retained-original custody from a nested run to its parent", () => {
    const { root, run, events, original } = retained();
    const parent = path.join(root, "parent");
    fs.mkdirSync(path.join(parent, "nested"), { recursive: true });
    fs.writeFileSync(path.join(parent, "status.json"), fs.readFileSync(path.join(run, "status.json")));
    fs.renameSync(run, path.join(parent, "nested", "child"));
    expect(runTreeExitVeto(parent)).toBeUndefined();
    expect(runTreeRemovalVeto(parent)).toBe("original run log is retained");
    expect(isSettledTerminalRun(parent)).toBe(true);
    expect(canRemoveTerminalRun(parent)).toBe(false);
    expect(fs.readFileSync(path.join(parent, "nested", "child", path.basename(`${events}.original`)))).toEqual(original);
  });
});
