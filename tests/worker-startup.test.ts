import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { assertWorkerRuntime, writeWorkerStartupFailure } from "../src/worker/startup.js";

const roots: string[] = [];
afterEach(() => { for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true }); });

describe("worker bootstrap diagnostics", () => {
  it("rejects old Node without rejecting Bun's compatibility version", () => {
    expect(() => assertWorkerRuntime({ node: "22.22.2" })).toThrow("Node.js 24+");
    expect(() => assertWorkerRuntime({ node: "24.0.0" })).not.toThrow();
    expect(() => assertWorkerRuntime({ node: "26.5.0" })).not.toThrow();
    expect(() => assertWorkerRuntime({ node: "22.0.0", bun: "1.3.0" })).not.toThrow();
  });

  it("writes bounded owner-only diagnostics and retains resumed usage even with invalid options", () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "worker-startup-"));
    roots.push(root);
    const file = path.join(root, "status.json");
    const carry = { turns: 3, toolCalls: 2, usage: { input: 10, output: 20, cacheRead: 30, cacheWrite: 40, cost: 0.1 } };
    writeWorkerStartupFailure(["node", "worker.js", "--id", "probe", "--status-file", file, "--task-file", path.join(root, "missing"), "--carry-over", JSON.stringify(carry)], new Error("missing module " + "x".repeat(30000)));
    const record = JSON.parse(fs.readFileSync(file, "utf8"));
    expect(record).toMatchObject({ id: "probe", status: "failed", task: "", ...carry, parentRun: null, parentSession: null, workItem: null });
    expect(record.error).toContain("missing module");
    expect(record.error.length).toBeLessThanOrEqual(20000);
    expect(record.stderr.length).toBeLessThanOrEqual(20000);
    expect(record.finishedAt).toBeGreaterThanOrEqual(record.startedAt);
    if (process.platform !== "win32") expect(fs.statSync(file).mode & 0o777).toBe(0o600);
  });

  it("persists launch attribution and input metadata before manager close", () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "worker-startup-"));
    roots.push(root);
    const statusFile = path.join(root, "status.json");
    const taskFile = path.join(root, "task.txt");
    const currentTask = "café\ncurrent task";
    fs.writeFileSync(taskFile, currentTask, "utf8");
    const digest = (value: string): string => createHash("sha256").update(value, "utf8").digest("hex");
    const originalPrompt = "original prompt";
    const workItem = "https://github.com/example/project/issues/12";
    writeWorkerStartupFailure([
      "node", "worker.js", "--status-file", statusFile, "--task-file", taskFile,
      "--lineage", JSON.stringify({ version: 1, rootSessionId: "root", runId: "child", parentSessionId: "caller", parentRunId: "caller-run", workItem }),
      "--prompt-sha256", digest(originalPrompt), "--prompt-bytes", String(Buffer.byteLength(originalPrompt)),
      "--prompt-path", taskFile, "--input-sha256", digest(currentTask),
      "--input-bytes", String(Buffer.byteLength(currentTask)),
    ], new Error("startup failed"));

    const record = JSON.parse(fs.readFileSync(statusFile, "utf8"));
    expect(record).toMatchObject({
      task: currentTask, parentSession: "caller", parentRun: "caller-run", workItem,
      promptSha256: digest(originalPrompt),
      promptBytes: Buffer.byteLength(originalPrompt),
      promptPath: taskFile,
      inputSha256: digest(currentTask),
      inputBytes: Buffer.byteLength(currentTask),
    });
    expect(record.promptSha256).not.toBe(record.inputSha256);
  });

  it("omits malformed startup prompt metadata", () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "worker-startup-"));
    roots.push(root);
    const statusFile = path.join(root, "status.json");
    writeWorkerStartupFailure([
      "node", "worker.js", "--status-file", statusFile,
      "--prompt-sha256", "A".repeat(64), "--prompt-bytes", "1.5",
      "--input-sha256", "not-a-digest", "--input-bytes", "9007199254740992",
    ], new Error("startup failed"));
    const record = JSON.parse(fs.readFileSync(statusFile, "utf8"));
    expect(record).not.toHaveProperty("promptSha256");
    expect(record).not.toHaveProperty("promptBytes");
    expect(record).not.toHaveProperty("inputSha256");
    expect(record).not.toHaveProperty("inputBytes");
  });

  it("does not invent a destination when no status path is available", () => {
    expect(() => writeWorkerStartupFailure(["node", "worker.js"], new Error("startup"))).not.toThrow();
  });
});
