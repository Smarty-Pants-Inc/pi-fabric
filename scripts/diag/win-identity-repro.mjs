#!/usr/bin/env node
// Real-file diagnostic, not a test. Run with Node 24 after `bun run build`.
// Optional argv[2]: another received/fixed tree's dist/mesh.js for a matched control.
// No mocked IDs, fs interception, new product hooks, assertions, or retries.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { pathToFileURL, fileURLToPath } from "node:url";

const self = fileURLToPath(import.meta.url);
const report = (name, result, detail) => console.log(`REPRO ${name} result=${result} detail=${JSON.stringify(detail)}`);
const identity = file => {
  const stat = fs.statSync(file, { bigint: true });
  return { dev: String(stat.dev), ino: String(stat.ino), numberIno: Number(stat.ino) };
};

async function publisher(root, dist) {
  let mesh;
  let result;
  try {
    const { MeshStore } = await import(pathToFileURL(dist).href);
    mesh = new MeshStore(root, 64 * 1024, 100, { stateBackend: "file" });
    const event = await mesh.publish({ topic: "diag.file-identity", durable: true,
      from: { id: "win-identity-repro", name: "win-identity-repro", kind: "main" }, text: "real durable publish" });
    result = { publishSuccess: true, sequence: event.sequence };
  } catch (error) {
    result = { publishSuccess: false, error: String(error), code: error?.code };
  } finally { mesh?.closeState(); }
  console.log(JSON.stringify(result));
}

// Find the real emitted barrier, not a source-only import or a private method invocation.
// The breakpoint is immediately AFTER receipt capture (therefore after the live fsync).
function barrierLocation(dist) {
  const directory = path.join(path.dirname(dist), "chunks");
  const matches = [];
  for (const name of fs.readdirSync(directory).filter(name => name.endsWith(".js"))) {
    const file = path.join(directory, name);
    const lines = fs.readFileSync(file, "utf8").split("\n");
    const start = lines.findIndex(line => line.includes("#confirmEventFile(file,"));
    if (start < 0) continue;
    const offset = lines.slice(start, start + 16).findIndex(line => /if \(durable\) syncPathNamespaceDurable/.test(line));
    if (offset >= 0) matches.push({ url: pathToFileURL(file).href, lineNumber: start + offset });
  }
  if (matches.length !== 1) throw new Error(`Expected one emitted live barrier, found ${matches.length}`);
  return matches[0];
}

async function replaceDuringBarrier(root, replacement, dist) {
  const location = barrierLocation(dist);
  const live = path.join(root, "events.jsonl"), held = path.join(root, "synced-original.jsonl");
  const before = identity(live), replacementId = identity(replacement);
  const aliases = before.dev === replacementId.dev && before.ino !== replacementId.ino && before.numberIno === replacementId.numberIno;
  // Inspector pauses V8, not the filesystem. This parent is a genuine second OS process;
  // it renames two genuine retained files while the publisher's synced descriptor stays open.
  const child = spawn(process.execPath, ["--inspect-brk=127.0.0.1:0", self, "--publish-child", root, dist], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stdout = "", stderr = "", socket, timer, replaced = false, capturedReceipt;
  let exitCode, signal;
  const closed = new Promise(resolve => {
    child.on("close", (code, sig) => { exitCode = code; signal = sig; resolve(); });
  });
  child.stdout.on("data", data => { stdout += data; });
  let socketUrlResolve, socketUrlReject;
  const socketUrl = new Promise((resolve, reject) => { socketUrlResolve = resolve; socketUrlReject = reject; });
  child.on("error", socketUrlReject);
  child.stderr.on("data", data => {
    stderr += data;
    const match = /ws:\/\/127\.0\.0\.1:\d+\/[^\s]+/.exec(stderr);
    if (match) socketUrlResolve(match[0]);
  });
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error("Diagnostic inspector deadline (30s); no product verdict")), 30_000);
  });
  async function drive() {
    socket = new WebSocket(await socketUrl);
    const pending = new Map();
    let nextId = 0, breakpointId;
    const send = (method, params = {}) => new Promise((resolve, reject) => {
      const id = ++nextId;
      pending.set(id, { resolve, reject });
      socket.send(JSON.stringify({ id, method, params }));
    });
    let reachedResolve, reachedReject;
    const reached = new Promise((resolve, reject) => { reachedResolve = resolve; reachedReject = reject; });
    socket.addEventListener("message", event => {
      const message = JSON.parse(String(event.data));
      if (message.id) {
        const request = pending.get(message.id);
        pending.delete(message.id);
        if (message.error) request?.reject(new Error(JSON.stringify(message.error)));
        else request?.resolve(message.result);
      } else if (message.method === "Debugger.paused") {
        void (async () => {
          if (!message.params.hitBreakpoints?.includes(breakpointId)) {
            await send("Debugger.resume"); // Initial --inspect-brk pause, before product import.
            return;
          }
          const frame = message.params.callFrames[0];
          const captured = await send("Debugger.evaluateOnCallFrame", {
            callFrameId: frame.callFrameId,
            expression: '({file, dev: String(receipt.dev), ino: String(receipt.ino), kind: typeof receipt.ino})',
            returnByValue: true,
          });
          capturedReceipt = captured.result?.value;
          if (captured.exceptionDetails || capturedReceipt?.file !== live) throw new Error("Breakpoint did not bind the expected live receipt");
          fs.renameSync(live, held);
          fs.renameSync(replacement, live);
          replaced = true;
          const after = identity(live);
          if (after.dev !== replacementId.dev || after.ino !== replacementId.ino) throw new Error("Replacement did not retain its exact native identity");
          await send("Debugger.removeBreakpoint", { breakpointId });
          await send("Debugger.resume");
          await send("Debugger.disable");
          socket.close(); // Node waits for debugger detach before normal exit.
          reachedResolve();
        })().catch(reachedReject);
      }
    });
    await new Promise((resolve, reject) => {
      socket.addEventListener("open", resolve, { once: true });
      socket.addEventListener("error", reject, { once: true });
    });
    await send("Debugger.enable");
    ({ breakpointId } = await send("Debugger.setBreakpointByUrl", location));
    await send("Runtime.runIfWaitingForDebugger");
    await reached;
    await closed;
    if (exitCode !== 0 || signal) throw new Error(`Publisher exit=${exitCode} signal=${signal}: ${stderr}`);
    const result = JSON.parse(stdout.trim());
    const after = identity(live);
    const wrongSuccess = replaced && result.publishSuccess;
    const refusedReplacement = replaced && !result.publishSuccess &&
      /Session receipt inode changed|Namespace (changed|directory changed|link changed)/.test(result.error ?? "");
    report("barrier-replacement", refusedReplacement ? "OK" : "FAULT", {
      verdict: wrongSuccess ? "WRONG_SUCCESS" : refusedReplacement ? "REPLACEMENT_REFUSED" : "INCONCLUSIVE",
      platform: process.platform, dist, breakpoint: location, aliases, before, after, capturedReceipt,
      replacementOccurred: replaced, barrierReportedSuccess: result.publishSuccess,
      namedReplacementFileFsynced: false,
      evidence: "Publisher paused after its real live fsync and receipt capture; parent renamed in a distinct real file. Neither parent nor child fsyncs the replacement: the remaining namespace step only syncs directories. No other process owns this private root.",
      ...result,
      qualification: aliases ? "Real Number-alias pair exercised" : "No native alias pair found; replacement refusal is only a nonalias platform control, NOT Windows rounding certification",
    });
  }
  try { await Promise.race([drive(), deadline]); }
  finally {
    clearTimeout(timer);
    socket?.close();
    if (exitCode === undefined) child.kill();
    await closed; // Never leave a publisher running after this diagnostic.
  }
}

async function main() {
  let root;
  try {
    root = fs.mkdtempSync(path.join(process.env.RUNNER_TEMP || os.tmpdir(), "fabric-win-identity-"));
    const files = path.join(root, "files");
    fs.mkdirSync(files);
    const seen = new Map();
    let collisions = 0, pair;
    const count = 8192;
    for (let index = 0; index < count; index++) {
      const file = path.join(files, `${index}.dat`);
      // Every file remains alive: a printed collision cannot just be inode recycling.
      fs.writeFileSync(file, "", { flag: "wx" });
      const stat = fs.statSync(file, { bigint: true });
      const key = `${stat.dev}:${Number(stat.ino)}`;
      const previous = seen.get(key);
      if (previous && previous.ino !== stat.ino) {
        pair ??= [previous.file, file];
        collisions++;
        if (collisions <= 16) report("distinct-file-number-collision", "FAULT", {
          left: previous.file, right: file, dev: String(stat.dev), leftIno: String(previous.ino),
          rightIno: String(stat.ino), numberIno: Number(stat.ino),
        });
      } else if (!previous) seen.set(key, { file, ino: stat.ino });
    }
    report("native-file-identities", collisions ? "FAULT" : "OK", {
      platform: process.platform, node: process.version, files: count, collisions,
      note: collisions ? "First 16 real alias pairs printed" : "No collisions in this finite sample; not proof of absence",
    });
    pair ??= [path.join(files, "0.dat"), path.join(files, "1.dat")];
    const meshRoot = path.join(root, "mesh");
    fs.mkdirSync(meshRoot, { mode: 0o700 });
    fs.renameSync(pair[0], path.join(meshRoot, "events.jsonl"));
    const dist = path.resolve(process.argv[2] || fileURLToPath(new URL("../../dist/mesh.js", import.meta.url)));
    try { await replaceDuringBarrier(meshRoot, pair[1], dist); }
    catch (error) {
      report("barrier-replacement", "FAULT", { verdict: "NOT_REPRODUCED", error: String(error), stack: error?.stack });
    }
  } catch (error) {
    report("diagnostic", "FAULT", { error: String(error), stack: error?.stack });
  } finally {
    if (root) {
      try { fs.rmSync(root, { recursive: true, force: true }); }
      catch (error) { report("cleanup", "FAULT", { root, error: String(error) }); }
    }
  }
}

try {
  if (process.argv[2] === "--publish-child") await publisher(process.argv[3], process.argv[4]);
  else await main();
} catch (error) { report("diagnostic", "FAULT", { error: String(error) }); }
// Diagnostic by contract: read REPRO lines, not its exit code.
process.exitCode = 0;
