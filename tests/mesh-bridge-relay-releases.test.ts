import { fork } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

// Exercise real Node processes, SO_PEERCRED, /proc and the Unix relay. The fixture
// stops at the relay delivery callback: it never opens or deletes product mesh data.
const entry = `
import { startBridgeRelay } from './relay.mjs';
const delivered = [];
const relay = await startBridgeRelay({
  localName: 'hub', remoteName: process.argv[process.argv.indexOf('--remote') + 1],
  meshRoot: process.argv[process.argv.indexOf('--mesh') + 1], bridgeScriptPath: process.argv[1],
  deliver: (source, event) => { delivered.push({ source, event }); },
}).catch(error => { process.send({ code: error.code, message: error.message }, () => process.disconnect()); });
if (relay) {
  process.on('message', async request => {
    if (request.observe) { process.send(delivered); return; }
    try { await relay.send(request.to, request.event); process.send({ ok: true }); }
    catch (error) { process.send({ code: error.code, message: error.message }); }
  });
  process.send('ready');
}
`;
const event = { topic: "fabric.control.command", kind: "command", to: "target",
  from: { id: "source", name: "source", kind: "main" }, data: { bridge: { from: "left", id: "fixture" } } };

describe.skipIf(process.platform !== "linux")("Linux bridge relay across releases", () => {
  let base: string, runtime: string, mesh: string, releases: string, bundle: string;
  const closers: Array<() => Promise<void>> = [];
  const relaySource = path.resolve("src/mesh/bridge-relay.ts");
  const compile = async (name: string, change?: [string, string]) => {
    const outfile = path.join(base, `${name}.mjs`);
    await build({ entryPoints: [relaySource], outfile, bundle: true, platform: "node", format: "esm",
      plugins: change ? [{ name: "test-wire-variant", setup(plugin) {
        plugin.onLoad({ filter: /[\\/]bridge-relay\.ts$/ }, ({ path: file }) => {
          const contents = fs.readFileSync(file, "utf8");
          expect(contents.split(change[0])).toHaveLength(2);
          return { contents: contents.replace(...change), loader: "ts" };
        });
      } }] : [] });
    return outfile;
  };

  beforeEach(async () => {
    base = fs.mkdtempSync(path.join(fs.realpathSync(os.tmpdir()), "mbr-"));
    runtime = path.join(base, "runtime"); mesh = path.join(base, "mesh"); releases = path.join(base, "releases");
    for (const dir of [runtime, mesh, releases]) fs.mkdirSync(dir, { mode: 0o700 });
    bundle = await compile("relay");
  });

  afterEach(async () => {
    await Promise.all(closers.splice(0).map(close => close()));
    if (base) fs.rmSync(base, { recursive: true, force: true });
  });

  const install = (parent: string, release: string, relay = bundle) => {
    const bin = path.join(parent, release, "bin");
    fs.mkdirSync(bin, { recursive: true, mode: 0o700 });
    fs.writeFileSync(path.join(bin, "package.json"), '{"type":"module"}');
    const script = path.join(bin, "mesh-bridge");
    fs.writeFileSync(script, entry.replace("./relay.mjs", pathToFileURL(relay).href));
    return script;
  };

  const launch = (script: string, remote: string, meshRoot = mesh) => {
    const child = fork(script, ["run", "--name", "hub", "--remote", remote, "--mesh", meshRoot, "--cursor", "unused"], {
      execArgv: [], env: { PATH: "/usr/bin:/bin", XDG_RUNTIME_DIR: runtime }, stdio: ["ignore", "ignore", "pipe", "ipc"],
    });
    let stderr = "";
    child.stderr!.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    const closed = new Promise<void>(resolve => { child.once("close", () => resolve()); });
    closers.push(async () => { child.kill("SIGKILL"); await closed; });
    const next = (): Promise<unknown> => new Promise((resolve, reject) => {
      const remove = () => {
        clearTimeout(timer); child.off("message", message); child.off("close", stop); child.off("error", error);
      };
      const message = (value: unknown) => { remove(); resolve(value); };
      const error = (reason: Error) => { remove(); reject(reason); };
      const stop = () => error(new Error(`Relay fixture ${remote} closed: ${stderr}`));
      const timer = setTimeout(() => error(new Error(`Relay fixture ${remote} did not respond: ${stderr}`)), 5_000);
      child.once("message", message); child.once("close", stop); child.once("error", error);
    });
    const ask = (request: { to: string; event: typeof event } | { observe: true }) => {
      const result = next(); child.send(request); return result;
    };
    return { ask, ready: next() };
  };
  const unavailable = { code: "FABRIC_RELAY_DESTINATION_UNAVAILABLE", message: "Bridge relay destination unavailable" };
  const mismatch = { code: "FABRIC_RELAY_PROTOCOL_MISMATCH", message: "Bridge relay protocol version mismatch" };

  const connect = async (first: string, second: string, rightMesh?: string) => {
    const left = launch(first, "left"), right = launch(second, "right", rightMesh);
    expect(await Promise.all([left.ready, right.ready])).toEqual(["ready", "ready"]);
    return { send: () => left.ask({ to: "right", event }), observed: () => right.ask({ observe: true }) };
  };

  it.each([false, true])("delivers over the real relay (separate release directories: %s)", async different => {
    const first = install(releases, "a".repeat(40));
    const second = different ? install(releases, "b".repeat(40)) : first;
    const pair = await connect(first, second);
    await expect(pair.send()).resolves.toEqual({ ok: true });
    await expect(pair.observed()).resolves.toEqual([{ source: "left", event }]);
  });

  it("denies a registered SHA release under a different releases root", async () => {
    const pair = await connect(install(releases, "a".repeat(40)), install(path.join(base, "other-releases"), "b".repeat(40)));
    await expect(pair.send()).resolves.toEqual(unavailable);
    await expect(pair.observed()).resolves.toEqual([]);
  });

  it("denies a registered sibling release on a different mesh", async () => {
    const otherMesh = fs.mkdtempSync(path.join(base, "other-mesh-"));
    const pair = await connect(install(releases, "a".repeat(40)), install(releases, "b".repeat(40)), otherMesh);
    await expect(pair.send()).resolves.toEqual(unavailable);
    await expect(pair.observed()).resolves.toEqual([]);
  });

  it.each(["bootId", "socketIno", "bridgeScriptPath"])("denies a sibling whose registration has a mismatched %s", async field => {
    const first = install(releases, "a".repeat(40));
    const pair = await connect(first, install(releases, "b".repeat(40)));
    const recordPath = path.join(runtime, "mesh-bridge", "relay", "relay-right.json");
    const record = JSON.parse(fs.readFileSync(recordPath, "utf8"));
    record[field] = field === "bootId" ? "00000000-0000-0000-0000-000000000000" : field === "socketIno" ? 0 : first;
    fs.writeFileSync(recordPath, JSON.stringify(record));
    await expect(pair.send()).resolves.toEqual(unavailable);
    await expect(pair.observed()).resolves.toEqual([]);
  });

  it("refuses to register a non-SHA release", async () => {
    const wrong = launch(install(releases, "not-a-sha"), "right");
    await expect(wrong.ready).resolves.toEqual(unavailable);
  });

  it.each(["release", "bin", "script"])("does not follow a symlink replacing the peer %s", async component => {
    const right = install(releases, "b".repeat(40));
    const pair = await connect(install(releases, "a".repeat(40)), right);
    const target = component === "script" ? right : component === "bin" ? path.dirname(right) : path.dirname(path.dirname(right));
    const moved = component === "release" ? path.join(releases, "c".repeat(40)) : `${target}.moved`;
    fs.renameSync(target, moved);
    fs.symlinkSync(moved, target);
    await expect(pair.send()).resolves.toEqual(unavailable);
    await expect(pair.observed()).resolves.toEqual([]);
  });

  it("denies a sibling whose bin directory becomes writable by another UID", async () => {
    const right = install(releases, "b".repeat(40));
    const pair = await connect(install(releases, "a".repeat(40)), right);
    fs.chmodSync(path.dirname(right), 0o777);
    await expect(pair.send()).resolves.toEqual(unavailable);
    await expect(pair.observed()).resolves.toEqual([]);
  });

  it("does not accept a replacement releases root at the same pathname", async () => {
    const pair = await connect(install(releases, "a".repeat(40)), install(releases, "b".repeat(40)));
    const old = `${releases}.moved`;
    fs.renameSync(releases, old);
    fs.mkdirSync(releases, { mode: 0o700 });
    for (const name of fs.readdirSync(old)) fs.renameSync(path.join(old, name), path.join(releases, name));
    await expect(pair.send()).resolves.toEqual(unavailable);
    await expect(pair.observed()).resolves.toEqual([]);
  });

  it.each([
    { frame: "READY from a v2 release", side: "right", field: "const RELAY_PROTOCOL_VERSION = 1;", change: "const RELAY_PROTOCOL_VERSION = 2;", observed: [] },
    { frame: "DELIVER", side: "left", field: "version: RELAY_PROTOCOL_VERSION, sourceRemote:", change: "version: 2, sourceRemote:", observed: [] },
    { frame: "unversioned DELIVER", side: "left", field: "version: RELAY_PROTOCOL_VERSION, sourceRemote:", change: "sourceRemote:", observed: [] },
    { frame: "receipt", side: "right", field: "version: RELAY_PROTOCOL_VERSION, ok: true", change: "version: 2, ok: true", observed: [{ source: "left", event }] },
  ])("reports a protocol mismatch on $frame", async variant => {
    const modified = await compile("wire-variant", [variant.field, variant.change]);
    const pair = await connect(install(releases, "a".repeat(40), variant.side === "left" ? modified : bundle),
      install(releases, "b".repeat(40), variant.side === "right" ? modified : bundle));
    await expect(pair.send()).resolves.toEqual(mismatch);
    await expect(pair.observed()).resolves.toEqual(variant.observed);
  });
});
