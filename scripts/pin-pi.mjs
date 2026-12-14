#!/usr/bin/env node
// Run only after verifying the release artifact. Never infer its version from the registry.
import { readFileSync, realpathSync, writeFileSync } from "node:fs";
import { findPackageJSON } from "node:module";
import { join, resolve } from "node:path";
import { execFileSync } from "node:child_process";

const runtime = process.argv[2];
if (!runtime || process.argv.length !== 3) throw new Error("Usage: bun run pin:pi <verified runtime containing node_modules>");
const peers = ["pi-coding-agent", "pi-agent-core", "pi-ai", "pi-tui", "pi-durable", "chord"];
const manifest = name => resolve(runtime, "node_modules/@earendil-works", name, "package.json");
const read = path => JSON.parse(readFileSync(path, "utf8"));
const version = read(manifest("pi-coding-agent")).version;
if (!/^\d+\.\d+\.\d+(?:-[\w.-]+)?$/.test(version)) throw new Error("Expected an exact Pi release version");
for (const peer of peers) {
  const file = manifest(peer);
  const pkg = read(file);
  if (pkg.name !== `@earendil-works/${peer}` || pkg.version !== version) throw new Error(`Expected ${peer}@${version}`);
  for (const dependency of peers) {
    const name = `@earendil-works/${dependency}`;
    if (!pkg.dependencies?.[name]) continue;
    const actual = findPackageJSON(name, file);
    if (!actual || realpathSync(actual) !== realpathSync(manifest(dependency))) {
      throw new Error(`${peer} does not resolve the runtime's ${name}`);
    }
  }
}
const root = resolve(import.meta.dirname, "..");
const file = join(root, "package.json");
const fabric = read(file);
for (const peer of peers) fabric.devDependencies[`@earendil-works/${peer}`] = version;
for (const peer of ["pi-durable", "chord"]) fabric.peerDependencies[`@earendil-works/${peer}`] = version;
writeFileSync(file, JSON.stringify(fabric, null, 2) + "\n");
execFileSync("bun", ["install", "--lockfile-only", "--ignore-scripts"], { cwd: root, stdio: "inherit" });
