import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

export interface ArchiveReader {
  actorArchiveSources(actorId: string, sessionFile: string): Map<string, string>;
  actorArchiveSource?(actorId: string, sessionFile: string, runId: string): string | undefined;
}
const markerName = "actor-run-archive-pending.json";
const id = (n: number) => n.toString(16).padStart(32, "0");

/** A real owned run-root catalog; every read/stat below calls the real fs API.
 * The fallback lets the identical known-id query prove RED on the bulk caller. */
export const checkArchiveLookup = (root: string, reader: ArchiveReader) => {
  const actor = "actor-id", session = path.join(root, "session.jsonl");
  const payload = (runId: string) => ({ format: 1, runId, actorId: actor, sessionFile: session });
  const seed = (runId: string, value?: unknown) => {
    const directory = path.join(root, runId);
    fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
    if (value !== undefined) fs.writeFileSync(path.join(directory, markerName), typeof value === "string" ? value : JSON.stringify(value), { mode: 0o600 });
    return directory;
  };
  for (let n = 0; n < 1000; n++) seed(id(n));
  const valid = seed(id(1), payload(id(1)));
  seed(id(2), { ...payload(id(2)), format: 2 });
  seed(id(3), { ...payload(id(3)), actorId: "different" });
  seed(id(4), { ...payload(id(4)), sessionFile: "different" });
  seed(id(5), { ...payload(id(5)), runId: id(1) });
  seed(id(6), "{broken"); seed(id(7), " ".repeat(4097)); seed(id(8), "null");
  seed("not-a-run-id", payload("not-a-run-id"));
  if (process.platform !== "win32") {
    const target = seed("outside", payload(id(1001)));
    fs.symlinkSync(target, path.join(root, id(1001)), "dir");
    fs.symlinkSync(path.join(target, markerName), path.join(root, id(9), markerName));
    const linked = path.join(root, "hardlinked-marker");
    fs.writeFileSync(linked, JSON.stringify(payload(id(10))));
    fs.linkSync(linked, path.join(root, id(10), markerName));
  }
  const bulk = reader.actorArchiveSources(actor, session);
  assert.deepEqual([...bulk], [[id(1), valid]], "bulk candidate validation rejects unsafe/mismatched markers");
  const point = (runId: string) => reader.actorArchiveSource
    ? reader.actorArchiveSource(actor, session, runId) : reader.actorArchiveSources(actor, session).get(runId);
  const readdir = fs.readdirSync, lstat = fs.lstatSync;
  let scans = 0, stats = 0;
  fs.readdirSync = ((...args: Parameters<typeof fs.readdirSync>) => {
    if (String(args[0]) === root) scans++;
    return readdir(...args);
  }) as typeof fs.readdirSync;
  fs.lstatSync = ((...args: Parameters<typeof fs.lstatSync>) => {
    if (String(args[0]).startsWith(root)) stats++;
    return lstat(...args);
  }) as typeof fs.lstatSync;
  let known: { scans: number; stats: number };
  try {
    assert.equal(point(id(1)), valid);
    known = { scans, stats };
  } finally { fs.readdirSync = readdir; fs.lstatSync = lstat; }
  const candidates = [id(1), ...Array.from({ length: 11 }, (_, n) => id(n + 2)), id(9999), id(1001),
    "not-a-run-id", "../outside", "A".repeat(32), "a".repeat(31)];
  for (const runId of candidates) assert.equal(point(runId), bulk.get(runId), `point and bulk agree: ${runId}`);
  if (process.platform !== "win32") {
    const moved = root + "-owned";
    fs.renameSync(root, moved);
    try {
      fs.symlinkSync(moved, root, "dir");
      assert.equal(point(id(1)), undefined, "a symlink run root is not custody");
      assert.equal(reader.actorArchiveSources(actor, session).size, 0);
    } finally { fs.unlinkSync(root); fs.renameSync(moved, root); }
  }
  return { runDirectories: 1000, validationCases: candidates.length, pointAPI: Boolean(reader.actorArchiveSource), known: known! };
};
