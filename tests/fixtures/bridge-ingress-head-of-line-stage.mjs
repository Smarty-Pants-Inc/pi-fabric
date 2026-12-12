import fs from "node:fs";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";

// Only injected into the test bundle. Park before the store writer lock, not on the worker thread.
export async function stage(name) {
  const dir = process.env.FIXTURE_STAGE_DIR;
  if (!dir || process.env.PI_FABRIC_MESH_STATE_BACKEND !== "file") return;
  try { fs.unlinkSync(path.join(dir, `arm-${name}`)); }
  catch (error) { if (error.code === "ENOENT") return; throw error; }
  mark(`${name}:entered`);
  const deadline = Date.now() + 50_000;
  while (!fs.existsSync(path.join(dir, "release"))) {
    if (Date.now() > deadline) throw new Error("Fixture stage release timed out");
    await delay(20);
  }
  mark(`${name}:released`);
}

export function mark(stage) {
  process.stderr.write(`fixture-stage ${JSON.stringify({ at: Date.now(), stage })}\n`);
}
