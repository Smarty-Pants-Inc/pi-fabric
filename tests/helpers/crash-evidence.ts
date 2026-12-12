import fs from "node:fs";
import os from "node:os";
import path from "node:path";

/** Keep raw fixture traces beside the disposable Vitest root, not under it. */
export function createCrashEvidenceDirectory(prefix: string, overrideVariable: string): string {
  const scratch = fs.realpathSync(os.tmpdir());
  const override = process.env[overrideVariable];
  const base = override ? path.resolve(override) : path.dirname(scratch);
  if (override) fs.mkdirSync(base, { recursive: true });
  const parent = fs.realpathSync(base);
  const relative = path.relative(scratch, parent);
  if (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative)) {
    throw new Error(`${overrideVariable} must point outside the disposable Vitest root`);
  }
  const traces = fs.mkdtempSync(path.join(parent, `${prefix}-crash-traces-`));
  console.warn(`Crash traces kept in ${traces}`);
  return traces;
}
