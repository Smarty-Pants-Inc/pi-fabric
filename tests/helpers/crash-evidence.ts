import fs from "node:fs";
import os from "node:os";
import path from "node:path";

/** Keep real session traces beside the disposable Vitest root, so test cleanup can never remove them. */
export function createKeptTraceDirectory(prefix: string, overrideVariable = "FABRIC_TEST_TRACE_DIR"): string {
  return keptDirectory(`${prefix}-traces-`, overrideVariable, "Session traces");
}

/** Keep raw fixture traces beside the disposable Vitest root, not under it. */
export function createCrashEvidenceDirectory(prefix: string, overrideVariable: string): string {
  return keptDirectory(`${prefix}-crash-traces-`, overrideVariable, "Crash traces");
}

function keptDirectory(stem: string, overrideVariable: string, label: string): string {
  const scratch = fs.realpathSync(os.tmpdir());
  const override = process.env[overrideVariable];
  const base = override ? path.resolve(override) : path.dirname(scratch);
  if (override) fs.mkdirSync(base, { recursive: true });
  const parent = fs.realpathSync(base);
  const relative = path.relative(scratch, parent);
  if (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative)) {
    throw new Error(`${overrideVariable} must point outside the disposable Vitest root`);
  }
  const traces = fs.mkdtempSync(path.join(parent, stem));
  console.warn(`${label} kept in ${traces}`);
  return traces;
}
