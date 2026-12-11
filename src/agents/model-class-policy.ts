import fs from "node:fs";
import path from "node:path";
import { FabricModelClassDeniedError, type ModelClassDenial } from "../core/model-policy.js";
import { evaluatePolicyRow, parseModelClassTable, policyText, type ModelClassRow, type ModelClassTable } from "./model-class-table.js";

const MAX_TABLE_BYTES = 1024 * 1024;
export { FabricModelClassDeniedError };

export interface LoadedModelClassTable extends ModelClassTable { path: string }

/** Host-stamped receipt in Fabric's usual camelCase, nested like routeDecision. */
export interface ModelClassAdmission {
  policyVersion: 1;
  policySha256: string;
  class: string;
  row: ModelClassRow;
  exceptionLink?: string;
  /** Set by the worker only after the admitted pair reaches Pi's provider callback. */
  dispatched?: import("../worker/model-class-dispatch.js").DispatchPair;
}

const deny = (denial: ModelClassDenial, tablePath: string, row: string, reason: string): never => {
  throw new FabricModelClassDeniedError(denial,
    `Model policy ${tablePath} (agents.modelPolicy.classTablePath), row ${row}: ${reason}; ` +
    'to request an exception, add seat_or_role (the class), model, thinking, reason, recorded_by, link and until (YYYY-MM-DD) to "exceptions" and recompute sha256; no worker started.');
};

/** Read fresh at admission; a present but unusable path never disables the check. */
export const loadModelClassTable = (tablePath: string, policyClass?: unknown): LoadedModelClassTable => {
  try {
    if (!path.isAbsolute(tablePath)) throw new Error("the configured path is not an absolute path");
    // Open nonblocking so a malformed path cannot leave admission hung on a FIFO.
    const fd = fs.openSync(tablePath, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK);
    try {
      const stat = fs.fstatSync(fd);
      if (!stat.isFile()) throw new Error("not a regular file");
      if (stat.size > MAX_TABLE_BYTES) throw new Error("file exceeds 1 MiB");
      const bytes = Buffer.alloc(stat.size + 1);
      let length = 0;
      while (length < bytes.length) {
        const read = fs.readSync(fd, bytes, length, bytes.length - length, null);
        if (!read) break;
        length += read;
      }
      const after = fs.fstatSync(fd);
      if (length !== stat.size || after.size !== stat.size || after.mtimeMs !== stat.mtimeMs || after.ctimeMs !== stat.ctimeMs) {
        throw new Error("file changed during read");
      }
      const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes.subarray(0, length));
      return { ...parseModelClassTable(text), path: tablePath };
    } finally { fs.closeSync(fd); }
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    return deny("table-unusable", tablePath, policyText(policyClass) ? JSON.stringify(policyClass) : "<unresolved>",
      code ? `cannot read policy (${code})` : (error as Error).message);
  }
};

/** Only a literal class selects a Fabric row; legacy seat aliases are not public request classes. */
export const requireModelClassRow = (table: LoadedModelClassTable, policyClass: unknown): ModelClassRow => {
  if (!policyText(policyClass)) return deny("class-missing", table.path, "<missing>", "request names no policyClass");
  const row = table.rows.find(row => row.class === policyClass);
  return row ?? deny("class-unknown", table.path, JSON.stringify(policyClass), "unknown policyClass");
};

export const checkModelClass = (
  table: LoadedModelClassTable, policyClass: unknown, model: string | undefined, thinking: string | undefined, now = new Date(),
): ModelClassAdmission => {
  const row = requireModelClassRow(table, policyClass);
  const label = JSON.stringify(row.class);
  if (!policyText(model) || !policyText(thinking)) {
    return deny("model-unresolved", table.path, label, "cannot establish the worker's model and thinking");
  }
  const result = evaluatePolicyRow(table, row, row.class, row.class, model, thinking, now);
  if (!result.ok) return deny("outside-row", table.path, label,
    `does not allow ${model} at thinking ${thinking} (allowed: ${result.allowed})`);
  return { policyVersion: table.version, policySha256: table.sha256, class: row.class, row,
    ...(result.exception ? { exceptionLink: result.exception.link } : {}) };
};
