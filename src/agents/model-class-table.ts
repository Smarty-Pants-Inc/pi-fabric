import { createHash } from "node:crypto";
import { isIPv6 } from "node:net";

/** Version 1 of the shared model-policy document. No launch or config logic here. */
export const LEVELS = ["low", "medium", "high", "xhigh", "max"] as const;
export const TASK_TIERS = ["normal", "complex", "simple", "delicate"] as const;
type Level = typeof LEVELS[number];
// The table can raise, but not remove or lower, these two floors.
const REQUIRED_FLOORS = ["cliproxyapi-anthropic/claude-haiku-*", "cliproxyapi/gpt-6-luna"] as const;
const requiredFloorsPresent = (floors: Record<string, unknown>): boolean =>
  REQUIRED_FLOORS.every(pattern => floors[pattern] === "xhigh" || floors[pattern] === "max");
export interface ModelClassRow {
  class: string;
  workload: { id: string; text: string };
  v1_roles: string[];
  v2_points: unknown[];
  allowed: { provider_family: "openai" | "anthropic"; model: string; thinking: Level }[];
  reviewer_provider_differs_from_writer: boolean;
  pending?: unknown;
}
interface ModelClassException {
  seat_or_role: string;
  model: string;
  thinking: string;
  link: string;
  until: string;
  reason: string;
  recorded_by: string;
}
export interface ModelClassTable {
  version: 1;
  sha256: string;
  rows: ModelClassRow[];
  floors: Record<string, Level>;
  exceptions: unknown[];
}
const object = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);
// Match str.strip(), without changing the original key or model string.
export const policyText = (value: unknown): value is string =>
  typeof value === "string" && /[^\p{White_Space}\u001c-\u001f]/u.test(value);
const level = (value: unknown): value is Level => LEVELS.includes(value as Level);
const PYTHON_MAX_INT_DIGITS = 4300; // CPython's default decimal string conversion limit.

// Python sorts strings by code point, not UTF-16 code unit. Emit keys directly
// rather than re-stringifying a sorted JS object (integer keys would reorder).
const compareKeys = (a: string, b: string): number => {
  const right = Array.from(b);
  let i = 0;
  for (const char of a) {
    const other = right[i++];
    if (other === undefined) return 1;
    if (char !== other) return char.codePointAt(0)! - other.codePointAt(0)!;
  }
  return i - right.length;
};

const DIGEST_KEYS = ["version", "rows", "exceptions", "floors"].sort(compareKeys);

// Preserve JSON integer precision and Python's int/float distinction, including
// when unchecked metadata in rows or exceptions contains numbers.
const canonicalNumber = (raw: string): string => {
  if (!/[.eE]/.test(raw)) {
    if (raw.length - Number(raw.startsWith("-")) > PYTHON_MAX_INT_DIGITS) throw new Error("policy integer exceeds digit limit");
    return raw === "-0" ? "0" : raw;
  }
  const number = Number(raw);
  if (!Number.isFinite(number)) return number < 0 ? "-Infinity" : "Infinity";
  if (Object.is(number, -0)) return "-0.0";
  const [significand, exponentText] = number.toExponential().split("e") as [string, string];
  const exponent = Number(exponentText);
  if (exponent < -4 || exponent >= 16) {
    return `${significand}e${exponent < 0 ? "-" : "+"}${String(Math.abs(exponent)).padStart(2, "0")}`;
  }
  return Number.isInteger(number) ? `${number}.0` : String(number);
};

const canonicalString = (text: string, hashed: boolean): string => {
  // Python's UTF-8 digest cannot encode a lone surrogate, even if JSON escapes it.
  if (hashed && /[\ud800-\udfff]/u.test(text)) throw new Error("policy digest contains an unpaired surrogate");
  return JSON.stringify(text);
};

// First let the platform validate JSON syntax, then walk its tokens for duplicate
// keys and lossless digest input (JSON.parse alone drops both pieces of evidence).
const decode = (source: string): { document: unknown; canonicalFields: Map<string, string> } => {
  // Python recognizes these bare constants. Substitute only separate, unquoted
  // tokens for the shape checks; the digest walker preserves the originals.
  const syntax = source.replace(/"(?:[^"\\]|\\[\s\S])*"|(?<=[\[:, \t\r\n])(?:NaN|-?Infinity)(?=[\]}, \t\r\n])/g,
    token => token.startsWith('"') ? token : "null");
  let document: unknown;
  try { document = JSON.parse(syntax); } catch { throw new Error("not valid JSON"); }
  const tokens = source.match(/"(?:[^"\\]|\\[\s\S])*"|[{}\[\],:]|true|false|null|NaN|-?Infinity|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g) ?? [];
  let i = 0;
  const canonicalFields = new Map<string, string>();
  const value = (root = false, hashed = false): string => {
    const token = tokens[i++]!;
    if (token === "{") {
      const fields = root ? canonicalFields : new Map<string, string>();
      while (tokens[i] !== "}") {
        const key = JSON.parse(tokens[i]!) as string;
        if (fields.has(key)) throw new Error(`duplicate policy key ${JSON.stringify(key)}`);
        i += 2; // string key and colon
        fields.set(key, value(false, hashed || (root && DIGEST_KEYS.includes(key))));
        if (tokens[i] === ",") i++;
      }
      i++;
      return root ? "" : `{${[...fields.keys()].sort(compareKeys).map(key => `${canonicalString(key, hashed)}:${fields.get(key)}`).join(",")}}`;
    }
    if (token === "[") {
      const values: string[] = [];
      while (tokens[i] !== "]") {
        values.push(value(false, hashed));
        if (tokens[i] === ",") i++;
      }
      i++;
      return `[${values.join(",")}]`;
    }
    if (token.startsWith('"')) return canonicalString(JSON.parse(token), hashed);
    if (/^-?[0-9]/.test(token)) return canonicalNumber(token);
    return token;
  };
  value(true);
  return { document, canonicalFields };
};

const digest = (fields: Map<string, string>): string => createHash("sha256")
  .update(`{${DIGEST_KEYS.map(key => `${JSON.stringify(key)}:${fields.get(key)}`).join(",")}}`, "utf8").digest("hex");

/** Parse and verify Python's compact, sorted, ensure_ascii=False canonical digest. */
export const parseModelClassTable = (source: string): ModelClassTable => {
  const { document: doc, canonicalFields } = decode(source);
  if (!object(doc) || canonicalFields.get("version") !== "1" || !Array.isArray(doc.rows) || !doc.rows.length ||
      !Array.isArray(doc.exceptions) || !object(doc.floors) ||
      Object.entries(doc.floors).some(([pattern, floor]) => !policyText(pattern) || !level(floor))) {
    throw new Error("invalid model policy schema (expected version 1)");
  }
  if (!requiredFloorsPresent(doc.floors)) throw new Error("policy must retain xhigh or max floors for Luna and Haiku");
  if (doc.sha256 !== digest(canonicalFields)) throw new Error("model policy sha256 mismatch");
  const seen = new Set<string>();
  for (const row of doc.rows) {
    if (!object(row) || !policyText(row.class) || !Array.isArray(row.v1_roles) || !row.v1_roles.every(policyText) ||
        !Array.isArray(row.allowed) || !row.allowed.length || typeof row.reviewer_provider_differs_from_writer !== "boolean" ||
        !object(row.workload) || !policyText(row.workload.id) || !policyText(row.workload.text) || !Array.isArray(row.v2_points)) {
      throw new Error("invalid model policy row");
    }
    for (const alias of new Set([row.class, ...row.v1_roles])) {
      if (seen.has(alias)) throw new Error(`ambiguous model policy row ${JSON.stringify(row.class)}`);
      seen.add(alias);
    }
    for (const pair of row.allowed) {
      if (!object(pair) || !policyText(pair.model) || !level(pair.thinking) ||
          (pair.provider_family !== "openai" && pair.provider_family !== "anthropic")) {
        throw new Error(`invalid allowed pair in ${JSON.stringify(row.class)}`);
      }
    }
  }
  return doc as unknown as ModelClassTable;
};

// fnmatchcase removes reversed ranges before interpreting the character set.
// Keep valid ranges distinct from literal hyphens at either end of the set.
const globCharacterSet = (body: string[]): ((char: string) => boolean) => {
  const chunks: string[][] = [];
  let start = 0;
  for (let i = body[0] === "!" ? 2 : 1; i + 1 < body.length; i++) {
    if (body[i] !== "-") continue;
    chunks.push(body.slice(start, i));
    start = i + 1;
    i += 2;
  }
  chunks.push(body.slice(start));
  const cp = (char: string) => char.codePointAt(0)!;
  for (let i = chunks.length - 1; i > 0; i--) {
    const before = chunks[i - 1]!, after = chunks[i]!;
    if (cp(before.at(-1)!) > cp(after[0]!)) {
      chunks.splice(i - 1, 2, [...before.slice(0, -1), ...after.slice(1)]);
    }
  }
  // A surviving leading ! negates even when a preceding reversed range was removed.
  const negated = chunks[0]?.[0] === "!";
  if (negated) chunks[0]!.shift();
  const ranges = chunks.slice(1).map((right, i) => [cp(chunks[i]!.at(-1)!), cp(right[0]!)] as const);
  const literals = new Set(chunks.flat());
  return char => (literals.has(char) || ranges.some(([low, high]) => low <= cp(char) && cp(char) <= high)) !== negated;
};

/** Python fnmatchcase: slash and dot are ordinary characters; no brace expansion or escapes. */
const matchGlob = (model: string, pattern: string): boolean => {
  const any = () => true;
  const pat = Array.from(pattern);
  const parts: ("*" | ((char: string) => boolean))[] = [];
  for (let i = 0; i < pat.length; i++) {
    const char = pat[i]!;
    if (char === "*") parts.push("*");
    else if (char === "?") parts.push(any);
    else if (char === "[") {
      const negated = pat[i + 1] === "!";
      const begin = i + (negated ? 2 : 1);
      const end = pat.indexOf("]", begin + Number(pat[begin] === "]"));
      if (end === -1) { parts.push(c => c === "["); continue; }
      parts.push(globCharacterSet(pat.slice(i + 1, end)));
      i = end;
    } else parts.push(c => char === c);
  }
  const text = Array.from(model);
  let t = 0, p = 0, star = -1, retry = 0;
  while (t < text.length) {
    const part = parts[p];
    if (part === "*") { star = p++; retry = t; }
    else if (part?.(text[t]!)) { p++; t++; }
    else if (star >= 0) { p = star + 1; t = ++retry; }
    else return false;
  }
  while (parts[p] === "*") p++;
  return p === parts.length;
};

const seatFor = (role: unknown, tier: string | null | undefined): string => {
  if (!policyText(role)) throw new Error("missing role or class");
  if (role === "task-agent") return `task-agent:${tier ?? "normal"}`;
  if (tier != null) throw new Error("unexpected tier for role or class");
  return role;
};
const resolve = (table: ModelClassTable, seat: string): ModelClassRow => {
  const row = table.rows.find(row => row.class === seat || row.v1_roles.includes(seat));
  if (!row) throw new Error(`unknown role or class ${seat}`);
  return row;
};
const contains = (row: ModelClassRow, model: unknown, thinking: unknown): boolean =>
  row.allowed.some(pair => pair.model === model && pair.thinking === thinking);
const aboveFloor = (table: ModelClassTable, model: unknown, thinking: unknown): boolean => {
  if (!policyText(model) || !level(thinking) || !requiredFloorsPresent(table.floors)) return false;
  // The successor is an alias for floor matching only, never for an allowed pair or exception.
  const routes = model === "cliproxyapi/claude-haiku-5-5" ? [model, "cliproxyapi-anthropic/claude-haiku-5-5"] : [model];
  return Object.entries(table.floors).every(([pattern, floor]) =>
    !routes.some(route => matchGlob(route, pattern)) || LEVELS.indexOf(thinking) >= LEVELS.indexOf(floor));
};

export const taskTier = (table: ModelClassTable, model: unknown, thinking: unknown): typeof TASK_TIERS[number] => {
  try {
    return TASK_TIERS.find(tier => contains(resolve(table, seatFor("task-agent", tier)), model, thinking)) ?? "normal";
  } catch { return "normal"; }
};

// Match urllib.parse.urlsplit's authority rules, not WHATWG URL normalization
// (which, for example, accepts a missing authority after https: and rewrites hosts).
const approvalUrl = (value: unknown): boolean => {
  if (typeof value !== "string" || /[\p{White_Space}\x00-\x1f\x7f\\]/u.test(value)) return false;
  const authority = /^https?:\/\/([^/?#]+)/i.exec(value)?.[1];
  if (!authority || authority.includes("@") || /[/?#@:]/.test(authority.replaceAll(":", "").normalize("NFKC"))) return false;
  let port: string | undefined;
  if (/[\[\]]/.test(authority)) {
    const parts = /^\[([^\]]+)\](?::(.*))?$/.exec(authority);
    if (!parts) return false;
    const host = parts[1]!;
    const [address, scope, extraScope] = host.split("%");
    if (!/^v[\da-fA-F]+\..+$/.test(host) && (!isIPv6(address!) || scope === "" || extraScope !== undefined)) return false;
    port = parts[2];
  } else {
    const separator = authority.indexOf(":");
    if (separator === 0) return false;
    if (separator > 0) port = authority.slice(separator + 1);
  }
  if (!port) return true;
  if (port.length > PYTHON_MAX_INT_DIGITS || !/^[0-9]+$/.test(port)) return false;
  const number = Number(port);
  return number > 0 && number <= 65535;
};

/** An exception is scoped to the exact named role or seat, never every alias of the row. */
export const matchingModelClassException = (
  table: ModelClassTable, role: unknown, tier: string | null | undefined, model: unknown, thinking: unknown, now = new Date(),
): ModelClassException | undefined => {
  let seat: string;
  try { seat = seatFor(role, tier); resolve(table, seat); } catch { return undefined; }
  return matchingExceptionForSeat(table, role, seat, model, thinking, now);
};

const matchingExceptionForSeat = (
  table: ModelClassTable, role: unknown, seat: string, model: unknown, thinking: unknown, now: Date,
): ModelClassException | undefined => {
  if (!aboveFloor(table, model, thinking)) return undefined;
  const today = now.toISOString().slice(0, 10);
  for (const entry of table.exceptions) {
    if (!object(entry) || !["seat_or_role", "model", "thinking", "reason", "recorded_by", "until"].every(key => policyText(entry[key])) ||
        (entry.seat_or_role !== role && entry.seat_or_role !== seat) || entry.model !== model || entry.thinking !== thinking ||
        !approvalUrl(entry.link)) continue;
    const until = entry.until as string;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(until) || until.startsWith("0000") || until < today) continue;
    const date = new Date(`${until}T00:00:00Z`);
    if (Number.isFinite(date.valueOf()) && date.toISOString().slice(0, 10) === until) return entry as unknown as ModelClassException;
  }
  return undefined;
};

export const evaluatePolicyRow = (
  table: ModelClassTable, row: ModelClassRow, role: string, seat: string, model: unknown, thinking: unknown, now: Date,
): { ok: true; exception?: ModelClassException } | { ok: false; allowed: string } => {
  if (contains(row, model, thinking) && aboveFloor(table, model, thinking)) return { ok: true };
  const exception = matchingExceptionForSeat(table, role, seat, model, thinking, now);
  if (exception) return { ok: true, exception };
  const allowed = row.allowed.filter(pair => aboveFloor(table, pair.model, pair.thinking))
    .map(pair => `${pair.model} ${pair.thinking}`).join(", ") || "none";
  return { ok: false, allowed };
};

/** Reference reader tuple for a validated document; Fabric separately requires a literal class. */
export const checkPolicy = (
  table: ModelClassTable, role: string | null | undefined, tier: string | null | undefined, model: string, thinking: string, now = new Date(),
): [ok: boolean, reason: string, row: ModelClassRow | undefined] => {
  let row: ModelClassRow | undefined;
  let allowed: string;
  try {
    const seat = seatFor(role, tier);
    row = resolve(table, seat);
    const result = evaluatePolicyRow(table, row, role!, seat, model, thinking, now);
    if (result.ok) return [true, "", row];
    allowed = result.allowed;
  } catch (error) { allowed = `none (${(error as Error).message})`; }
  const label = role === "task-agent" && tier == null ? "normal" : tier || "-";
  const message = `MODEL POLICY: ${role || "<missing>"}/${label} may not run ${model} ${thinking}; ` +
    `allowed: ${allowed}; table: setup/models/model-policy.json row ${row?.class ?? "unresolved"}; ` +
    "exception: add one with link+until";
  return [false, policySingleLine(message), row];
};

// Python str.splitlines(), joining the lines without dropping their text.
const policySingleLine = (text: string): string => text.replace(/\r\n|[\n\r\v\f\u001c-\u001e\u0085\u2028\u2029]/g, " ");
