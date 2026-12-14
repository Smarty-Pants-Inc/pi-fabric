// Build the synthetic replay JSONL from its spec, tests/fixtures/activation-recorded-synthetic.json.
// The spec holds structure, lengths and token counts only: every id, timestamp, name, cost and text in the replay is
// generated here (ids from counters, timestamps from 2001-09-09, text as x-filler with whitespace laid out evenly).
// Exception: the recording's numeric tool parameters and token counts are kept because the replay asserts them; no identity, timestamps, text or costs remain.
// Usage: node activation-recorded-synthetic.mjs SPEC.json [OUT.jsonl]   (also exports buildReplay(spec) -> string)
import { readFileSync, writeFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";

/** LEAD + x-filler of MID chars holding NL newlines, TAB tabs, CR CRs and SP spaces spread evenly + TRAIL. */
export function filler(lead, mid, nl, tab, cr, sp, trail) {
  const spaces = [..."\n".repeat(nl), ..."\t".repeat(tab), ..."\r".repeat(cr), ..." ".repeat(sp)];
  const letters = mid - spaces.length;
  if (letters < 0 || (spaces.length > 0 && letters < 2)) throw new Error(`filler ${mid}/${spaces.length}`);
  const gaps = Array.from({ length: Math.max(letters - 1, 0) }, () => "");
  spaces.forEach((space, index) => { gaps[Math.floor((index * gaps.length) / spaces.length)] += space; });
  let out = lead;
  for (let index = 0; index < letters; index++) out += "x" + (gaps[index] ?? "");
  return out + trail;
}

/** The JSON line of one spec entry. */
export function serializeEntry(spec, entry) {
  const { shapes, shared } = spec.structure;
  const ser = (v) => {
    if (v === null || typeof v === "boolean") return String(v);
    if (typeof v === "number") { if (!Number.isSafeInteger(v)) throw new Error(`bare ${v}`); return String(v); }
    if (typeof v === "string") {
      if (!v.startsWith("~")) return JSON.stringify(v);
      const [tag, rest] = [v[1], v.slice(2)];
      if (tag === "=") return JSON.stringify(`~${rest}`);
      if (tag === "x" || tag === "A") return JSON.stringify(tag.repeat(Number(rest)));
      if (tag === "n") { JSON.parse(rest); return rest; } // a float lexeme, kept as written
      if (tag === "s") {
        const [lead, mid, nl, tab, cr, sp, trail] = JSON.parse(rest);
        return JSON.stringify(filler(lead, mid, nl, tab, cr, sp, trail));
      }
      throw new Error(`tag ${v.slice(0, 20)}`);
    }
    if (v[0] === "L") return `[${v.slice(1).map(ser).join(",")}]`;
    if (v[0] === "R") return ser(shared[v[1]]);
    if (v[0] === "S") return JSON.stringify(ser(v[1]));
    const keys = shapes[v[0]];
    if (keys.length !== v.length - 1) throw new Error(`shape ${v[0]}`);
    return `{${keys.map((k, i) => `${JSON.stringify(k)}:${ser(v[i + 1])}`).join(",")}}`;
  };
  return ser(entry);
}

export function buildReplay(spec) {
  const { entries } = spec.structure;
  if (entries.length !== spec.rows.length) throw new Error("entry count");
  const lines = entries.map((e, i) => {
    const line = serializeEntry(spec, e);
    const [type, role, bt, bl, sl, usage, lineBytes] = spec.rows[i];
    const o = JSON.parse(line);
    const m = o.message && typeof o.message === "object" ? o.message : {};
    const c = m.content;
    const got = [[], [], []];
    if (typeof c === "string") got[0].push("string"), got[1].push(c.length);
    else if (Array.isArray(c)) for (const b of c) {
      got[0].push(b.type);
      got[1].push(b.type === "text" ? b.text.length : b.type === "thinking" ? b.thinking.length : b.type === "toolCall" ? JSON.stringify(b.arguments).length : null);
      if (typeof b.thinkingSignature === "string") got[2].push(b.thinkingSignature.length);
    }
    let u = usage;
    if (u !== null && !u.startsWith('"usage"')) {
      const x = u.split(",");
      u = `"usage":{${spec.usageKeys.slice(0, 6).map((k, j) => `"${k}":${x[j]}`).join(",")},"cost":{${spec.usageKeys.slice(6).map((k, j) => `"${k.slice(5)}":${x[j + 6]}`).join(",")}}}`;
    }
    const ok = o.type === type && (m.role ?? null) === role && JSON.stringify(got) === JSON.stringify([bt, bl, sl]) &&
      Buffer.byteLength(line) + 1 === lineBytes && ("usage" in m ? u !== null && line.includes(u) : u === null);
    if (!ok) throw new Error(`row ${i} does not match rebuilt entry`);
    return `${line}\n`;
  });
  return lines.join("");
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const out = buildReplay(JSON.parse(readFileSync(process.argv[2], "utf8")));
  if (process.argv[3]) writeFileSync(process.argv[3], out);
  console.log(`entries ${out.split("\n").length - 1} bytes ${Buffer.byteLength(out)} sha256 ${createHash("sha256").update(out).digest("hex")}`);
}
