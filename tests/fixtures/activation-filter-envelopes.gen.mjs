#!/usr/bin/env node
// Writes activation-filter-envelopes.json from the synthetic spec below; the JSON is this script's output.
// Every value is made up. Only the field structure of a queued actor item is kept, plus the values the
// activation filter reads (source, topic, kind, data.event, data.payload.action, the sender login, the
// issueSnapshot field) and the ones tests/actor-activation-filter.test.ts relies on.
//   node tests/fixtures/activation-filter-envelopes.gen.mjs          rewrite the JSON
//   node tests/fixtures/activation-filter-envelopes.gen.mjs --check  fail when the JSON differs from the spec
import fs from "node:fs";
import { fileURLToPath } from "node:url";

const OUTPUT = fileURLToPath(new URL("./activation-filter-envelopes.json", import.meta.url));
// Names contain a dot, so GitHub cannot register them; numeric GitHub ids are 0, which no account has.
const ORG = "example.org";
const BOT = "bot.one[bot]";
const BASE_MS = 946_684_800_000; // 2000-01-01T00:00:00Z

const uuid = (n) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const hex64 = (n) => String(n).padStart(64, "0");
const run = (n) => String(n).padStart(32, "0");
const iso = (n) => new Date(BASE_MS + n * 1000).toISOString();
const url = (repo, tail) => `https://example.com/${ORG}/${repo}/${tail}`;
const agent = { id: "session:agent-1", name: "main", kind: "main", sessionId: "agent-1" };
const owner = { id: "session:owner-1", name: "owner", kind: "main" };

/** A projected GitHub webhook on the mesh, as the ingress queues it for an actor. */
const github = (n, { repo, event, action, number, snapshot, sender }) => ({
  run: run(n),
  source: `mesh:github.${repo}`,
  payload: {
    id: uuid(100 + n),
    sequence: n,
    topic: `github.${repo}`,
    kind: "github.webhook",
    from: agent,
    data: {
      sequence: n,
      id: uuid(200 + n),
      event,
      repository: `${ORG}/${repo}`,
      received_at: iso(n),
      source: "github",
      digest: hex64(n),
      payload: {
        action,
        url: url(repo, event === "issue_comment" ? `issues/${number}#comment-${n}` : `issues/${number}`),
        revision: null,
        after: null,
        ...(snapshot ? { issueSnapshot: { version: 1, id: 0, number, updatedAt: iso(n).replace(/\.000Z$/, "Z"), sha256: hex64(n) } } : {}),
        ...(sender ? { sender: { id: 0, login: sender } } : {}),
        number,
      },
      payloadProjected: true,
      storeId: uuid(300 + n),
    },
    createdAt: BASE_MS + n * 1000,
  },
});

/** An owner notice on ops.owner. */
const notice = (n, kind, key) => ({
  run: run(n),
  source: "mesh:ops.owner",
  payload: {
    id: uuid(100 + n),
    sequence: n,
    topic: "ops.owner",
    kind,
    from: owner,
    to: "session:agent-1",
    text: `Example ${kind} notice.`,
    data: { rootId: "session:agent-1", key, line: `Example ${kind} line.` },
    createdAt: BASE_MS + n * 1000,
  },
});

const fixture = {
  _comment: "Synthetic data from activation-filter-envelopes.gen.mjs (edit the script, not this file). Every value is made up; only the shape of queued actor items is kept.",
  holdLabel: {
    id: 0,
    node_id: "LA_example0000000000000000",
    url: url("repo-a", "labels/hold"),
    name: "hold",
    color: "000000",
    default: false,
    description: "Example label: hold this item.",
    archived_at: null,
    archived_by: null,
  },
  envelopes: {
    "issues.field_added": github(1, { repo: "repo-a", event: "issues", action: "field_added", number: 1, snapshot: true, sender: BOT }),
    "issues.typed": github(2, { repo: "repo-b", event: "issues", action: "typed", number: 2, snapshot: true, sender: BOT }),
    "issue_comment.deleted": github(3, { repo: "repo-a", event: "issue_comment", action: "deleted", number: 3 }),
    "host:tool_error": {
      run: run(4),
      source: "host:tool_error",
      payload: {
        event: "tool_error",
        session: { id: uuid(104), cwd: "/work/repo-a" },
        digest: { filesTouched: ["src/example-a.ts", "src/example-b.ts", "README.md"] },
        transcript: ["user: run the example check", "assistant: the example check failed"],
        signal: {
          payload: {
            type: "tool_execution_end",
            toolCallId: "call-1",
            toolName: "bash",
            result: { content: [{ type: "text", text: "Example error: exit code 1" }] },
            isError: true,
          },
          idle: false,
          observedAt: BASE_MS + 4000,
        },
      },
    },
    "ops.owner:actions.minutes": notice(5, "actions.minutes", "example-key-1"),
    "issue_comment.created": github(6, { repo: "repo-c", event: "issue_comment", action: "created", number: 6 }),
    "issues.unlabeled": github(7, { repo: "repo-d", event: "issues", action: "unlabeled", number: 7, snapshot: true, sender: "user.one" }),
    "ops.owner:idle.wait": notice(8, "idle.wait", "example-key-2"),
  },
};

const text = `${JSON.stringify(fixture, null, 2)}\n`;
if (process.argv.includes("--check")) {
  if (fs.readFileSync(OUTPUT, "utf8") !== text) {
    console.error(`${OUTPUT} differs from its spec; run this script to regenerate it`);
    process.exit(1);
  }
} else {
  fs.writeFileSync(OUTPUT, text);
}
