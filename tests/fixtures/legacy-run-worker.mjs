import fs from "node:fs";

// Synthetic worker exit/settlement for tests of historical run-tree custody.
// Populate both generations directly; the current worker never creates them.
const args = new Map();
for (let i = 2; i < process.argv.length; i += 2) args.set(process.argv[i].slice(2), process.argv[i + 1]);
const content = [{ type: "text", text: "synthetic-result-".repeat(700) }];
const result = { content };
const end = { type: "tool_execution_end", toolCallId: "fixture", toolName: "synthetic", result, isError: false };
const tail = [
  { type: "message_end", message: { role: "toolResult", toolCallId: "fixture", toolName: "synthetic", content, isError: false } },
  { type: "agent_end", willRetry: false },
];
const log = args.get("log-file");
const jsonl = (events, separator) => events.map(event => JSON.stringify(event)).join(separator) + "\n";
fs.writeFileSync(`${log}.original`, jsonl([end, ...tail], "\r\n"), { mode: 0o600 });
fs.writeFileSync(log, jsonl([{ ...end, result: { elided: true, bytes: Buffer.byteLength(JSON.stringify(result)) } }, ...tail], "\n"), { mode: 0o600 });
const now = Date.now();
const task = fs.readFileSync(args.get("task-file"), "utf8");
if (args.get("lifecycle-file")) fs.writeFileSync(args.get("lifecycle-file"), [
  "pi.agent_start", "pi.turn_end", "pi.agent_end", "pi.agent_settled",
].map(event => JSON.stringify({ version: 1, event, occurredAt: now })).join("\n") + "\n");
const statusFile = args.get("status-file");
const temporary = `${statusFile}.${process.pid}.tmp`;
fs.writeFileSync(temporary, JSON.stringify({
  id: args.get("id"), name: args.get("name"), task,
  runner: args.get("runner") ?? "pi", cwd: args.get("cwd"), status: task.includes("SYNTHETIC_FAILURE") ? "failed" : "completed",
  transport: "process", sessionId: String(process.pid), startedAt: now, updatedAt: now, finishedAt: now,
  turns: 1, toolCalls: 1, text: "synthetic completion", exitCode: 0,
  usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, cost: 0 },
}));
fs.renameSync(temporary, statusFile);
