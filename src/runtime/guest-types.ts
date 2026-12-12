import type { FabricDynamicGuestDeclarations } from "../protocol.js";
import { NATIVE_CODEMODE_TYPES } from "./native-codemode-types.js";
import { JEV_GUEST_DECLARATIONS } from "../jev/guest-types.js";

// These names and compatibility fields are the single source of truth for
// generated core-override overloads. Keep them beside PiToolsApi below so an
// override extends the same guest contract rather than copying its signatures.
// Numeric fields widen to `number | string` in generated overloads too,
// mirroring built-in runtime normalization; a strict override schema still
// rejects the string form at validation time, and the registry error wins.
export const PI_CORE_COMPATIBILITY_ARGUMENT_TYPE_NAMES = {
  read: "PiReadCompatibilityArgument",
  bash: "PiBashCompatibilityArgument",
  powershell: "PiPowerShellCompatibilityArgument",
  edit: "PiEditCompatibilityArgument",
  write: "PiWriteCompatibilityArgument",
  grep: "PiGrepCompatibilityArgument",
  find: "PiFindCompatibilityArgument",
  ls: "PiLsCompatibilityArgument",
} as const;

export const PI_CORE_NUMERIC_FIELDS = {
  read: ["offset", "limit"],
  bash: ["timeout"],
  powershell: ["timeout"],
  edit: [],
  write: [],
  grep: ["context", "limit"],
  find: ["limit"],
  ls: ["limit"],
} as const;

export const GUEST_TYPE_DECLARATIONS = `
${NATIVE_CODEMODE_TYPES}
type JsonPrimitive = string | number | boolean | null;
type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };
type FabricTransport = "auto" | "process" | "sandbox" | "tmux" | "screen" | "localterm" | "herdr";
type FabricAgentRunner = "pi-durable" | "pi" | "claude" | "veda" | (string & {});
type FabricKernel = "typescript" | "python";
type FabricThinking = "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";
interface FabricActionEffect {
  kind: "none" | "scoped" | "transactional" | "emission";
  resources?: string[];
  ordering?: "commutative" | "ordered" | "unknown";
}
interface FabricAction {
  ref: string;
  provider: string;
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
  risk: "read" | "write" | "execute" | "network" | "agent";
  namespace?: string;
  effect?: FabricActionEffect;
}
interface FabricAgentRequest {
  /** Canonical GitHub issue or pull request URL; omitted inherits the caller's item. */
  workItem?: string;
  /** Explicit run-history class; does not opt a non-auto task into routing. */
  routeClass?: string;
  /** Row of the host's model-policy class table. Required when the host configures that table; ignored otherwise. */
  policyClass?: string;
  /** Trusted protection snapshot; omitted remains unknown. */
  protected?: boolean;
  /** Deduplicate durable spawns on the same host; reuse for retries within 10 minutes (last 256 results). */
  idempotencyKey?: string;
  /** Omitted/inherit uses caller executor.kernel; concrete choices require Pi with extensions. */
  kernel?: FabricKernel | "inherit";
  task: string;
  /** Required placement capabilities; local always pins to Main, and unmet needs stay local. */
  needs?: string[];
  /** Up to 64 absolute selected-host inputs, each at most 4096 UTF-8 bytes and without NUL. */
  requires?: string[];
  /** "none": the task needs none of its cwd's files; remote placement ships no source. */
  source?: "none";
  name?: string;
  runner?: FabricAgentRunner;
  transport?: FabricTransport;
  model?: string;
  /** Named exception: non-blank and ≤200 chars. Defaults require reasons for gpt-6-astra, opus and claude; Claude/Opus must name an issue (#N or an http(s) /issues/N URL). */
  modelReason?: string;
  /** Compatibility alias for modelReason; modelReason wins. Claude/Opus exceptions require an issue reference. */
  opusReason?: string;
  persona?: string;
  thinking?: FabricThinking;
  /** Child thinking bounds; must lie inside this session's bounds. Levels outside are clamped. */
  thinkingBounds?: FabricThinkingBounds;
  tools?: string[];
  timeoutMs?: number;
  /** Unix niceness 0-19 for the child and its tools; only raises agents.nice. */
  nice?: number;
  extensions?: boolean;
  recursive?: boolean;
  /** Filesystem execution directory; relative paths resolve from the parent agent cwd. */
  cwd?: string;
  worktree?: boolean;
  /** Shell command run in the new worktree before launch. */
  worktreeSetup?: string;
  /** Pi only. branch: fork this conversation (last completed turn); snippet: prefix recent messages. */
  seed?: "task" | "branch" | "snippet";
  seedMessages?: number;
  /** Audited opt-out of the process task write default; cannot escape inherited confinement. */
  writePolicy?: "unrestricted";
  /** Pi only write confinement; explicit policies deny bash unless shell: "unconfined". */
  readOnly?: boolean;
  writableRoots?: string[];
  shell?: "deny" | "unconfined";
  /** Narrow the host-issued scope; omitted inherits it. Refused when this session is unscoped. */
  scope?: { grants: { resource: string; actions: ("read" | "write" | "execute")[] }[] };
  schema?: Record<string, unknown>;
  /** Extra child system instructions; supported by session and durable runs. */
  systemPrompt?: string;
  prompt?: string;
  instructions?: string;
  timeout_ms?: number;
  residency?: FabricParticipantResidency;
  /** Opt in to session persistence for hook-based observability and external trace ingestion. */
  persistSession?: boolean;
}
interface FabricHandoffCall {
  readonly ref: string;
}
interface FabricHandoffFacts {
  readonly calls: readonly FabricHandoffCall[];
  count(ref?: string | readonly string[]): number;
}
type FabricHandoffPredicate = (facts: Readonly<FabricHandoffFacts>) => boolean;
interface FabricHandoffRequest {
  /** Canonical GitHub issue or pull request URL; omitted inherits the caller's item. */
  workItem?: string;
  routeClass?: string;
  /** Row of the host's model-policy class table. Required when the host configures that table. */
  policyClass?: string;
  protected?: boolean;
  kernel?: FabricKernel | "inherit";
  /** Exact visible provider/id, model id, or configured alias; closest matches are refused. */
  model: string;
  task?: string;
  when?: FabricHandoffPredicate;
  name?: string;
  transport?: FabricTransport;
  thinking?: FabricThinking;
  tools?: string[];
  timeoutMs?: number;
  extensions?: boolean;
  recursive?: boolean;
  schema?: Record<string, unknown>;
  prompt?: string;
  instructions?: string;
  timeout_ms?: number;
}
interface FabricHandoffResult {
  scheduled: true;
  status: "deferred";
  boundary: "fabric_exec_end";
}
interface FabricMainAgentInfo {
  id: string;
  name: "Main";
  kind: "main";
  status: "idle" | "running" | "remote";
  runner: "pi";
  transport: "host";
  cwd?: string;
  sessionId?: string;
  model?: string;
  thinking?: string;
  startedAt?: number;
  updatedAt: number;
  pendingMessages: boolean;
  local: boolean;
}
interface FabricMainAgentBindingResult extends FabricMainAgentInfo {
  caller: string;
  previous: { model?: string; thinking?: string };
}
type FabricBindingTargetResult<Id extends string> = string extends Id
  ? FabricActorInfo | FabricMainAgentBindingResult
  : Id extends \`session:\${string}\` ? FabricMainAgentBindingResult : FabricActorInfo;
interface FabricPeerInfo {
  id: string;
  /** The root's fleet role, for example "project-agent". */
  role?: string;
  /** The checkout that owns the root's git common directory. */
  project?: string;
  /** Normalized repository origin, independent of checkout path or host. */
  repository?: string;
  /** False for print/JSON roots, which cannot receive messages or become project leads. */
  interactive?: boolean;
  name: string;
  kind: "peer";
  status: "idle" | "running";
  runner: "pi";
  transport: "host";
  cwd: string;
  sessionId: string;
  model?: string;
  thinking?: string;
  startedAt: number;
  updatedAt: number;
  pendingMessages: boolean;
  local: false;
  /** The remote host of a peer mirrored by the mesh bridge. */
  host?: string;
}
type FabricParticipantKind = "root" | "agent" | "actor";
type FabricParticipantResidency = "session" | "durable";
type FabricParticipantScope = "local" | "lineage" | "project";
type FabricParticipantCapability = "steer" | "followUp" | "stop" | "ask" | "actor-bindings" | "attach" | "fabric";
interface FabricParticipantInfo {
  format: 1;
  id: string;
  /** The root's fleet role, for example "project-agent". */
  role?: string;
  /** The checkout that owns the root's git common directory. */
  project?: string;
  /** Normalized repository origin, independent of checkout path or host. */
  repository?: string;
  /** False for print/JSON roots, which cannot receive messages or become project leads. */
  interactive?: boolean;
  /** Reserved remote Main setter advertisement; currently false/absent. */
  mainBindings?: boolean;
  kind: FabricParticipantKind | "provider";
  rootId: string;
  ownerHostId: string;
  ownerIdentityId: string;
  ownerIncarnation?: string;
  parentId?: string;
  name: string;
  status: string;
  runner?: FabricAgentRunner;
  provider?: string;
  transport: FabricTransport | "host";
  capabilities: FabricParticipantCapability[];
  cwd?: string;
  sessionId?: string;
  model?: string;
  thinking?: string;
  startedAt: number;
  updatedAt: number;
  finishedAt?: number;
  pendingMessages?: boolean;
  currentTool?: string;
  turns?: number;
  toolCalls?: number;
  usage?: { input: number; output: number; cacheRead: number; cacheWrite: number; cost: number };
  actorQueued?: number;
  actorMessages?: number;
  /** Accepted actor activation without a launched worker. */
  actorPreparing?: FabricActorInfo["preparing"];
  controlProtocol: "v1" | "legacy";
  /** The remote host of a root mirrored by the mesh bridge; never a local owner. */
  remoteHost?: string;
  residency: FabricParticipantResidency;
  local: boolean;
  stale: boolean;
}
type FabricLifecycleEventType =
  | "pi.input"
  | "pi.agent_start"
  | "pi.agent_end"
  | "pi.turn_end"
  | "pi.agent_settled"
  | "pi.tool_error"
  | "pi.session_compact"
  | "run.spawned"
  | "run.completed"
  | "run.failed"
  | "run.stopped"
  | "run.timed_out"
  | "run.resumed"
  | "run.detached"
  | "tokens.usage"
  | "component.state";
type FabricLifecycleDelivery = "steer" | "followUp";
interface FabricLifecycleSource {
  id: string;
  name: string;
  kind: FabricParticipantKind;
  rootId: string;
  runner: FabricAgentRunner;
  ownerHostId?: string;
  ownerIdentityId?: string;
}
interface FabricLifecycleEvent {
  version: 1;
  id: string;
  sequence: number;
  event: FabricLifecycleEventType;
  source: FabricLifecycleSource;
  occurredAt: number;
  publishedAt: number;
  runId?: string;
  status?: string;
  data?: unknown;
}
interface FabricLifecycleSubscription {
  format: 1;
  id: string;
  from: string;
  events: FabricLifecycleEventType[];
  to: string;
  delivery: FabricLifecycleDelivery;
  triggerTurn: boolean;
  once: boolean;
  afterSequence: number;
  createdAt: number;
  updatedAt: number;
  createdBy: { id: string; name: string; kind: "main" | "agent" | "actor"; sessionId?: string };
  lastDeliveredAt?: number;
  lastEventId?: string;
  lastError?: string;
}
interface FabricTargetTerminalError extends Error {
  readonly reason: "run-ended";
  readonly deliveryStatus: "undelivered";
  readonly runState: "final-answer-pending" | "final-answer-recorded" | "completed" | "failed" | "stopped" | "timed_out";
  readonly code: "FABRIC_TARGET_TERMINAL";
  readonly targetId: string;
  readonly finalAnswerReceiptId: string;
}
interface FabricTargetTerminalNotice {
  code: "FABRIC_TARGET_TERMINAL";
  targetId: string;
  messageId: string;
  delivery: "steer" | "followUp";
  finalAnswerReceiptId: string;
  sender?: { id: string; kind: "main" | "actor" | "agent" | "remote"; name?: string; verified: "mesh" | "bridge" };
}
interface FabricAgentHandle {
  /** Spawn-time accounting snapshot. Older records can omit these fields. */
  parentSession?: string | null;
  parentRun?: string | null;
  workItem?: string | null;
  /** A model-chosen tiny shortening was ignored; use >=300000ms for lane/audit timeboxes. */
  timeoutNote?: { code: "AGENT_TIMEOUT_BELOW_SHORTENING_FLOOR"; requestedTimeoutMs: number; effectiveTimeoutMs: number; minimumTimeoutMs: number };
  /** Policy switch/audit diagnostics; warnings never override the run status. */
  warnings?: string[];
  /** Spawn catalog discovery failed open when unverified. */
  modelVerification?: "verified" | "unverified";
  /** Durable answer boundary; does not confirm native worker/tree exit. */
  finalAnswerReceipt?: { id: string; recordedAt: number };
  /** Canonical Fabric release actually selected for this process child. */
  fabricRelease?: string;
  followUpDeliveries?: FabricFollowUpDelivery[];
  routeClass?: string;
  routeClassSource?: "explicit" | "derived";
  protected?: boolean;
  /** Host-stamped admission against the shared model-policy document. */
  modelPolicy?: {
    policyVersion: 1;
    policySha256: string;
    class: string;
    row: {
      class: string;
      workload: { id: string; text: string };
      v1_roles: string[];
      v2_points: unknown[];
      allowed: { provider_family: "openai" | "anthropic"; model: string; thinking: "low" | "medium" | "high" | "xhigh" | "max" }[];
      reviewer_provider_differs_from_writer: boolean;
      pending?: unknown;
    };
    exceptionLink?: string;
    /** Absent until the pair reaches the provider callback. */
    dispatched?: { model: string; thinking: "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" };
  };
  /** Original spawn brief metadata. task.txt may later contain a continuation. */
  promptSha256?: string;
  promptBytes?: number;
  promptPath?: string;
  /** Current task.txt bytes, updated on same-run continuation. */
  inputSha256?: string;
  inputBytes?: number;
  promptRetentionDropped?: boolean;
  promptRetentionMismatch?: boolean;
  /** Immediate spawning participant, distinct from rootId. */
  spawner?: { id: string; kind: "main" | "agent" | "actor"; runId?: string };
  /** Present on terminal status snapshots when the full log was retained. */
  compactionSkipped?: string;
  /** One-based FIFO admission position; present only while queued. */
  queuePosition?: number;
  /** Resolved Fabric kernel, absent for non-Fabric runners. */
  kernel?: FabricKernel;
  id: string;
  name: string;
  status: string;
  runner: FabricAgentRunner;
  /** Local execution metadata is absent for hosted participants. */
  transport?: FabricTransport;
  cwd?: string;
  rootId?: string;
  parentId?: string;
  depth?: number;
  generation?: number;
  model?: string;
  thinking?: FabricThinking;
  /** Present only when the requested level was clamped into thinking bounds. */
  requestedThinking?: FabricThinking;
  actorId?: string;
  actorName?: string;
  sessionId?: string;
  runnerSessionId?: string;
  runnerSessionIds?: string[];
  mainAgentId?: string;
  fabricSessionId?: string;
  attachCommand?: string;
  branch?: string;
  worktree?: string;
  text?: string;
  value?: unknown;
  error?: string;
  logFile?: string;
  residency?: FabricParticipantResidency;
}
interface FabricRemoteControlResult {
  queued: true;
  messageId: string;
  routed: "mesh";
  acknowledged: true;
}
interface FabricAgentResult extends FabricAgentHandle {
  /** Caller-supplied model justification, retained on the run record. */
  modelReason?: string;
  /** Resolution marker (alias name or closest); does not replace the observed model. */
  via?: string;
  /** Canonical launch selection when via is present; may differ from observed model. */
  selectedModel?: string;
  /** Terminal event-log optimization was skipped; the full original log remains. */
  compactionSkipped?: string;
  task: string;
  startedAt: number;
  finishedAt?: number;
  turns: number;
  inferenceStarted?: boolean;
  toolCalls: number;
  text: string;
  value?: unknown;
  error?: string;
  usage: { input: number; output: number; cacheRead: number; cacheWrite: number; cost: number };
  pendingMessages?: { steering: string[]; followUp: string[] };
  currentToolStartedAt?: number;
  followUpDeliveries?: FabricFollowUpDelivery[];
  /** worktree: true runs; worktree stays the path. */
  worktreeResult?: {
    path: string; branch?: string; baseRef?: string; changedFiles: string[];
    diffstat: { files: number; insertions: number; deletions: number }; kept: boolean; diffError?: string;
  };
}
interface FabricModelInfo {
  runner?: FabricAgentRunner;
  provider: string;
  id: string;
  name: string;
  key: string;
  value?: string;
  resolvedModel?: string;
  displayName?: string;
  description?: string;
  supportsEffort?: boolean;
  supportedEffortLevels?: string[];
  supportsAdaptiveThinking?: boolean;
  supportsFastMode?: boolean;
  supportsAutoMode?: boolean;
}
interface FabricLogLine {
  index?: number;
  offset: number;
  raw: string;
  parsed?: unknown;
}
interface FabricAgentLog {
  id: string;
  runDirectory: string;
  logFile: string;
  status?: FabricAgentResult;
  events: FabricLogLine[];
  hasMore: boolean;
  before?: number;
  generation?: string;
}
interface FabricActorLog {
  actorId: string;
  actorName: string;
  sessionFile: string;
  logDir: string;
  session: FabricLogLine[];
  sessionHasMore: boolean;
  sessionBefore?: number;
  sessionGeneration?: string;
  run?: {
    runId: string;
    eventsFile: string;
    status?: FabricAgentResult;
    events: FabricLogLine[];
    hasMore: boolean;
    before?: number;
    generation?: string;
  };
  retainedRuns: string[];
}
interface FabricCapabilityActionHead {
  key: string;
  parentKey: string;
  ref: string;
  name: string;
  description: string;
  descriptorHash: string;
  risk: "read" | "write" | "execute" | "network" | "agent";
  namespace?: string;
  effect?: FabricActionEffect;
}
interface FabricCapabilityProviderHead {
  key: string;
  parentKey: string;
  name: string;
  description: string;
  descriptorHash: string;
  actions: FabricCapabilityActionHead[];
}
interface FabricCapabilityCatalog {
  kind: "pi-fabric.capability-catalog";
  version: 1;
  root: {
    key: "capability:fabric";
    name: "Fabric capabilities";
    description: string;
    descriptorHash: string;
  };
  providers: FabricCapabilityProviderHead[];
  totalActions: number;
  indexedActions: number;
  complete: boolean;
  reasons: string[];
}
interface FabricToolsApi {
interface FabricActionListEnvelope {
  kind: "pi-fabric.action-list";
  version: 1;
  actions: FabricAction[];
  /** Full visible-action count before paging. */
  total: number;
  /** True when total exceeds the returned page: more actions exist. */
  truncated: boolean;
  limit: number;
}
interface FabricActionSearchBackend {
  requested: "semantic";
  used: "semantic" | "lexical";
  degraded: boolean;
  model?: string;
  usage?: { inputTokens: number; outputTokens: number };
  abstained?: boolean;
  reason?: "timeout" | "rate_limited" | "service_unavailable";
}
interface FabricActionSearchEnvelope {
  kind: "pi-fabric.action-search";
  version: 1;
  actions: FabricAction[];
  backend: FabricActionSearchBackend;
}
interface FabricToolsApi {
  [name: string]: any;
  providers(): Promise<Array<{ name: string; description: string }>>;
  catalog(args?: { provider?: string; limit?: number }): Promise<FabricCapabilityCatalog>;
  /**
   * Capped discovery page: default 100 entries, silently truncated (hard cap
   * 1000). A short result never proves an action is absent — confirm with
   * search() or pass envelope: true to get totals and a truncated flag.
   */
  list(args?: { provider?: string; namespace?: string; query?: string; limit?: number; envelope?: boolean }): Promise<FabricAction[] | FabricActionListEnvelope>;
  search(args: { query: string; limit?: number; searchMode?: "lexical" | "semantic" }): Promise<FabricAction[] | FabricActionSearchEnvelope>;
  describe(args: { ref: string }): Promise<FabricAction>;
  call(args: { ref: string; args?: Record<string, unknown> }): Promise<unknown>;
  progress(args: { message: string }): Promise<void>;
  models: FabricNativeModels;
}
interface FabricCapturedToolResult {
  content: Array<{ type: string; text?: string; [key: string]: unknown }>;
  text: string;
  details?: unknown;
  isError: boolean;
  terminate?: boolean;
  source: { path: string; source: string; scope: string; origin: string; baseDir?: string };
}
interface FabricCapturedTool {
  (args?: Record<string, unknown>): Promise<FabricCapturedToolResult>;
}
type FabricExtensionsApi = Record<string, FabricCapturedTool>;
// String-primary tools (read/bash/powershell/grep/find/ls) accept a bare string; the
// runtime proxy coerces it to { <primaryField>: string }. Lets the model write
// the natural form (pi.bash("ls")) instead of pi.bash({ command: "ls" }).
// Return shapes differ by tool: read/grep/find/ls return their text as a bare
// string (e.g. const src: string = await pi.read({ path })); shell/edit/write
// return { ok, output, details } (e.g. const { output } = await pi.bash(...)).
// Common alias keys (cmd→command, query→pattern, file→path, dir→path) and a
// flat edit shape ({ path, oldText, newText }) are also accepted; the runtime
// proxy normalizes them to the canonical form before the host validates args.
// Bash timeout is measured in seconds; timeoutMs is converted from milliseconds.
// After executor.shellHangMs the await still resolves ok: true with a still-running
// notice, pid, and live output path in details; background: true (alias
// run_in_background) detaches immediately. The process keeps writing that file.
// Extended near-miss repairs: find's name/filename/glob → pattern, write's
// data → content, ls's folder → path, bash's script → command; numeric option
// fields (limit/offset/context/timeout) also accept numeric strings, coerced
// at runtime (2322 diagnostics are suppressed by the type-checker by design).
// String-primary tools also take a two-arg (primary, options) form —
// pi.read("index.ts", { limit: 120 }) merges to { path, ...options } at
// runtime, the positional string winning the primary field on conflict.
// shell/edit/write envelopes are proxy-guarded so string-method access
// (.trim(), .split(), iteration) fails with an actionable TypeError pointing
// at .output instead of QuickJS's context-free "not a function" — property-
// miss (2339) checks are suppressed by design, so the runtime gives the hint.
type PiPathArgument = {
  path?: string;
  file?: string;
  absolutePath?: string;
  file_path?: string;
  filePath?: string;
  filepath?: string;
  pathname?: string;
  target_file?: string;
  targetFile?: string;
  absolute_path?: string;
  fileAbsolutePath?: string;
};
type PiOptionalPathArgument = {
  path?: string;
  file?: string;
  absolutePath?: string;
  file_path?: string;
  filePath?: string;
  filepath?: string;
  pathname?: string;
  target_file?: string;
  targetFile?: string;
  absolute_path?: string;
  fileAbsolutePath?: string;
  dir?: string;
  folder?: string;
  directory?: string;
  directoryPath?: string;
};
type PiOldTextArgument = {
  oldText?: string;
  old?: string;
  old_string?: string;
  oldString?: string;
  old_str?: string;
  oldStr?: string;
  from?: string;
  old_value?: string;
  old_text?: string;
  oldContent?: string;
  old_content?: string;
};
type PiNewTextArgument = {
  newText?: string;
  new?: string;
  replacement?: string;
  new_string?: string;
  newString?: string;
  new_str?: string;
  newStr?: string;
  to?: string;
  new_value?: string;
  new_text?: string;
  newContent?: string;
  new_content?: string;
};
type PiEditOperation = PiOldTextArgument & PiNewTextArgument & { all?: boolean };
type PiCommandArgument = { command?: string; cmd?: string; shell?: string; cmdline?: string; script?: string; commandLine?: string };
type PiContentArgument = { content?: string; contents?: string; body?: string; text?: string; data?: string; fileContent?: string };
type PiGrepPatternArgument = { pattern?: string; query?: string; regex?: string; search?: string; q?: string; expression?: string; text?: string };
type PiFindPatternArgument = { pattern?: string; query?: string; regex?: string; search?: string; name?: string; filename?: string; glob?: string; expression?: string; include?: string };
// Two-arg (primary, options) bags for the string-primary tools. Only option
// aliases belong here (max/start/ctx/ic/...), never primary-field aliases —
// the primary field comes from the positional string.
type PiReadOptions = { offset?: number; limit?: number; start?: number; max?: number };
// cwd is honored per call by the pi provider, which binds the command to a
// shell definition rooted there; relative paths resolve from the session cwd.
// The alias spellings mirror the shell entries in __piArgAliases: the
// runtime repairs them, so the checker has to accept the same spellings or a
// repairable call is rejected before it ever reaches the sandbox.
type PiShellOptions = {
  timeout?: number; timeoutMs?: number; settle?: boolean;
  background?: boolean; run_in_background?: boolean;
  description?: string;
  /** Opt-in line events; implies background. ui never wakes the model; wake may start an owning-agent turn. */
  monitor?: { delivery: "ui" | "wake"; timeoutMs?: number; intervalMs?: number; match?: string };
  cwd?: string; workdir?: string; directory?: string; workingDirectory?: string;
};
type PiBashOptions = PiShellOptions & {
  /** Owned by an external jev-fabric store (macOS/Linux): keeps running if Pi exits and reattaches on resume. Implies background. */
  durable?: boolean;
  /** Durable only: on exit publish {kind ?? "task.completed", data:{taskId, exitCode, description?}}. */
  notify?: { topic: string; kind?: string };
};
type PiPowerShellOptions = PiShellOptions;
type PiGrepOptions = { path?: string; glob?: string; globPattern?: string; ignoreCase?: boolean; ic?: boolean; caseInsensitive?: boolean; literal?: boolean; context?: number; ctx?: number; limit?: number; max?: number };
type PiFindOptions = { path?: string; limit?: number; max?: number };
type PiLsOptions = { limit?: number; max?: number };
type PiReadArgument = string | (PiPathArgument & PiReadOptions);
type PiBashArgument = string | (PiCommandArgument & PiBashOptions);
type PiPowerShellArgument = string | (PiCommandArgument & PiPowerShellOptions);
type PiEditFlatArgument = PiPathArgument & PiOldTextArgument & PiNewTextArgument & { all?: boolean };
type PiEditArgument = PiPathArgument & ({ edits: PiEditOperation[]; all?: boolean } | PiEditFlatArgument);
type PiWriteArgument = string | (PiPathArgument & PiContentArgument);
type PiGrepArgument = string | (PiGrepPatternArgument & PiGrepOptions);
type PiFindArgument = string | (PiFindPatternArgument & PiFindOptions);
type PiLsArgument = string | (PiOptionalPathArgument & PiLsOptions);
type PiNumericString<T> = T extends number ? T | string : T;
type PiNumericStringOptions<T> = { [K in keyof T]: PiNumericString<T[K]> };
type PiReadCompatibilityArgument = string | (PiPathArgument & PiNumericStringOptions<PiReadOptions>);
type PiBashCompatibilityArgument = string | (PiCommandArgument & PiNumericStringOptions<PiBashOptions>);
type PiPowerShellCompatibilityArgument = string | (PiCommandArgument & PiNumericStringOptions<PiPowerShellOptions>);
type PiEditCompatibilityArgument = PiEditFlatArgument;
type PiWriteCompatibilityArgument = PiWriteArgument;
type PiGrepCompatibilityArgument = string | (PiGrepPatternArgument & PiNumericStringOptions<PiGrepOptions>);
type PiFindCompatibilityArgument = string | (PiFindPatternArgument & PiNumericStringOptions<PiFindOptions>);
type PiLsCompatibilityArgument = string | (PiOptionalPathArgument & PiNumericStringOptions<PiLsOptions>);
interface PiToolsApi {
  read(args: PiReadArgument, options?: PiReadOptions): Promise<string>;
  bash(args: PiBashArgument, options?: PiBashOptions): Promise<{ ok: true; output: string; details: unknown } | { ok: false; output: string; details: null; exitCode: number; error: string }>;
  powershell(args: PiPowerShellArgument, options?: PiPowerShellOptions): Promise<{ ok: true; output: string; details: unknown } | { ok: false; output: string; details: null; exitCode: number; error: string }>;
  edit(args: PiEditArgument): Promise<{ ok: true; output: string; details: unknown }>;
  edit(path: string, oldText: string, newText: string): Promise<{ ok: true; output: string; details: unknown }>;
  write(args: PiWriteArgument): Promise<{ ok: true; output: string; details: unknown }>;
  write(path: string, content: string): Promise<{ ok: true; output: string; details: unknown }>;
  grep(args: PiGrepArgument): Promise<string>;
  grep(pattern: string, path?: string | PiGrepOptions, limit?: number): Promise<string>;
  find(args: PiFindArgument): Promise<string>;
  find(pattern: string, path?: string | PiFindOptions, limit?: number): Promise<string>;
  ls(args?: PiLsArgument, options?: PiLsOptions): Promise<string>;
}
type FabricActorHostEvent =
  | "resources_discover"
  | "session_start"
  | "session_info_changed"
  | "session_before_switch"
  | "session_before_fork"
  | "session_before_compact"
  | "session_compact"
  | "session_shutdown"
  | "session_before_tree"
  | "session_tree"
  | "input"
  | "before_agent_start"
  | "agent_start"
  | "agent_end"
  | "agent_settled"
  | "turn_start"
  | "turn_end"
  | "message_start"
  | "message_update"
  | "message_end"
  | "context"
  | "before_provider_headers"
  | "before_provider_request"
  | "after_provider_response"
  | "tool_execution_start"
  | "tool_call"
  | "tool_execution_update"
  | "tool_result"
  | "tool_execution_end"
  | "model_select"
  | "thinking_level_select"
  | "user_bash"
  | "tool_error";
type FabricActorDelivery = "mailbox" | "steer" | "followUp" | "nextTurn";
interface FabricActorHostMediaDescriptor {
  readonly type: "image";
  readonly mediaIndex: number;
  readonly mimeType: string;
}
interface FabricActorHostSignal {
  readonly payload: unknown;
  readonly media?: readonly FabricActorHostMediaDescriptor[];
  readonly idle: boolean;
  readonly observedAt: number;
}
type FabricActorActivation =
  | { readonly kind: "hostEvent"; readonly id: string; readonly source: string; readonly sequence: number; readonly createdAt: number; readonly event: FabricActorHostEvent; readonly mainRevision: number; readonly taskRevision: number; readonly signal?: FabricActorHostSignal }
  | { readonly kind: "direct"; readonly id: string; readonly source: string; readonly sequence: number; readonly createdAt: number }
  | { readonly kind: "mesh"; readonly id: string; readonly source: string; readonly sequence: number; readonly createdAt: number; readonly topic: string; readonly data?: any };
interface FabricActorRecordsOptions { topic: string; maxEntries?: number; maxAgeMs?: number }
interface FabricActorRecord { readonly state: "held" | "waited" | "answered" | "open"; readonly at: string; readonly fresh: boolean }
interface FabricActorRecordsView { readonly get: (key: string) => Readonly<FabricActorRecord> | undefined }
interface FabricActorValidityFacts {
  readonly activation: Readonly<FabricActorActivation>;
  readonly current: Readonly<{ latestActivationSequence: number; mainRevision: number; taskRevision: number; idle: boolean; now: number; records?: FabricActorRecordsView }>;
}
type FabricActorValidityDecision = boolean | { valid: boolean; reason?: string };
type FabricActorBindingScope = "session" | "project";
interface FabricActorRunBinding { model?: string; modelReason?: string; thinking?: FabricThinking }
type FabricActorActivationFilterScalar = string | number | boolean | null;
/** One test on a payload field; exactly one of equals, in, exists. A missing field never matches. */
interface FabricActorActivationFilterPredicate {
  /** Dotted path (arrays fan out); a list gives alternatives, the first path with a value is used. */
  path: string | string[];
  equals?: FabricActorActivationFilterScalar;
  in?: FabricActorActivationFilterScalar[];
  exists?: true;
}
/** A SKIP rule: it matches when every given field matches, unless every unless predicate matches. */
interface FabricActorActivationSkipRule {
  id: string;
  /** Item sources such as "mesh:ops.owner" or "host:tool_error"; a trailing * matches a prefix. */
  source?: string[];
  topic?: string[];
  kind?: string[];
  where?: FabricActorActivationFilterPredicate[];
  unless?: FabricActorActivationFilterPredicate[];
}
type FabricActorActivationFilter = Array<"hold" | "never-message-events" | FabricActorActivationSkipRule>;
type FabricActorValidWhile = (facts: Readonly<FabricActorValidityFacts>) => FabricActorValidityDecision;
/** Leading plus latest-trailing admission for host agent_settled only, per actor/source session. */
interface FabricActorActivationPolicy {
  /** Non-negative safe integer milliseconds; omitted activation or 0 is off. Pending retains its original boundary on restart. */
  minIntervalMs: number;
}
/** Leading-edge batching of original event envelopes; 0 is the single-event default. */
interface FabricActorBatching {
  batchWindowMs?: number;
  /** Maximum 1000; default 50. */
  batchMax?: number;
  /** Aggregate serialized event/image bytes; default 256 KiB. Single oversized events run alone. */
  batchMaxBytes?: number;
}
/** Exactly one instruction source; file bytes are verified on the owning host. */
type FabricActorInstructionsSource =
  | { instructions: string; instructionsFile?: never; sha256?: never }
  | { instructions?: never; instructionsFile: string; sha256: string };
/** Exact claim revision; this token is not authority and native admission still validates it. */
interface FabricActorSlotClaim {
  key: string;
  ifVersion: number;
}
interface FabricActorRequestBase extends FabricActorBatching {
  /** Canonical GitHub issue or pull request URL; omitted inherits at creation. */
  workItem?: string;
  /** Deduplicate durable creates on the same host; reuse for retries within 10 minutes (last 256 results). */
  idempotencyKey?: string;
  /** Reuse the exact won revision with the same retry identity; never refresh after uncertainty. */
  slotClaim?: FabricActorSlotClaim;
  /** Fixed at creation; ask/tell cannot change language. Global templates resolve inheritance on import. */
  kernel?: FabricKernel | "inherit";
  /** Actor-only backend, fixed at creation; omitted policy is inherited on creation or template import. */
  pythonRuntime?: "cpython" | "monty";
  scope?: "session" | "project" | "global";
  name: string;
  events?: FabricActorHostEvent[];
  topics?: string[];
  responseMode?: "text" | "directive";
  coalesce?: boolean;
  /** Dotted path into a mesh event's data; a queued event with the same value is replaced. */
  coalesceKey?: string;
  /** Opt-in occurrence path into the full mesh event (e.g. data.key); persistent durable
   * actors skip the last 256 successful keys across restart. Independent of coalesceKey. */
  dedupeKey?: string;
  /** Immediate leading agent_settled plus latest trailing at the original boundary; other kinds unaffected. */
  activation?: FabricActorActivationPolicy;
  /** Skip-only rules checked before a queued mesh or host event runs the model. */
  activationFilter?: FabricActorActivationFilter;
  /** Age from dead-letter recorded time; default 6 h, 0 = unlimited. Stale entries are archived. */
  deadLetterReplayMaxAgeMs?: number;
  /** Per-activation shadow routing; requires explicit model/thinking. */
  routeClass?: "status-groom";
  /** Row of the host's model-policy class table for every activation. Required when the host configures that table. */
  policyClass?: string;
  /** Required clear trusted state; review/security/audit/needs-security-pass must be true. */
  protected?: boolean;
  runner?: FabricAgentRunner;
  model?: string;
  /** Named exception: non-blank and ≤200 chars. Defaults require reasons for gpt-6-astra, opus and claude; Claude/Opus must name an issue (#N or an http(s) /issues/N URL). */
  modelReason?: string;
  /** Compatibility alias for modelReason; modelReason wins. Claude/Opus exceptions require an issue reference. */
  opusReason?: string;
  thinking?: FabricThinking;
  tools?: string[];
  transport?: FabricTransport;
  timeoutMs?: number;
  timeout_ms?: number;
  /** Unix niceness 0-19 for this actor's runs; only raises agents.nice. */
  nice?: number;
  extensions?: boolean;
  requires?: Array<string | { ref: string; optional?: boolean }>;
  inferenceContext?: "full-history" | "activation";
  validWhile?: FabricActorValidWhile;
  /** Bounded host projection; default 512 entries, cap 4096, maxAgeMs default 6 h. Unknown is undefined. */
  records?: FabricActorRecordsOptions;
  residency?: FabricParticipantResidency;
}
type FabricActorRequest = FabricActorRequestBase & FabricActorInstructionsSource & (
  | { delivery?: "mailbox"; triggerTurn?: false }
  | { delivery: "nextTurn"; triggerTurn?: false }
  | { delivery: "steer" | "followUp"; triggerTurn: boolean }
);
/** A stored global template. The registry keeps validWhile as source; it is not callable. */
type FabricActorTemplate = Omit<FabricActorRequestBase, "validWhile" | "timeout_ms" | "slotClaim"> & {
  instructions: string;
  id: string;
  createdAt: number;
  updatedAt: number;
  events: FabricActorHostEvent[];
  topics: string[];
  delivery: FabricActorDelivery;
  responseMode: "text" | "directive";
  triggerTurn: boolean;
  coalesce: boolean;
  coalesceKey?: string;
  /** Opt-in occurrence path into the full mesh event (e.g. data.key); persistent durable
   * actors skip the last 256 successful keys across restart. Independent of coalesceKey. */
  dedupeKey?: string;
  runner: FabricAgentRunner;
  activationFilterError?: string;
  validWhile?: { version: 1; source: string };
  records?: FabricActorRecordsOptions;
};
// Mirror actors/types.ts: guest programs use the same live actor states and diagnostics.
type FabricActorStatus = "dormant" | "idle" | "queued" | "preparing" | "waiting" | "running" | "stopped" | "failed" | "failing-preparation";
interface FabricActorActivationIdentity {
  actorId: string;
  name: string;
  rootId: string;
  ownershipToken: string;
  instructionsDigest: string;
  roleStamp?: string;
}
interface FabricActorQueueCounts { queued: number; parked: number; overflow: number; deadLetter: number; inFlight: number; settled: number }
/** Returned by agents.requeueArchived. */
interface FabricActorRequeueResult {
  id: string;
  archive: string;
  sha256: string;
  requeued: number;
  filtered: number;
  /** Archived items a newer queued item with the same coalesce key already covers (it kept its place and payload). */
  superseded: number;
  alreadyRequeued: number;
  skipped: Array<{ itemId: string; source: string; reason: string }>;
  /** Archived items the actor did not take now (a full queue and overflow), and those behind them; a later call offers them again. */
  notQueued: Array<{ itemId: string; source: string; reason: string }>;
}
interface FabricActorInfo extends FabricActorBatching {
  workItem?: string | null;
  /** Only on agents.stop({ dropQueued: true }) when work was archived: the archive, its sha256 and what it holds. */
  stoppedQueue?: { archive: string; sha256: string; counts: FabricActorQueueCounts };
  /** Only on agents.setActivationFilter({ dropQueued: true }): queued items moved to the dead-letter queue. */
  movedToDeadLetter?: number;
  /** Only on agents.setActivationFilter({ dropQueued: true }): dead-letter backlog items now held in place. */
  heldInDeadLetter?: number;
  /** Resolution marker (alias name or closest); does not replace the effective model. */
  via?: string;
  /** Canonical selection when via is present; session bindings may select a different model. */
  selectedModel?: string;
  kernel?: FabricKernel;
  pythonRuntime?: "cpython" | "monty";
  id: string;
  /** sha256 (hex) of the actor's default instructions; compare after setInstructions. */
  instructionsDigest?: string;
  /** Length of those instructions (JavaScript string length). */
  instructionsLength?: number;
  scope: "session" | "project";
  name: string;
  rootId?: string;
  ownershipToken?: string;
  /** The session that owns and runs the actor, whoever reads it; binding.sessionId is the reading session. */
  ownerSessionId?: string;
  status: FabricActorStatus;
  runner: FabricAgentRunner;
  events: FabricActorHostEvent[];
  topics: string[];
  delivery: FabricActorDelivery;
  responseMode: "text" | "directive";
  triggerTurn: boolean;
  coalesce: boolean;
  coalesceKey?: string;
  /** Opt-in occurrence path into the full mesh event (e.g. data.key); persistent durable
   * actors skip the last 256 successful keys across restart. Independent of coalesceKey. */
  dedupeKey?: string;
  activation?: FabricActorActivationPolicy;
  activationFilter?: FabricActorActivationFilter;
  /** Effective replay age limit in milliseconds; 0 = unlimited. */
  deadLetterReplayMaxAgeMs?: number;
  /** Skips since the filter was last set/cleared; null last fields mean no skip yet. */
  filterSkipped: { count: number; lastKey: string | null; lastTopic: string | null; lastAt: number | null };
  activationFilterExpiresAt?: number;
  filteredCount?: number;
  lastFilteredAt?: number;
  /** The stored filter cannot be read: it is kept but not applied (every event is delivered). */
  activationFilterError?: string;
  /** Named exception for the effective model, retained for metering. */
  modelReason?: string;
  model?: string;
  thinking?: FabricThinking;
  routeClass?: "status-groom";
  policyClass?: string;
  protected?: boolean;
  binding?: FabricActorRunBinding & { scope: "session"; sessionId: string; updatedAt?: number };
  projectDefaults?: FabricActorRunBinding & { scope: "project" };
  tools?: string[];
  timeoutMs?: number;
  nice?: number;
  extensions?: boolean;
  requirements?: Array<{ ref: string; optional?: boolean }>;
  capabilityDigest?: string;
  missingCapabilities?: string[];
  /** Persistent reason an activation is blocked; cleared after a later successful activation.
   * class is "transient" or "hard"; classification says why. Only a transient code
   * (provider-transient, activation-window-lost, child-exit-before-admission, preparation-timeout)
   * carries backoffMs and retryAt, its expiry: from then on the block no longer gates routing and is
   * reported as activationBlockExpired instead, and the next activation is its probe
   * (smarty-dev#8487, smarty-dev#6509). Credential, permission, security-policy, quota,
   * invalid-request, context-overflow, failing-preparation and unknown are hard and stay blocked.
   * since starts the same-code streak; blockedAt is its latest failure. */
  activationBlocked?: { reason: string; code: string; class?: "transient" | "hard"; since: number; blockedAt?: number; count: number;
    retryAt?: number; backoffMs?: number; classification?: string };
  /** History of a transient block whose cooldown ended; the next activation is its probe.
   * A transient failure of the probe blocks again with the backoff doubled (to the cap); a
   * completed run clears it. */
  activationBlockExpired?: { lastBlockedReason: string; code: string; class?: "transient" | "hard"; since: number; blockedAt?: number;
    count: number; backoffMs?: number; expiredAt: number; classification?: string };
  inferenceContext?: "full-history" | "activation";
  validWhile?: { version: 1; source: string };
  records?: FabricActorRecordsOptions;
  residency: FabricParticipantResidency;
  queued: number;
  messages: number;
  createdAt: number;
  updatedAt: number;
  /** Stopped only: explicit (agents.stop/remove), directive (its own stop) or host-exit (its session Main exited; that session's restart revives it). */
  stopReason?: "explicit" | "directive" | "host-exit";
  /** Fenced terminal foreign session-root record; never grants adoption. Its own session's restart revives it. */
  sessionOrphan?: { oldRoot: string; oldHost: string; lastUpdated: number; orphanedAt: number; reason: string; leadName?: string; role?: string; alarmPublishedAt?: number };
  /** Last settled run, not the run currently in flight. */
  lastRunId?: string;
  /** Accepted activation without a worker: bounded setup, or waiting for admission. */
  preparing?: {
    phase: string;
    startedAt: number;
    ageS: number;
    attempts: number;
    runId?: string;
    queuePosition?: number;
  };
  /** Present only when the current execution owner reports an in-flight run. */
  inFlightRun?: { id: string; startedAt: number; ageS: number };
  /** Removal pending behind an in-flight run; state includes a useful progress note. */
  removal?: { requestedAt: number; runId?: string; runStartedAt?: number; state: string };
  lastError?: string;
  sessionFile?: string;
  logDir?: string;
}
/** Live read view: unknown owner state is not idle; omitted counts are unavailable, not zero. */
type FabricActorReadInfo = Omit<FabricActorInfo, "status" | "queued" | "messages"> & {
  status: FabricActorInfo["status"] | "unknown";
  queued?: number;
  messages?: number;
  roleStamp?: string;
};
type FabricActorSelfReadInfo = Partial<FabricActorReadInfo> & Pick<FabricActorActivationIdentity,
  "name" | "rootId" | "ownershipToken" | "instructionsDigest" | "roleStamp"> & {
    id: string;
    status: "unknown";
  };
interface FabricModelSwitchRequest {
  /** provider/id, a models.aliases name, or a search term; resolution tries aliases first, then exact matches, then the closest fuzzy match (recency from pi-model-sort breaks ties) against authenticated models. */
  model: string;
  /** Optional provider filter applied before matching (e.g. "anthropic"). */
  provider?: string;
}
interface FabricModelSwitchResult {
  switched: boolean;
  /** Active model as provider/id after the call (unchanged when reason is "already-active"). */
  model: string;
  name?: string;
  /** Previously active provider/id when known. Absent for already-active results. */
  previous?: string;
  /** Set when the selector resolved through a configured models.aliases name. */
  alias?: string;
  /** How the selector resolved: the alias name, or one of closest/recent/latest for inexact picks. Absent for exact provider/id or bare-id matches. */
  via?: string;
  reason?: "already-active";
}
interface FabricActorMessage {
  id: string;
  actorId: string;
  actorName: string;
  direction: "in" | "out";
  source: string;
  createdAt: number;
  text?: string;
  data?: unknown;
  action?: "silent" | "message" | "stop";
  runId?: string;
  error?: string;
  stale?: boolean;
  reason?: string;
}
// agentId/agent_id spellings repair to id during agent arg normalization.
type FabricAgentTargetArgs = { id: string; agentId?: string; agent_id?: string };
/**
 * Message target for agents.ask/tell/steer/followUp: id (documented) or its
 * alias to, the mesh.publish spelling. Give one target; a session id takes
 * the form id: "session:<sessionId>".
 */
type FabricMessageTarget =
  | { id: string; to?: string; sessionId?: FabricSessionIdHint }
  | { to: string; id?: string; sessionId?: FabricSessionIdHint };
/** sessionId is not a field: write id: "session:<sessionId>". */
type FabricSessionIdHint = "sessionId is not a field: use id: 'session:<sessionId>'";
/**
 * data.coalesceKey is ordinary payload for Main: accepted originals are retained
 * independently, with one admission per stable message identity. Main does not
 * merge, replace, or deduplicate by this key. Actor coalesceKey settings are separate.
 */
interface FabricMessageData { coalesceKey?: string; [key: string]: unknown }
type FabricMessageArgs = FabricMessageTarget & {
  message: string;
  /** See FabricMessageData. */ data?: unknown;
  /** Remote retry key (1-200 chars): reuse with unchanged input after FABRIC_PARTICIPANT_STALE. */
  idempotencyKey?: string;
};
type FabricMessageSteerArgs = FabricMessageArgs & {
  /** Main only: preempt a running tool via native abort, then steer. No tool retry. */
  priority?: "interrupt";
};
type FabricActorMessageArgs = FabricMessageArgs & { model?: string; thinking?: FabricThinking };
interface FabricFollowUpAlarm {
  code: "FABRIC_FOLLOW_UP_DEADLINE";
  messageId: string;
  targetId: string;
  targetName: string;
  deadlineAt: number;
  status: string;
  currentTool?: string;
  currentToolStartedAt?: number;
  options: ["wait", "steer", "cancel"];
  message: string;
}
interface FabricFollowUpDelivery {
  messageId: string;
  deadlineAt: number;
  state: "queued" | "settling" | "delivered" | "cancelled";
  alarm?: FabricFollowUpAlarm;
}
interface FabricMessageDelivery {
  /** Local task admission raced its final answer; this input was not consumed. */
  undelivered?: {
    code: "FABRIC_TARGET_TERMINAL"; reason: "run-ended"; deliveryStatus: "undelivered";
    messageId: string; delivery: "steer" | "followUp"; finalAnswerReceiptId: string;
    runState: FabricTargetTerminalError["runState"];
    sender?: FabricTargetTerminalNotice["sender"];
  };
  /** Local Pi task: absolute delivery deadline; expiry alarms but does not dequeue. */
  deadlineAt?: number;
  /** Sender-only: owner observed a running task when it admitted this followUp. Delivery is unchanged. */
  warning?: {
    code: "FABRIC_FOLLOW_UP_RUNNING_TASK";
    targetId: string;
    kind: "agent";
    status: "running";
    message: string;
  };
  /** Advisory only: unverified ids in sender history; also delivered when admission permits. */
  notice?: string;
  queued: true;
  messageId: string;
  routed?: "local" | "main" | "mesh";
  acknowledged?: boolean;
  /** Whether this delivery started an idle Main turn; absent when the route cannot prove it. */
  triggered?: boolean;
  /** Why a requested wake was held, including provider-backoff until an ISO timestamp. */
  reason?: string;
  /** For a Main target: your own followUps it still holds unread. Switch to steer when this or oldestAgeS grows. */
  pendingFollowUps?: number;
  /** For a Main target: the age in seconds of your oldest followUp it still holds (0 when none). */
  oldestAgeS?: number;
  /** Legacy/remote receiver compatibility; current Main does not report replacement. */
  coalesced?: true;
  /** Replaced message identity when reported by a legacy/remote receiver. */
  replacedMessageId?: string;
}
/** Select the native store to inspect; this read-only preflight never starts a host. */
interface FabricSlotStatusOptions {
  readonly residency?: "session" | "durable";
}
/** Diagnostics from the selected native store, not caller-supplied admission authority. */
interface FabricSlotStatus {
  readonly protocol: "slot-admission-v1";
  readonly enforcement: "enforced" | "unenforced" | "blocked";
  readonly reason?: "nats-backend" | "existing-authority" | "not-configured" | "unsupported-authority" | "authority-unavailable";
  readonly gap?: "smarty-dev#7991";
  readonly backend: string;
  readonly authorityGeneration?: string;
  readonly hubRootId?: string;
  readonly routesDigest?: string;
  readonly meshRoot?: string;
  readonly databaseFileIdentity?: Readonly<{ canonicalPath: string; device: string; inode: string }>;
  readonly phase?: "enforce";
  readonly issue?: "smarty-dev#13036";
}
interface FabricAgentsApi {
  run(args: FabricAgentRequest & { pinModel?: string; pinThinking?: FabricThinking }): Promise<FabricAgentResult>;
  /** Hosted capability only; resumes a paused direct child without exposing its checkpoint. */
  resume(args: FabricAgentTargetArgs & { task?: string }): Promise<FabricAgentResult>;
  handoff(args: FabricHandoffRequest): Promise<FabricHandoffResult>;
  spawn(args: FabricAgentRequest & { complexity?: "simple" | "normal" | "complex" | "delicate"; profile?: "lead" | "lane" | "task" | "org" | "actor"; branch?: string; sessionImport?: { session: string; manifestSha256: string }; pinModel?: string; pinThinking?: FabricThinking }): Promise<FabricAgentHandle & { routeDecision?: { model: string; effort: FabricThinking; confidence: number | null; probability: number | null; reasonCode: string; decisionId: string } }>;
  /** Bounded by timeoutMs (default and at most 5 min): a child still running keeps running and reports on completion. */
  wait(args: FabricAgentTargetArgs & { timeoutMs?: number }): Promise<FabricAgentResult>;
  /** Alias for wait. */
  join(args: FabricAgentTargetArgs & { timeoutMs?: number }): Promise<FabricAgentResult>;
  status(args: FabricAgentTargetArgs): Promise<FabricAgentResult | FabricAgentHandle | FabricMainAgentInfo | FabricActorInfo | FabricParticipantInfo>;
  list(args?: { scope?: FabricParticipantScope }): Promise<Array<FabricAgentResult | FabricAgentHandle | FabricParticipantInfo>>;
  members(args?: { scope?: FabricParticipantScope; kinds?: FabricParticipantKind[]; includeStale?: boolean }): Promise<FabricParticipantInfo[]>;
  /** lineage mirrors PI_FABRIC_LINEAGE in child workers. */
  self(): Promise<FabricParticipantInfo & { actor?: FabricActorActivationIdentity; lineage?: {
    version: 1; rootSessionId: string; parentSessionId?: string; parentRunId?: string; workItem?: string | null;
    runId: string; depth: number; childIndex: number; worker: true;
  } }>;
  main(): Promise<FabricMainAgentInfo>;
  /** Immediate spawning participant; main is the root, not an actor spawner. Address it with id: "spawner". */
  spawner(): Promise<{ id: string; kind: "main" | "agent" | "actor"; runId?: string }>;
  sessions(): Promise<FabricParticipantInfo[]>;
  peers(): Promise<FabricPeerInfo[]>;
  /** The exact launch-recorded lead, else the caller's own project-agent root; never elected by role. Throws if unresolved. */
  projectAgent(): Promise<FabricParticipantInfo>;
  subscribe(args: {
    from: string;
    events: FabricLifecycleEventType[];
    to?: string;
    delivery: FabricLifecycleDelivery;
    triggerTurn: boolean;
    once?: boolean;
  }): Promise<FabricLifecycleSubscription>;
  subscriptions(args?: { from?: string; to?: string }): Promise<FabricLifecycleSubscription[]>;
  unsubscribe(args: FabricAgentTargetArgs): Promise<{ removed: boolean }>;
  models(args?: { runner?: FabricAgentRunner; refresh?: boolean }): Promise<FabricModelInfo[]>;
  /**
   * An actor holding queued, parked, overflow, settled-window or dead-letter work is refused (FABRIC_ACTOR_QUEUED_WORK, with
   * the counts) unless dropQueued: true, which moves that work to <actor dir>/stopped-queues/ (stoppedQueue on the result).
   * An activation in flight never refuses a stop: its callerless item is archived there (a caller's ask is rejected).
   */
  stop(args: FabricAgentTargetArgs & { dropQueued?: boolean }): Promise<FabricAgentResult | FabricActorInfo | FabricRemoteControlResult>;
  /** Feed a stop archive to a live (recreated) actor through its normal activation filter, once per item; idempotent. */
  requeueArchived(args: { id: string; archive: string }): Promise<FabricActorRequeueResult>;
  cleanup(args: FabricAgentTargetArgs & { deleteBranch?: boolean; delete_branch?: boolean }): Promise<{ cleaned: boolean }>;
  create(args: FabricActorRequest): Promise<FabricActorInfo>;
  /** Alias of create; file paths are resolved by the owning host. */
  createActor(args: FabricActorRequest): Promise<FabricActorInfo>;
  /** Main setModel (own or remote) is refused; deferred to smarty-dev#4153. Actor bindings are unchanged. */
  setModel(args: { id: \`session:\${string}\`; model?: string; scope?: "session" }): Promise<never>;
  setModel<Id extends string>(args: { id: Id; model?: string; modelReason?: string; opusReason?: string; scope?: FabricActorBindingScope | "global" }): Promise<Id extends \`session:\${string}\` ? never : FabricActorInfo>;
  switchModel(args: FabricModelSwitchRequest): Promise<FabricModelSwitchResult>;
  /** Only this session's own Main is supported; remote Main targets are refused. */
  setThinking(args: { id: \`session:\${string}\`; thinking: FabricThinking; scope?: "session" }): Promise<FabricMainAgentBindingResult>;
  setThinking<Id extends string>(args: { id: Id; thinking?: FabricThinking; scope?: FabricActorBindingScope | "global" }): Promise<FabricBindingTargetResult<Id>>;
  setTools(args: { id: string; tools: string[]; scope?: "project" | "global" }): Promise<FabricActorInfo>;
  setNice(args: { id: string; nice: number; scope?: "project" | "global" }): Promise<FabricActorInfo>;
  setInferenceContext(args: { id: string; inferenceContext: "full-history" | "activation"; scope?: "project" | "global" }): Promise<FabricActorInfo>;
  setCoalesceKey(args: { id: string; coalesceKey: string | null; scope?: "project" | "global" }): Promise<FabricActorInfo>;
  setBatching(args: FabricActorBatching & { id: string; scope?: "project" | "global" }): Promise<FabricActorInfo>;
  /** Refused when the new filter would skip queued items, unless dropQueued: true moves them to the dead-letter queue. */
  setActivationFilter(args: { id: string; activationFilter: FabricActorActivationFilter | null; expiresAt?: number; deadLetterReplayMaxAgeMs?: number; dropQueued?: boolean; scope?: "project" | "global" }): Promise<FabricActorInfo>;
  /** Replace ordinary actor mesh topics; [] stops topic intake without discarding accepted work. Native slot-bound topics are immutable. Session actors remain local; the owning Main can update durable actors through the resident mutation route when a live owner and current command are available. No resident auto-start or generic foreign-root/remote forwarding; global updates only the template. */
  setTopics(args: { id: string; topics: string[]; scope?: "project" | "global" }): Promise<FabricActorInfo>;
  setEvents(args: { id: string; events: FabricActorHostEvent[] }): Promise<FabricActorInfo>;
  setDeliveryPolicy(args: {
    id: string;
    delivery: FabricActorDelivery;
    triggerTurn: boolean;
    scope?: "project" | "global";
  }): Promise<FabricActorInfo>;
  setInstructions(args: FabricActorInstructionsSource & {
    id: string;
    scope?: "project" | "global";
    /** Required to shrink the body by more than 80%. */
    replace?: boolean;
  }): Promise<FabricActorInfo>;
  ask(args: FabricActorMessageArgs): Promise<FabricActorMessage>;
  ask(id: string, message: string): Promise<FabricActorMessage>;
  tell(args: FabricActorMessageArgs): Promise<FabricMessageDelivery>;
  tell(id: string, message: string): Promise<FabricMessageDelivery>;
  /** Alias of steer; uses the same authority and default delivery. */
  send(args: FabricMessageSteerArgs): Promise<FabricMessageDelivery>;
  send(id: string, message: string): Promise<FabricMessageDelivery>;
  steer(args: FabricMessageSteerArgs): Promise<FabricMessageDelivery>;
  steer(id: string, message: string): Promise<FabricMessageDelivery>;
  followUp(args: FabricMessageArgs & { deadlineMs?: number }): Promise<FabricMessageDelivery>;
  cancelFollowUp(args: { id: string; messageId: string }): Promise<FabricFollowUpDelivery>;
  followUp(id: string, message: string): Promise<FabricMessageDelivery>;
  setSteeringMode(args: { id: string; mode: "all" | "one-at-a-time" }): Promise<{ queued: true; messageId: string }>;
  setFollowUpMode(args: { id: string; mode: "all" | "one-at-a-time" }): Promise<{ queued: true; messageId: string }>;
  /** Advisory compaction of a running Pi-runner child at its next safe turn boundary. */
  compact(args: { id: string; instructions?: string }): Promise<{ queued: true; messageId: string }>;
  actorStatus(args: FabricAgentTargetArgs): Promise<FabricActorReadInfo | FabricActorSelfReadInfo>;
  /** Inspect session (default) or the selected live durable host without changing authority. */
  slotStatus(args?: FabricSlotStatusOptions): Promise<FabricSlotStatus>;
  /** Read a live actor's instruction text and its sha256 digest. Writes nothing. */
  instructions(args: FabricAgentTargetArgs): Promise<{
    id: string;
    name: string;
    instructions: string;
    instructionsDigest: string;
    instructionsLength: number;
  }>;
  actors(args?: { scope?: "project" }): Promise<FabricActorReadInfo[]>;
  /** Project-independent templates in the global registry. */
  actors(args: { scope: "global" }): Promise<FabricActorTemplate[]>;
  messages(args: { id: string; limit?: number }): Promise<FabricActorMessage[]>;
  /** Refused (FABRIC_ACTOR_QUEUED_WORK, before any effect) while the actor keeps stop archives or held dead letters, or holds queued,
   * parked, overflow, callerless in-flight or settled-window work, unless dropQueued: true archives it and keeps it with the removed tree. */
  remove(args: { id: string; dropQueued?: boolean }): Promise<{ removed: boolean; pending?: string; cleaned?: boolean }>;
  /** Drop an actor's mailbox history without stopping the actor. */
  clearMessages(args: { id: string }): Promise<FabricActorInfo>;
  /** Fresh actor session, archived history and mailbox kept. The owning Main requests resident reset directly; an admitted activation settles at the fenced boundary while other commands remain serviceable. Explicit stop cancels work and any pending reset; it is not preparation for repair. */
  resetSession(args: { id: string }): Promise<FabricActorInfo>;
  /** Stamp a global template into the current project as a fresh live actor with no inherited history. */
  "import"(args: { id?: string; name?: string; as?: string; slotClaim?: FabricActorSlotClaim; idempotencyKey?: string }): Promise<FabricActorInfo>;
  /** Write a live project actor's definition to the global registry as a template. Requires write: true; it is not a read. */
  "export"(args: { id: string; write: true; overwrite?: boolean }): Promise<FabricActorTemplate>;
  log(args: {
    id: string;
    type?: "session" | "run" | "all";
    lines?: number;
    before?: number;
    /** Required with before. Pair the previous page's generation; cursor-stale means restart without either. */
    beforeGeneration?: string;
    runId?: string;
  }): Promise<FabricActorLog | FabricAgentLog>;
}
interface FabricMcpResult {
  text: string;
  content: unknown[];
  structuredContent: unknown;
}
interface FabricMcpTool {
  (args?: Record<string, unknown>): Promise<FabricMcpResult | unknown>;
}
interface FabricMcpServer {
  [tool: string]: FabricMcpTool;
}
// Management verbs stay members of mcp even when the declare line below is
// replaced by generated per-server declarations (see the dynamic option on
// guestTypeDeclarations), so generated surfaces intersect with this type
// rather than re-declaring them.
interface FabricMcpManagement {
  servers(): Promise<Array<{ name: string; description: string | null; transport: "http" | "stdio" }>>;
  reload(): Promise<{ servers: string[] }>;
  register(args: {
    name: string;
    description?: string;
    command?: string;
    args?: string[];
    cwd?: string;
    baseUrl?: string;
    headers?: Record<string, string>;
    env?: Record<string, string>;
    overwrite?: boolean;
  }): Promise<{ registered: string }>;
  call(args: { server: string; tool: string; args?: Record<string, unknown> }): Promise<unknown>;
}
// Loose static surface: any server/tool name compiles and argument shapes are
// enforced at dispatch by the registry. With descriptor data available the
// execution service replaces the declare-const-mcp line below with a
// schema-typed rendering of the live cache (runtime/dynamic-guest-types.ts).
type FabricMcpApi = Record<string, FabricMcpServer> & FabricMcpManagement;
interface FabricCouncilRunOptions extends FabricAgentRequest {
  roles: string[];
}
interface FabricCouncilApi {
  run(args: FabricCouncilRunOptions & { synthesize?: true }): Promise<FabricAgentResult>;
  run(args: FabricCouncilRunOptions & { synthesize: false }): Promise<FabricAgentResult[]>;
}
interface FabricMeshIdentity {
  id: string;
  name: string;
  kind: "main" | "actor" | "agent";
  sessionId?: string;
}
interface FabricMeshEvent {
  id: string;
  sequence: number;
  topic: string;
  kind: string;
  from: FabricMeshIdentity;
  to?: string;
  text?: string;
  data?: unknown;
  createdAt: number;
  /** External grant post: untrusted data. */
  origin?: "external"; untrusted?: true; grantId?: string;
  scheduled?: { dueAt: number; key?: string };
  /** Host-stamped publisher authority: unscoped "host" or a scope principal. */
  sender?: { authority: "host" } | { authority: "scope"; principalId: string; digest: string };
}
type FabricMeshSchedule = Omit<FabricMeshEvent, "sequence" | "origin" | "untrusted" | "grantId" | "scheduled"> & { key?: string; dueAt: number };
interface FabricMeshGrant { grantId: string; topic: string; kind?: string; createdAt: number; expiresAt: number; uses: number; maxUses: number; createdBy: FabricMeshIdentity }
interface FabricMeshStateEntry<T = unknown> {
  key: string;
  value: T;
  version: number;
  updatedAt: number;
  updatedBy: FabricMeshIdentity;
}
interface FabricMeshApi {
  self(): Promise<FabricMeshIdentity>;
  /** An unverified-ids notice is advisory; it is also appended to the durable event text. */
  publish(args: { topic: string; kind?: string; to?: string; text?: string; data?: unknown; message?: string; body?: string }): Promise<FabricMeshEvent & { notice?: string }>;
  /** Schedules instead: notBefore (epoch ms/ISO) or afterMs, ≤366 days; key replaces. */
  publish(args: { topic: string; kind?: string; to?: string; text?: string; data?: unknown; notBefore?: number | string; afterMs?: number; key?: string }): Promise<FabricMeshSchedule & { scheduled: true }>;
  scheduled(args?: { topic?: string; limit?: number }): Promise<FabricMeshSchedule[]>;
  unschedule(args: { key: string }): Promise<{ removed: boolean }>;
  /** External post token, shown once. ttlMs 1 min..30 days; uses 1..10000, default 1. */
  grant(args: { topic: string; ttlMs: number; uses?: number; kind?: string }): Promise<FabricMeshGrant & { token: string; command: string }>;
  revoke(args: { grantId: string }): Promise<{ revoked: boolean }>;
  grants(): Promise<FabricMeshGrant[]>;
  read(args?: { after?: number; topic?: string; to?: string; limit?: number; max?: number }): Promise<FabricMeshEvent[]>;
  members(args?: { scope?: FabricParticipantScope; kinds?: FabricParticipantKind[]; includeStale?: boolean; limit?: number; max?: number; include_stale?: boolean }): Promise<FabricParticipantInfo[]>;
  get<T = unknown>(args: { key: string }): Promise<FabricMeshStateEntry<T> | null>;
  list<T = unknown>(args?: { prefix?: string; limit?: number; max?: number }): Promise<Array<FabricMeshStateEntry<T>>>;
  put<T = unknown>(args: { key: string; value: T; ifVersion?: number; if_version?: number; version?: number }): Promise<FabricMeshStateEntry<T>>;
  delete(args: { key: string; ifVersion?: number; if_version?: number; version?: number }): Promise<{ deleted: boolean; version?: number }>;
}
// Stable-provider argument bags declare the canonical keys plus the
// near-miss spellings repaired during argument normalization
// (providers/arg-normalization.ts and each provider's per-action table). The
// registry's prepare stage repairs aliases before schema validation, so a
// call spelled with an alias typechecks instead of tripping the
// excess-property check; the canonical key wins on conflict, and anything
// else fails additionalProperties:false validation with the offending
// property path named. Keep these spillover fields in sync with the provider
// normalization tables.
type FabricMemoryBranches = "active" | "all";
type FabricMemoryQueryMode = "literal" | "phrase" | "regex";
type FabricMemoryQueryMatch = "all" | "any";
interface FabricMemoryEntryRange {
  first: number;
  last: number;
}
interface FabricMemoryRecallArgs {
  source?: string;
  query?: string;
  queryMode?: FabricMemoryQueryMode;
  queryMatch?: FabricMemoryQueryMatch;
  expectedSourceHash?: string;
  expectedLineageFingerprint?: string;
  branches?: FabricMemoryBranches;
  scope?: string;
  offset?: number;
  pageSize?: number;
  snippetChars?: number;
  role?: string;
  tool?: string;
  ref?: string;
  provider?: string;
  action?: string;
  outcome?: "succeeded" | "failed" | "aborted" | "timed_out";
  since?: number;
  until?: number;
  entryRange?: FabricMemoryEntryRange;
  q?: string;
  limit?: number;
  max?: number;
  page_size?: number;
  snippet_chars?: number;
  query_mode?: FabricMemoryQueryMode;
  query_match?: FabricMemoryQueryMatch;
  entry_range?: FabricMemoryEntryRange;
}
interface FabricMemoryExpandArgs {
  source?: string;
  session: string;
  expectedSourceHash?: string;
  expectedLineageFingerprint?: string;
  branches?: FabricMemoryBranches;
  indices?: number[];
  entryIds?: string[];
  operationAddresses?: string[];
  entryRange?: FabricMemoryEntryRange;
  before?: number;
  after?: number;
  entryOffset?: number;
  textOffset?: number;
  maxChars?: number;
  maxEntries?: number;
  id?: string;
  file?: string;
  path?: string;
  session_id?: string;
  index?: number;
  entry_ids?: string[];
  operation_addresses?: string[];
  entry_range?: FabricMemoryEntryRange;
  entry_offset?: number;
  text_offset?: number;
  max_chars?: number;
  max_entries?: number;
}
interface FabricMemoryCall<Ref extends string, Args> {
  ref: Ref;
  args: Args;
}
interface FabricMemoryRecallEntryHit {
  kind: "entry";
  sessionId: string;
  tier: "hot" | "cold";
  index: number;
  entryId: string | null;
  parentId: string | null;
  operationAddress: string | null;
  type: string;
  role: string | null;
  tool: string | null;
  ref: string | null;
  provider: string | null;
  action: string | null;
  timestamp: number | null;
  isError: boolean;
  outcome?: "succeeded" | "failed" | "aborted" | "timed_out";
  score: number;
  snippet: string;
  truncated: boolean;
  follow: FabricMemoryCall<"memory.expand", FabricMemoryExpandArgs>;
}
interface FabricMemoryRecallSessionHit {
  kind: "session";
  sessionId: string;
  tier: "cold";
  cwd: string;
  lastTimestamp: number | null;
  score: number;
  matchedTerms: number;
  matchedStructuralEntries: number;
  follow: FabricMemoryCall<"memory.recall", FabricMemoryRecallArgs>;
}
type FabricMemoryRecallHit = FabricMemoryRecallEntryHit | FabricMemoryRecallSessionHit;
interface FabricMemoryError {
  code: string;
  message: string;
  [key: string]: unknown;
}
interface FabricMemoryCoverage {
  complete: boolean;
  indexedSessions: number;
  eligibleSessions: number;
  staleSessions: number;
  incompleteSessions: number;
  reasons: string[];
  error?: FabricMemoryError;
}
interface FabricMemoryRecallResult {
  total: number;
  hits: FabricMemoryRecallHit[];
  next: FabricMemoryCall<"memory.recall", FabricMemoryRecallArgs> | null;
  coverage: FabricMemoryCoverage;
  error?: FabricMemoryError;
}
interface FabricMemoryExpandedEntry {
  index: number;
  entryId: string | null;
  parentId: string | null;
  type: string | null;
  role: string | null;
  timestamp: number | null;
  isError: boolean;
  anchor?: boolean;
  text: string;
  textRange: { start: number; end: number; total: number; complete: boolean };
  parentEntryId?: string | null;
  operationAddress?: string | null;
  tool?: string | null;
  ref?: string | null;
  provider?: string | null;
  action?: string | null;
  outcome?: "succeeded" | "failed" | "aborted" | "timed_out";
  filesTouched?: Array<string | null>;
  operation?: unknown;
  branchFact?: unknown;
  structuredTruncated?: boolean;
  factAddress?: string | null;
  carrierEntryId?: string | null;
  carrierParentId?: string | null;
  carrierFromId?: string | null;
}
interface FabricMemoryExpandResult {
  session?: string;
  sourceHash?: string;
  branches?: FabricMemoryBranches;
  lineageFingerprint?: string;
  entryCount?: number;
  entries: FabricMemoryExpandedEntry[];
  next?: FabricMemoryCall<"memory.expand", FabricMemoryExpandArgs> | null;
  error?: FabricMemoryError;
}
interface FabricMemoryWalkResult {
  visited: number;
  stopped: boolean;
  error?: FabricMemoryError;
}
interface FabricMemorySessionInfo {
  id: string;
  file: string;
  cwd: string;
  mtime: number;
  entryCount: number;
  tier: "hot" | "cold";
  branches: FabricMemoryBranches;
  lineageFingerprint: string | null;
}
interface FabricMemoryApi {
  recall(args?: FabricMemoryRecallArgs): Promise<FabricMemoryRecallResult>;
  expand(args: FabricMemoryExpandArgs): Promise<FabricMemoryExpandResult>;
  walk(
    args: FabricMemoryExpandArgs,
    visitor: (
      entry: FabricMemoryExpandedEntry,
      index: number,
    ) => boolean | void | Promise<boolean | void>,
  ): Promise<FabricMemoryWalkResult>;
  sessions(args?: {
    source?: string;
    scope?: string;
    branches?: FabricMemoryBranches;
    limit?: number;
    max?: number;
  }): Promise<{
    scope?: string;
    branches?: FabricMemoryBranches;
    sessions?: FabricMemorySessionInfo[];
    error?: FabricMemoryError;
  }>;
}
interface FabricStateTransitionArgs {
  label: string;
  from?: string;
  to: string;
  summary: string;
  evidence?: string[];
  tags?: string[];
  kind?: "state" | "representation";
  complexity?: { files: string[] };
  force?: boolean;
  name?: string;
  description?: string;
}
interface FabricStateComplexityFile {
  file: string;
  supported: boolean;
  language?: string;
  current?: number;
  recorded?: number;
  delta?: number;
  recordedDelta?: number;
}
interface FabricStateVerificationResult {
  certified: boolean;
  violated: boolean;
  certificationStatus: "certified" | "failed";
  results: unknown[];
  failures: unknown[];
  certificate?: unknown;
  reportingError?: string;
  evidenceDigest: string;
  resultDigest: string;
  binding?: Record<string, string>;
  observed?: { commit?: string; dirty?: boolean };
  requestedBy?: "program" | "host";
}
interface FabricStateApi {
  transition(args: FabricStateTransitionArgs): Promise<{ event: FabricMeshEvent; head: unknown }>;
  get(): Promise<{
    head: unknown | null;
    goal: { check: string; description?: string } | null;
    complexity: { files: number; decisionPoints: number; lastNetDelta: number };
    certification: { current: unknown | null; recent: unknown[] };
    recentLabels: string[];
  }>;
  history(args?: { label?: string; limit?: number; includeArchived?: boolean; name?: string; max?: number }): Promise<{
    transitions: unknown[];
    labels: string[];
    certifications: unknown[];
  }>;
  complexity(args?: { files?: string[]; paths?: string[] }): Promise<{ files: FabricStateComplexityFile[]; netDelta: number }>;
  verify(args?: { labels?: string[]; includeArchived?: boolean; timeoutMs?: number; label?: string; binding?: Record<string, string> }): Promise<FabricStateVerificationResult>;
  goal(args: { check: string; description?: string; command?: string; cmd?: string; predicate?: string }): Promise<FabricMeshStateEntry<{ check: string; description?: string }>>;
  checkGoal(args?: { timeoutMs?: number }): Promise<{
    passed: boolean;
    output: string;
    exitCode: number | null;
    error?: string;
  }>;
}
type FabricSchemaEvidence =
  | { kind: "file_exists"; path: string }
  | { kind: "file_absent"; path: string }
  | { kind: "file_contains"; path: string; literal: string }
  | { kind: "file_sha256"; path: string; sha256: string }
  | { kind: "trusted_command"; name: string };
type FabricSchemaFileOperation =
  | { kind: "write"; path: string; content: string; expected: { absent: true } | { sha256: string } }
  | { kind: "edit"; path: string; oldText: string; newText: string; expectedSha256: string }
  | { kind: "delete"; path: string; expectedSha256: string };
interface FabricSchemaEvidenceResult {
  evidence: FabricSchemaEvidence;
  status: "confirmed" | "nonconfirmed" | "error";
  detail: string;
  exitCode?: number | null;
  output?: string;
  observedSha256?: string;
}
interface FabricSchemaStatus {
  mode: "off" | "audit" | "enforce";
  certificateTtlMs: number;
  maxFiles: number;
  maxBytes: number;
  trustedCommands: string[];
  generation: number;
  lastOutcome: "committed" | "rolled_back" | "quarantined" | null;
  hypotheses: Array<{
    id: string;
    label: string;
    status: string;
    generation: number;
    updatedAt: number;
  }>;
}
interface FabricSchemaVerificationResult {
  verified: boolean;
  hypothesisId: string;
  certificate?: string;
  issuedAt?: number;
  expiresAt?: number;
  reason?: string;
  results: FabricSchemaEvidenceResult[];
}
interface FabricSchemaCommitResult {
  outcome: "committed" | "rolled_back" | "quarantined";
  transactionId: string;
  generation?: number;
  paths?: string[];
  postconditions?: FabricSchemaEvidenceResult[];
  complexityReductionCertified?: boolean;
  stateTransition?: unknown;
  error?: string;
  rollbackError?: string;
}
interface FabricSchemaApi {
  status(): Promise<FabricSchemaStatus>;
  hypothesize(args: {
    label: string;
    summary: string;
    evidence: FabricSchemaEvidence[];
    complexityReduction?: boolean;
    name?: string;
    description?: string;
    complexity_reduction?: boolean;
  }): Promise<{
    hypothesisId: string;
    status: string;
    state: unknown;
    fingerprint: string;
    generation: number;
  }>;
  verify(args: { hypothesisId: string; id?: string; hypothesis_id?: string }): Promise<FabricSchemaVerificationResult>;
  commit(args: {
    hypothesisId: string;
    certificate: string;
    operations: FabricSchemaFileOperation[];
    postconditions: FabricSchemaEvidence[];
    id?: string;
    hypothesis_id?: string;
  }): Promise<FabricSchemaCommitResult>;
  abort(args: { hypothesisId: string; certificate?: string; id?: string; hypothesis_id?: string }): Promise<{
    aborted: true;
    hypothesisId: string;
  }>;
}
interface FabricCompactPendingIntent {
  reason?: string;
  instructions?: string;
  preserve?: string[];
  requestedBy: string;
  requestedAt: number;
}
type FabricCompactionOwner = "fabric" | "pi" | "external" | "none";
interface FabricCompactLastCommit {
  at: number;
  requestedBy: string;
  status: "committed" | "cancelled" | "failed";
  summary?: string;
  tokensBefore?: number;
  estimatedTokensAfter?: number;
  error?: string;
}
type FabricComponentState = "waiting" | "loading" | "active" | "unloading" | "failed" | "quarantined" | "disposed";
interface FabricComponentEffectInfo {
  label: string;
  kind: "none" | "scoped" | "transactional" | "emission";
  resources: string[];
  ordering: "commutative" | "ordered" | "unknown";
}
interface FabricComponentEffectConflict {
  withComponent: string;
  resources: string[];
  reason: "shared_resource" | "unknown_resource";
}
interface FabricComponentInfo {
  id: string;
  component: string;
  parentId?: string;
  state: FabricComponentState;
  guarantee: "managed" | "revertible";
  requirements: string[];
  provisions: string[];
  missing: string[];
  optionalMissing: string[];
  effects?: FabricComponentEffectInfo[];
  effectConflicts?: FabricComponentEffectConflict[];
  targetDigest?: string;
  error?: string;
  cleanupErrors?: string[];
  revision: number;
  createdAt: number;
  updatedAt: number;
}
interface FabricComponentEntry {
  id: string;
  component: string;
  config?: unknown;
  disabled?: boolean;
}
interface FabricComponentDefinitionInfo {
  name: string;
  description?: string;
  revision: number;
  configSchema?: Record<string, unknown>;
  requirements: string[];
  provisions: string[];
}
interface FabricComponentConfigSource {
  scope: "global" | "project";
  path: string;
  trusted: boolean;
  present: boolean;
  selected: boolean;
}
interface FabricComponentConfigurationInfo {
  sources: FabricComponentConfigSource[];
  warnings: string[];
  sessionOverrides: string[];
  removalPolicy: "drain";
  error?: string;
}
interface FabricComponentChangeRequest {
  scope?: "session" | "global" | "project";
  entries?: FabricComponentEntry[];
  remove?: string[];
  reset?: string[];
}
interface FabricComponentChangePlan {
  revision: string;
  request: Required<FabricComponentChangeRequest>;
  changes: Array<{ id: string; operation: "add" | "replace" | "remove"; component: string; requirements: string[]; provisions: string[] }>;
  warnings: string[];
  sources: FabricComponentConfigSource[];
}
interface FabricComponentsApi {
  list(): Promise<{
    definitions: FabricComponentDefinitionInfo[];
    components: FabricComponentInfo[];
    configuration: FabricComponentConfigurationInfo;
  }>;
  describe(args: { component: string }): Promise<FabricComponentDefinitionInfo & { instances: FabricComponentInfo[] }>;
  plan(args: FabricComponentChangeRequest): Promise<FabricComponentChangePlan>;
  apply(args: FabricComponentChangeRequest & { expectedRevision: string }): Promise<{ components: FabricComponentInfo[]; configuration: FabricComponentConfigurationInfo; scope: "session" | "global" | "project" }>;
  reconcile(): Promise<{ components: FabricComponentInfo[]; configuration: FabricComponentConfigurationInfo }>;
  status(args: { id: string }): Promise<FabricComponentInfo>;
  graph(): Promise<{
    components: FabricComponentInfo[];
    edges: Array<{ from: string; to: string; ref: string; kind?: "dependency" | "ownership" }>;
    cycles: string[][];
  }>;
  reload(args?: { id?: string }): Promise<{ components: FabricComponentInfo[] }>;
}

interface FabricCacheHoldOptions {
  target?: "self" | "main";
  durationMs: number;
  /** Currently unsupported: requesting this bound rejects acquisition. */
  maxRefreshes?: number;
  /** Currently unsupported: requesting this bound rejects acquisition. */
  maxCostUsd?: number;
}
interface FabricCacheLease {
  id: string; scope: "session" | "component"; sessionId: string; model: string; expiresAt: number;
}
type FabricCacheHoldResult = ({ status: "held" } & FabricCacheLease)
  | { status: "unsupported" | "unavailable"; reason: string };
interface FabricCacheSample {
  entryId: string; observedAt: number; input: number; cacheRead: number; cacheWrite: number;
  output: number; totalInput: number; cacheReadShare: number; reportedCostUsd: number | null;
}
interface FabricCacheObservation {
  lastRequest: FabricCacheSample | null; lastRefresh: FabricCacheSample | null;
  maintenance: { requests: number; tokens: number; reportedCostUsd: number; unknownCostRequests: number; unknownTokenRequests: number };
  window: { entries: number; limit: number; truncated: boolean; stoppedAt: string | null };
}
interface FabricCacheStatus {
  target: "self"; sessionId: string; model: string | null; supported: boolean; reason: string | null;
  limits: { durationMs: true; maxRefreshes: false; maxCostUsd: false };
  leases: FabricCacheLease[]; scheduled: null; cleanupError: string | null; observation: FabricCacheObservation;
}
interface FabricCacheApi {
  status(args?: { target?: "self" | "main" }): Promise<FabricCacheStatus>;
  hold(args: FabricCacheHoldOptions): Promise<FabricCacheHoldResult>;
  release(args: { id: string }): Promise<{ released: boolean; cleanupError: string | null }>;
}

interface FabricThinkingBounds { min?: FabricThinking; max?: FabricThinking }
interface FabricThinkingOverride {
  level: FabricThinking;
  scope: "turn" | "turns" | "session";
  remainingTurns?: number;
  reason?: string;
  setAt: number;
}
interface FabricThinkingStatus {
  level: FabricThinking;
  available: FabricThinking[];
  bounds: { min: FabricThinking; max: FabricThinking };
  baseline: FabricThinking;
  override?: FabricThinkingOverride;
}
interface FabricThinkingApi {
  status(): Promise<FabricThinkingStatus>;
  set(args: { level: FabricThinking; scope?: "turn" | "turns" | "session"; turns?: number; reason?: string }): Promise<FabricThinkingStatus & { clamped?: true; requested?: FabricThinking }>;
  reset(): Promise<FabricThinkingStatus>;
}

interface FabricDecision {
  id: string; kind: "approval" | "question" | "escalation"; title: string; body?: string;
  options?: Array<{ id: string; label: string }>; input: "text" | "confirm" | "select" | "editor";
  raisedBy: { participantId: string; runId?: string; sessionId?: string };
  holder: string; createdAt: number; deadline?: number; onExpire: "cancel" | "default" | "escalate"; defaultOptionId?: string;
  escalation?: { chain: string[]; hop: number; hopTimeoutMs: number; onFinal: "cancel" | "default" };
  history?: Array<{ holder: string; until: number; reason: "expired" | "escalated"; text?: string; by?: string }>;
  status: "open" | "answered" | "expired" | "cancelled";
  answer?: { optionId?: string; text?: string; answeredBy: string; via: string; at: number };
}
interface FabricDecisionsApi {
  raise(args: { title: string; kind?: FabricDecision["kind"]; body?: string; options?: Array<{ id: string; label: string }>; input?: FabricDecision["input"]; holder?: string; deadline?: number; timeoutMs?: number; onExpire?: "cancel" | "default" | "escalate"; defaultOptionId?: string; escalation?: { chain?: string[]; hopTimeoutMs?: number; onFinal?: "cancel" | "default" } }): Promise<{ id: string }>;
  wait(args: { id: string; timeoutMs?: number }): Promise<FabricDecision>;
  list(args?: { status?: FabricDecision["status"]; holder?: string; limit?: number }): Promise<FabricDecision[]>;
  answer(args: { id: string; optionId?: string; text?: string }): Promise<FabricDecision>;
  escalate(args: { id: string; reason?: string }): Promise<FabricDecision>;
  cancel(args: { id: string }): Promise<FabricDecision>;
}

type FabricProgramStatus = "candidate" | "promoted" | "retired";
interface FabricProgramSummary {
  /** name@digest12 */
  ref: string; name: string; digest: string; kind: "fabric" | "jev"; kernel?: "typescript" | "python";
  description?: string; createdAt: number; status: FabricProgramStatus;
}
interface FabricProgramRecord extends FabricProgramSummary {
  version: 1; code?: string; jevProgram?: Record<string, unknown>; inputSchema?: Record<string, unknown>; trial?: unknown;
}
interface FabricProgramsApi {
  /** Always saved as a candidate; identical content returns the same ref. */
  save(args: { name: string; kind?: "fabric" | "jev"; kernel?: "typescript" | "python"; code?: string; jevProgram?: Record<string, unknown>; description?: string; inputSchema?: Record<string, unknown> }): Promise<{ ref: string; digest: string }>;
  list(args?: { name?: string; status?: FabricProgramStatus }): Promise<FabricProgramSummary[]>;
  /** ref: name (latest promoted, else latest candidate), name@<digest prefix >= 12>, or a full digest. */
  get(args: { ref: string }): Promise<FabricProgramRecord>;
  /** Runs nested with this program's capabilities; args.input becomes the saved program's input global. */
  run<T = unknown>(args: { ref: string; input?: unknown; requirePromoted?: boolean }): Promise<T>;
}

interface FabricCompactApi {
  request(args?: {
    reason?: string;
    instructions?: string;
    preserve?: string[];
    requestedBy?: string;
    instruction?: string;
    requested_by?: string;
  }): Promise<{ requested: true; intent: FabricCompactPendingIntent }>;
  status(): Promise<{
    pending?: FabricCompactPendingIntent;
    last?: FabricCompactLastCommit;
    lastAuto?: { at: number; trigger: "headroom" | "tokens" | "ratio"; committed: boolean };
    owner: FabricCompactionOwner;
    outputReserveTokens: number;
  }>;
  /** Read-only context pressure; never compacts. */
  pressure(): Promise<{
    tokens: number | null;
    contextWindow: number | null;
    fraction: number | null;
    headroomTokens: number | null;
    band: "ok" | "warn" | "urgent" | "unknown";
    outputReserveTokens: number;
    thresholdFraction?: number;
    thresholdTokens?: number;
    owner: FabricCompactionOwner;
  }>;
  /** Persistent carry-forward focus rendered in every Fabric summary until cleared; no args reads. */
  carry(args?: { items?: string[]; add?: string[]; remove?: string[]; clear?: boolean }): Promise<{ items: string[] }>;
  cancel(): Promise<{ cancelled: true }>;
}

interface FabricPrewalkFileIdentityStatus {
  path: string;
  loadedSha256: string;
  diskSha256: string;
  stale: boolean;
}
interface FabricPrewalkApi {
  /** Only when Fabric's armed advisory or checkpoint requests an executor handoff plan.
   * Not a task planner, checklist, or acceptance-ledger store; unavailable otherwise. */
  plan(args: {
    outcome: string;
    steps: string[];
    verification: string[];
    risks: string;
  }): Promise<{ recorded: true; readiness: "ready"; plan: string }>;
  status(): Promise<{
    state: "idle" | "armed" | "handing_off" | "continuation_pending";
    planRequired: boolean;
    planReady: boolean;
    planPrompts: number;
    claimedReadiness: "planned" | "disabled" | "unplanned" | null;
    runtime?: {
      entry: FabricPrewalkFileIdentityStatus | null;
      lazyRuntime: FabricPrewalkFileIdentityStatus | null;
    };
  }>;
}

interface FabricWorkflowAgentOptions extends Omit<FabricAgentRequest, "task"> {
  label?: string;
}
type FabricActivityStatus = "pending" | "running" | "completed" | "failed" | "blocked" | "stopped";
type FabricActivityKind = "agent" | "actor" | "tool" | "extension" | "mcp" | "mesh" | "task" | "custom";
interface FabricWorkflowDisplay {
  name?: string;
  description?: string;
}
interface FabricWorkflowPhaseOptions {
  id?: string;
  description?: string;
  total?: number;
}
interface FabricWorkflowPhaseInput extends FabricWorkflowPhaseOptions {
  name: string;
}
interface FabricWorkflowItem {
  /** Stable id, 1-128 chars of [A-Za-z0-9._:/-]; omitted ids become item-<n> per invocation. */
  id?: string;
  label: string;
  status?: FabricActivityStatus;
  phase?: string;
  detail?: string;
  kind?: FabricActivityKind;
  current?: string;
  total?: number;
  completed?: number;
  data?: unknown;
  /** Plain JSON object (<= 2 KiB) carried only on the host pi-fabric:workflow-item:v1 event. */
  meta?: Record<string, unknown>;
}
interface FabricWorkflowApi {
  agent<T = string>(prompt: string, options?: FabricWorkflowAgentOptions): Promise<T>;
  parallel<T, R>(items: T[], mapper: (item: T, index: number) => Promise<R> | R, concurrency?: number | { concurrency?: number }): Promise<R[]>;
  parallel<T>(thunks: Array<() => Promise<T> | T>, concurrency?: number | { concurrency?: number }): Promise<T[]>;
  pipeline<T>(items: T[], ...stages: Array<(value: unknown, original: T, index: number) => Promise<unknown> | unknown>): Promise<unknown[]>;
  configure(display: FabricWorkflowDisplay): Promise<FabricWorkflowDisplay>;
  phase(name: string, options?: FabricWorkflowPhaseOptions): Promise<{ name: string; index: number; id?: string }>;
  phase(input: FabricWorkflowPhaseInput): Promise<{ name: string; index: number; id?: string }>;
  item(item: FabricWorkflowItem): Promise<FabricWorkflowItem>;
  event(event: { message: string; level?: "info" | "success" | "warning" | "error"; data?: unknown }): Promise<void>;
  log(...values: unknown[]): void;
  budget: { total: number; spent(): number; remaining(): number };
}
declare const tools: FabricToolsApi;
declare const nativeTools: Record<string, (args?: Record<string, unknown>) => Promise<any>>;
declare const fabric: { readonly tools: FabricToolsApi };
declare const pi: PiToolsApi;
declare const extensions: FabricExtensionsApi;
declare const agents: FabricAgentsApi;
declare const mesh: FabricMeshApi;
declare const mcp: FabricMcpApi;
declare const memory: FabricMemoryApi;
declare const state: FabricStateApi;
declare const schema: FabricSchemaApi;
declare const components: FabricComponentsApi;
declare const compact: FabricCompactApi;
declare const cache: FabricCacheApi;
declare const thinking: FabricThinkingApi;
declare const decisions: FabricDecisionsApi;
declare const programs: FabricProgramsApi;
declare const prewalk: FabricPrewalkApi;
${JEV_GUEST_DECLARATIONS}
declare const council: FabricCouncilApi;
declare const workflow: FabricWorkflowApi;
declare function agent<T = string>(prompt: string, options?: FabricWorkflowAgentOptions): Promise<T>;
declare function parallel<T, R>(items: T[], mapper: (item: T, index: number) => Promise<R> | R, concurrency?: number | { concurrency?: number }): Promise<R[]>;
declare function parallel<T>(thunks: Array<() => Promise<T> | T>, concurrency?: number | { concurrency?: number }): Promise<T[]>;
declare function pipeline<T>(items: T[], ...stages: Array<(value: unknown, original: T, index: number) => Promise<unknown> | unknown>): Promise<unknown[]>;
declare function phase(name: string, options?: FabricWorkflowPhaseOptions): Promise<{ name: string; index: number; id?: string }>;
declare function phase(input: FabricWorkflowPhaseInput): Promise<{ name: string; index: number; id?: string }>;
declare function log(...values: unknown[]): void;
declare const budget: FabricWorkflowApi["budget"];
type FabricRlmRequest = Omit<FabricAgentRequest, "runner" | "recursive"> & { runner?: "pi" | "pi-durable" };
declare const rlm: { query(args: FabricRlmRequest): Promise<FabricAgentResult> };
interface FabricConsole {
  log(...args: unknown[]): void;
  info(...args: unknown[]): void;
  warn(...args: unknown[]): void;
  error(...args: unknown[]): void;
}
declare const console: FabricConsole;
declare const π: Readonly<Record<string, string>>;
// Process runtimes only: node/bun children bridge native-module imports;
// quickjs has no module loader and rejects __fabricImport at runtime.
declare function __fabricImport(specifier: string): Promise<any>;
declare function print(...args: unknown[]): void;
declare function setTimeout(handler: (...args: any[]) => void, timeout?: number): number;
declare function clearTimeout(handle: number): void;
declare function setInterval(handler: (...args: any[]) => void, timeout?: number): number;
declare function clearInterval(handle: number): void;
// Process runtimes only: the bun-process child binds the host's real Bun
// module namespace as __bun; undefined under node-process and quickjs.
declare const __bun: any;
`;

const FULL_CODE_GLOBAL_DECLARATIONS = [
  "declare const pi: PiToolsApi;\n",
  "declare const extensions: FabricExtensionsApi;\n",
];

const PI_LOOSE_DECLARATION = "declare const pi: PiToolsApi;\n";
const MCP_LOOSE_DECLARATION = "declare const mcp: FabricMcpApi;\n";
const EXTENSIONS_LOOSE_DECLARATION = "declare const extensions: FabricExtensionsApi;\n";

export interface FabricGuestDeclarationOptions {
  /** Global names to omit (for example providers disabled by configuration). */
  excludeGlobals?: readonly string[];
  /**
   * Pre-rendered replacement blocks from buildDynamicGuestDeclarations().
   * Applied only when the loose anchor line is still present — excluded
   * globals (or orchestration-only mode, for extensions) keep nothing to
   * replace, and missing/undefined sections keep the loose surface.
   */
  dynamic?: FabricDynamicGuestDeclarations;
  /**
   * Additive overloads for the current captured exact-name core overrides.
   * The block is applied only to the full-code `pi` declaration.
   */
  coreOverrides?: string;
}

const globalDeclarationLine = (name: string): RegExp =>
  new RegExp(`^declare const ${name}: [^\\n]*;\\n`, "m");

const terminatedDeclaration = (block: string): string =>
  block.endsWith("\n") ? block : `${block}\n`;

export const guestTypeDeclarations = (
  fullCodeMode: boolean,
  options: FabricGuestDeclarationOptions = {},
): string => {
  const base = fullCodeMode
    ? GUEST_TYPE_DECLARATIONS
    : FULL_CODE_GLOBAL_DECLARATIONS.reduce(
        (declarations, declaration) => declarations.replace(declaration, ""),
        GUEST_TYPE_DECLARATIONS,
      );
  let result = (options.excludeGlobals ?? []).reduce(
    (declarations, name) => declarations.replace(globalDeclarationLine(name), ""),
    base,
  );
  if (fullCodeMode && options.coreOverrides && result.includes(PI_LOOSE_DECLARATION)) {
    result = result.replace(
      PI_LOOSE_DECLARATION,
      terminatedDeclaration(options.coreOverrides),
    );
  }
  if (options.dynamic?.mcp && result.includes(MCP_LOOSE_DECLARATION)) {
    result = result.replace(
      MCP_LOOSE_DECLARATION,
      terminatedDeclaration(options.dynamic.mcp),
    );
  }
  if (options.dynamic?.extensions && result.includes(EXTENSIONS_LOOSE_DECLARATION)) {
    result = result.replace(
      EXTENSIONS_LOOSE_DECLARATION,
      terminatedDeclaration(options.dynamic.extensions),
    );
  }
  return result;
};
