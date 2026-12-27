# Agents, actors & mesh

Fabric exposes its multi-agent runtime through the model-facing APIs in [`skillsets/typescript/fabric-exec/references/agents.md`](../skillsets/typescript/fabric-exec/references/agents.md) and [`mesh.md`](../skillsets/typescript/fabric-exec/references/mesh.md). Reusable patterns are in the [skills](../skillsets/typescript/): `fabric-workflow`, `fabric-swarm`, `fabric-council`, `fabric-rlm`, `fabric-supervisor`, `fabric-advisor`, and `fabric-fusion`. For the `agents` and `mesh` settings, see [configuration](configuration.md).

Python uses the same public skill names from the [Python tree](../skillsets/python/), with native `agents.run` and `asyncio.gather` programs and its own [agent reference](../skillsets/python/fabric-exec/references/agents.md). The helper examples below are TypeScript-only.

## Workflows

Fabric programs keep orchestration and intermediate values in code. The workflow globals provide Claude Code-style names and progress phases without adding another JavaScript runtime.

Use these helpers:

- Use `workflow.agent(prompt, options)` or `agent(...)` to start one worker. Set `label` on each call.
- Use `workflow.parallel(thunks, { concurrency })` or `parallel(...)` for fan-out. Supply functions to these APIs.
- Use `workflow.pipeline(items, ...stages)` or `pipeline(...)` to run sequential stages for each item with concurrency across items.
- Use `workflow.configure({ name, description })` to name the activity surface.
- Use `workflow.phase(name, { id?, description?, total? })` or `phase(...)` to define progress groups.
- Use `workflow.item(...)` for non-agent work items that change status over time. An optional stable `id` (1–128 characters of `[A-Za-z0-9._:/-]`) keeps one item across updates; without one, each call creates `item-<n>` in invocation order. An optional `meta` plain JSON object (at most 2 KiB serialized) rides only on the host [`pi-fabric:workflow-item:v1`](providers.md#workflow-item-events) event. Invalid ids, statuses, or meta fail the call.
- Use `workflow.event(...)` to record important milestones in the dashboard feed.
- Use `workflow.log(...)` to add short progress notes.
- Read `workflow.budget` for token-budget observations.

You can give `fabric_exec` optional `agentBudget` and `tokenBudget` limits. Configuration sets a hard agent limit for each execution. Add a JSON Schema to an agent request to make the worker return validated structured data in `result.value`. Workflow helpers return this value directly. Without a schema value, they return the agent's final text. See [`/skill:fabric-workflow`](../skillsets/typescript/fabric-workflow/SKILL.md) for the complete pattern.

## Agents

### Interrupt-priority steer

For a time-critical HOLD to an interactive Main, use:

```ts
await agents.send({ id: "session:<id>", message: "HOLD: do not start the change", priority: "interrupt" });
// agents.steer accepts the same optional priority; send is its alias.
```

When Main has an active tool call, it journals the steer, invokes Pi's native
`ctx.abort()` (the Escape cancellation path), then delivers the HOLD as a
user-role Fabric message after the aborted run settles. Fabric does not retry the
aborted tool. Older held followUps stay behind the HOLD. If Main is idle or has
no active tool call, this is an ordinary steer. Omit priority to keep the
existing tool-boundary queue. Only `"interrupt"` is valid; followUp, non-Main
participants and legacy control routes reject it. Interrupt has narrower authority than
ordinary steer: the verified sender must be this Main's own root session or its
owner-created supervisor bound to that root. Configuration cannot grant this
authority. An unauthorized request fails with
`FABRIC_INTERRUPT_NOT_AUTHORIZED` and is not delivered, even as an ordinary steer.
Bridge admission checks the bridge-verified identity, never identities in message data.

Main admits at most one actual interrupt per turn, including the HOLD-induced
restart. Another authorized sender's interrupt in that turn becomes an ordinary
steer without another abort. The same sender must wait 60 seconds between actual
interrupts to this target; requests inside that window fail with
`FABRIC_INTERRUPT_RATE_LIMITED` and are not delivered. Cooldown refusal takes
precedence over same-turn coalescing; an idempotent retry of an already-admitted
command remains a duplicate, not a second interrupt.

The native supervisor convention is an owner-created `supervisor` or
`*-supervisor` directive actor observing `agent_settled`, with `delivery: "steer"`
and `triggerTurn: true`. Creation records an immutable `supervisorFor` root
binding; a name, ordinary actor membership, later configuration changes or a
forged message field cannot grant it. Old records without this binding remain
closed; recreate the supervisor from its owning Main to grant it. Adoption to a
different root does not transfer the original root's delegation.

The receiver must run this Fabric version on a Pi host with `ctx.abort()` and
`agent_settled`. Native cancellation is cooperative: a blocked event loop or a
tool that ignores Pi's abort signal cannot meet a fixed preemption deadline.
Owner stop, reload and session replacement retain their existing vetoes; journal
replay never issues a second abort. This API does not interrupt Herdr-typed prompts
or the fleet work-inbox/report-relay path.

Fabric injections carry structured [turn provenance](turn-provenance.md) on capable Pi hosts. The sender is the admitted participant; message text cannot select a human channel or principal.

`agents.wait({id})` waits for a spawned agent; `agents.join({id})` is an alias with identical arguments, result, progress, and notification behavior. A wait is bounded by `timeoutMs`: 5 minutes by default, and a larger value is clamped to 5 minutes, the limit of the foreground bash guard, because a wait holds its session in the foreground (smarty-dev#854). A child that is still running at the bound keeps running, the wait throws, and the child's result arrives as a completion message after the turn. In an interactive Main (TUI or RPC; not a task agent, actor, or print/JSON run), the bound is 60 seconds and reaching it is not an error: the wait returns the child's live status record (`status: "running"`) with `waitTimedOut: true`, so Main is back at a tool boundary where held followUps land (smarty-dev#2119). Use `wait` as the canonical spelling. The hosted `AgentService` and `AgentServiceClient` expose both methods too. [Jev programs](jev.md) follow the same `wait`/`join` naming.

### Native Pi task final-answer boundary

An ordinary native Pi process task freezes its final assistant answer when it is durably
recorded in `final-answer.json`. The immutable receipt fences input immediately.
Fabric reads the worker's associated validated terminal snapshot, but public status
remains `finishing` and `agents.wait`/`run` stay pending until captured native/tree
exit is confirmed. Run/result/handle records expose `finalAnswerReceipt: { id, recordedAt }`. Structured replies retain
`replyVia`, `value`, and schema failures; the answer receipt cannot promote a failed
reply to success. Intermediate prose and tool turns remain steerable. Actor
activations retain their continuation semantics. Claude and external placement
answer validation rules are unchanged; local process tasks also join execution exit.

Later `steer` and `followUp` calls reject with `FabricTargetTerminalError`, carrying
`code: "FABRIC_TARGET_TERMINAL"`, `targetId`, and `finalAnswerReceiptId`, including
across owner-control ACKs and TypeScript guest catches. Queued but unconsumed
messages produce an asynchronous typed notice for **each original sender** and
original message ID. Attribution comes from the manager-admitted native control
journal, not final prose, message data, or a worker-selected notification address.
Already consumed non-final controls receive no refusal.

Pending refusal notices stay durable in the owned run directory. Main and resident
owners use their existing sender route/mailbox paths; failed routes retry on status,
archive recovery, and retention-sweep wakes. A host restart can reconstruct an
outbox from the final receipt and original control journal. An unavailable sender
remains delivery debt, not a successful notification. A retained `.delivered`
notice marks an acknowledged route or durable mailbox handoff, **not sender
consumption**, and suppresses duplicate recovery. Collection requires those route
receipts for refused/unread controls; pending, malformed, or identity-mismatched
artifacts veto deletion. Python kernels currently stringify host exceptions rather
than exposing these TypeScript custom error fields; typed notice data is unchanged.

A final answer or a completed wait is **not native custody release**. Fabric retains
the transport PID, admission permit, run files, and execution-tree obligation until
the existing owned-tree close confirms exit. Stop acknowledgment alone does not
confirm exit. Consume the result and separately verify native terminal state before
reclaiming a child's exclusive source scope.

### Main display names

An interactive local Main publishes its valid Pi session name, or its Herdr agent name when
unnamed, or `main` on any lookup failure. At start and each reload it reads
`herdr agent get <pane>` once using `execFile`, without a shell, with a 2 s timeout;
there is no polling. Print/JSON roots and child runtimes do not query Herdr.
`agents.sessions()` shows the participant's `name` and optional `herdrPane`.

These names and panes are unauthenticated display metadata under the same-UID boundary,
not routing custody or authority. Use the exact `session:<uuid>` participant id to target a
Main. Name-based routing work is deferred to smarty-dev#8130.

### Opt-in process task placement

A Main can route ordinary `transport: "process"` Pi task agents through a host-configured external launcher. Unconfigured hosts remain local. See [process placement configuration](configuration.md#process-task-placement) for the `smarty-task-ryzen2 --host auto` example and polling contract.

Declare locality requirements explicitly, for example:

```ts
const handle = await agents.spawn({ task: "Inspect the private corpus", transport: "process", needs: ["corpus"] });
const result = await agents.wait({ id: handle.id });
```

The reserved need `needs: ["local"]` **always pins spawn/run to the Main's host**, even when `agents.placement.default` is `"remote"`. `"local"` is never a launcher capability: host config validation refuses `capabilities: ["local"]` with `AgentInputError` (`code: "FABRIC_AGENT_INPUT_ERROR"`, `field: "agents.placement.capabilities"`). Needs and launcher capabilities are NFKC-normalized, lowercased, split on commas/Unicode White_Space, validated as [a-z0-9._-] tokens, and deduplicated before matching. Thus `LOCAL`, ` local `, and `local,compute` also pin to Main and are refused as capability declarations. Other needs absent from the configured target's guaranteed capabilities keep the task local. Do not claim capabilities that `--host auto` cannot guarantee on **every** candidate host. Each configured local fallback appends one `placement.local` JSON line with its reason to the run's existing `events.jsonl`; remote launches append `placement.remote` and their terminal `placement.result`. Actor activations, routed/inherited sessions, resolved account pins, effectively disabled extensions (including `agents.extensions: false` when run omits the request setting), recursive or durable runs, non-Pi runners, and unsupported worker features stay local. This is the Main task path, not actor-pass offload.

Before choosing a remote host, placement keeps caller-local working directories on Main: the caller's temporary directory, `/srv/scratch`, and `~/.local/state` stay local even beneath a configured `sharedMounts` root. The check includes canonical paths and missing descendants; an explicit or inherited write policy also stays local to preserve its writable roots. Other existing caller directories must be inside a host-declared shared root to be eligible for remote placement. For the fleet launcher, target cwd/input existence is checked in the existing read-only SSH preflight, with a total preflight budget of at most five seconds. A missing target cwd gives a typed, known-unlaunched refusal naming the path and `needs: ["local"]`; it never starts the launcher or retries after an uncertain remote launch.

`agents.spawn` and `agents.run` also accept optional `requires: [absolutePath, ...]` to preflight named inputs on the **selected execution host** before starting its worker/model. The array may contain at most **64** paths; every entry must be a literal absolute path, contain no `.` or `..` path segments, line breaks or control characters (including NUL), and occupy at most **4096 UTF-8 bytes**. Entry validation errors identify the `requires[index]` and the violated rule. Invalid declarations and missing local inputs throw `AgentInputError` (`code: "FABRIC_AGENT_INPUT_ERROR"`, `field: "requires"`, `launchOutcome: "unlaunched"`). Local process placement checks existence before worker launch, including placement fallback and unconfigured hosts. Files and directories are both accepted. Non-process session transports currently cannot retain execution custody and are disabled; any nonempty `requires` declaration selecting one of them is refused centrally by the manager with the same typed, known-unlaunched error before preparation or launch, whether the transport is requested or configured.

```ts
const result = await agents.run({
  task: "Inspect this Main-local input",
  needs: ["local"],
  requires: ["/absolute/path/to/input"],
  transport: "process",
});
```

For remote placement Fabric passes each path literally as a repeated **`--require PATH`** launcher argument before the prompt's `--` separator. The current `smarty-task-ryzen2 --help` describes `--require PATH` as repeatable preflight for a literal absolute existing file/directory on the selected target before model launch; `--input` is the **legacy** check and is not used by Fabric. Main does not check remote input existence. Custom placement launchers must support `--require` when `requires` is used. These are target-local inputs, not requests to ship files or to change host selection, and the preflight does not pin their contents against later changes. A launcher refusal is not permission for local fallback/relaunch.

Remote handles still use `agents.status`, `wait`, `run`, and `stop`. `wait` bounds still detach observations without cancelling the task. A terminal native `rc` receipt settles the run; a partial `result.md` does not. A failed filesystem-only startup executable probe keeps tasks local with an audited `placement-probe-failed` reason. Once a launcher is invoked, its failures never cause local fallback or automatic relaunch. Ambiguous launch/exit outcomes retain execution custody and local run files. The configured cancellation command requests stop; only the terminal receipt confirms exit.

One-shot placement does **not** stream text/tools, report token usage/cost, mirror native transcripts, implement local worker recovery, or provide steering/follow-up/compaction. Those controls reject explicitly. Model/effort are requested through argv, not independently attested on the remote host. The remote host's own Pi profile and launcher govern permissions, instructions, extension/tool availability, and temporary-directory policy. Keep needs accurate; Fabric itself does not ship a workspace or grant target access; the Ryzen 1 example delegates Git workspace shipment to the launcher with `--src {cwd}` and uses an explicit work-host SSH alias map.

Pass `source: "none"` for a task that needs none of its cwd's files: no source is shipped. Under `agents.placement.localFallback: "refuse"`, a task that would run locally fails instead; see [placement](configuration.md#process-task-placement).

### Background completion inbox

The resident writes a read-only `admission.json` beside its session actors registry. Its format-1 JSON contains `writtenAt`, `cap`, `held` (`actorId`, `actorName`, `runId`, `acquiredAt`, `lastProgressAt`) and `waiting` (`actorId`, `actorName`, `runId`, `since`). Times are epoch milliseconds; nonactor tasks sharing the pool have null actor fields. The 0600 file is atomically replaced after coalesced permit/progress changes. Read it with an ordinary JSON CLI; never edit it to control admission.

Held entries follow actual permits through preparation and execution, not actor registry `running` labels. `lastProgressAt` advances on newly observed worker status/lifecycle activity, never on an unchanged reread. It is not a death or cleanup proof: silent runs may remain live, publication can fail, and a stopped resident leaves its last snapshot behind.

`agents.spawn` validates the request and returns a handle. With a free concurrency slot, Fabric launches the worker and returns a `running` handle. When every slot is occupied, it returns a `queued` handle without waiting for admission. `agents.list` and `agents.status` show queued runs with a one-based `queuePosition`. Fabric admits them in FIFO order as running children finish. Queued spawns count against `maxPerExecution` and the calling program's `agentBudget`; cancelling one does not refund that count.

Process tasks enter non-terminal `finishing` after native final settlement, while the captured worker and its owned process tree drain. The worker keeps its raw `status.json` status `running` until stream draining and result validation finish; its `finishingAt` milestone lets the supervisor expose `finishing` without treating a provider-recovery attempt's EOF as task completion. Final text is already readable through `agents.status`/`list`, but text such as `QUIESCENT` or `done` is not a completion event. A worker's terminal candidate also remains `finishing` until the supervisor confirms native close and whole-tree exit using the existing custody checks. Confirmed exit permits normal terminal settlement and admission release. Unconfirmed custody instead produces a terminal failure while retaining execution admission and files.

Descendants get the existing cooperative-stop grace to exit naturally (5 seconds in the execution worker; 7 seconds at process transport settlement). Survivors are terminated through birth-checked TERM/KILL custody. The terminal result retains a `finished with forced cleanup of N descendants` warning when descendants were forcibly cleaned up, unless the existing Pi exit-grace warning already records that escalation. Finishing has a fixed cleanup deadline; it cannot remain pending indefinitely. Unconfirmed tree exit settles as `failed` with `errorCode: "CUSTODY_UNCONFIRMED"`, `executionCustody: { state: "unconfirmed", descendantsMayRemain: N, reason }`, and an error beginning `custody unconfirmed: N descendants may remain`. Final text remains readable, and wait/join resolve; this failure is **not** an exit receipt. Execution admission, the unresolved-worker marker, and run/worktree files remain retained until exit is proven. A supervisor-owned `custody-failure.json` preserves the failed outcome even if the lost worker writes another status. An explicit `stopped` or `timed_out` outcome can retain the exact bounded native stop debt; it still cannot release admission or authorize collection. Unbounded custom handles and completed candidates cannot use that exception. Windows retains its native-close/helper contract; unconfirmed debt likewise cannot authorize success or collection.

Worker finishing uses native child exit/close events and execution-specific cgroup.events `populated 0` notifications when available, with one absolute cleanup deadline anchored at native settlement and one-shot TERM/KILL escalation. The manager joins its captured `closed` and verified `treeClosed` receipts, or captures legacy descendant custody once on entry, checks it after native close, and once at the existing grace deadline if descendants remain. Its existing bounded grace is the safety check before cleanup. There is no periodic status/liveness timer or membership sampling during finishing. Without an execution-specific cgroup notification, native events, escalation events, and the deadline perform bounded exit checks; shared session scopes cannot prove that the worker's execution tree is empty.

`agents.wait`/`join` wait through `finishing` and return only a supervisor-terminal result. Their ordinary observation bounds and cancellation behavior still apply. `finishing` is deliberately absent from the terminal status set, so callers that check only terminal statuses keep working.

`agents.wait`/`join` can wait on a queued handle through admission and completion. Their wait bound includes time spent queued. `agents.stop` removes a queued run without launching its worker and settles its result as `stopped`. A returned queued handle belongs to the session: returning from, timing out, or aborting the calling `fabric_exec` program leaves it queued. Session shutdown still stops session-owned queued and running children. These admission rules apply to every local worker transport. Queued receipts are currently session-only: a saturated durable spawn cancels its accepted queue entry, safely rejects, and returns no queued handle. If a cancellation races worker creation and exit cannot be confirmed, Fabric retains its run/worktree files, reports cleanup pending, and refuses cleanup until the worker is checked manually.

Independent work can continue without polling. With `agents.notifyOnComplete` enabled (the default), a concise UI notice appears when a detached run finishes. Full outcomes remain in agent activity and logs. Unread results are batched into Main's context after the current assistant turn's entire tool batch, without waiting for its final answer. If Main is idle, unread results wake it once.

`agents.wait`/`join`, supervisor-settled terminal `agents.status`, and cleanup acknowledge the result and retract any pending notification, including completion that arrived before the wait. Running status, provisional terminal attempt status during retry/resume, and UI/list polling do not acknowledge results. Acknowledgment means the Fabric program received the result: return the relevant outcome to Main when it needs to reason about it. Prefer `wait` over a polling loop. Fabric refuses a foreground `bash` call, native or through `pi.bash`, whose sleeps add up to more than 5 minutes: a long `sleep`, a sleep in a counted `for` loop, a sleep in a `while` or `until` loop without a `timeout`, a sleep whose length is not a literal (`sleep $((t-now))`), or a `flock -w` wait. The tool call's own `timeout` or a literal `timeout N` bounds the estimate. A session that waits in the foreground takes no steer or ask. Start the poll detached, or wait for a completion message or a mesh event, and end the turn.

Durable spawns use the same inbox. Undelivered envelopes survive disconnects; receipts survive reconnects. Escape or an errored Main turn parks pending results: Fabric does not start a turn to deliver them, and they join Main's next turn, whatever starts it (typed input, a peer message or another trigger). Explicit lifecycle subscriptions, actor messages, and trajectory handoffs retain their separate delivery policies. A terminal run can still report incomplete work; Main must inspect its result.

Inbox delivery receipts require the completion carrier in Pi's actual session JSONL, with a matching session header and successful file/namespace durability barriers. Pi's in-memory entry list, a failed append, a fresh unflushed session, and tree navigation are not receipts; the durable source stays unread. In-memory-only hosts cannot confirm durable inbox delivery.

Completion recovery keeps worker-attempt candidates separate from the supervisor's settled logical-run outcome. A failed startup or recoverable stop is not delivered or returned by a durable wait while its pinned supervisor can still retry it. An orphan candidate becomes eligible only after that supervisor process is gone; a settled outcome takes precedence. Legacy launch manifests without a supervisor identity cannot prove orphan settlement, so their worker status stays retained and is never automatically promoted.

Receipt-time archival preserves the settled result's bytes and inode, but a visible rename is not a durability confirmation. The journal retains a durable pending hard link until the archive directory, source directory, and their namespace ancestors have been synced. Recovery re-archives a restored source or re-confirms a crash-left archive before retiring its versioned claim or removing its worker attempt. Even claimless recovery can restore a lost rename from the pending link. Receipts continue to suppress duplicate delivery; idle scans inspect pending evidence, never archived history.

Full journal results are readable only by the original recipient session or its validated, claimed exact-lane successor (same project root, cwd, name and role). Other sessions see bounded status metadata and the pending/addressed-to state, never private task, text, error, structured value, usage or log/session details; their reads do not acknowledge the recipient's result. Receipted outcomes do not replay to later successors; a successor cannot clean up or read logs for predecessor-owned runs. Journal result availability is not durable-run operational ownership: ordinary local runs continue to use their local manager for log and cleanup. Durable receipts fence replay. An unreadable, malformed, or identity-mismatched fence fails closed: no successor claim, private body access, delivery, or replacement receipt; the source is retained and a storage diagnostic is surfaced until repaired. Their live mesh claims are retired with ownership/version checks and crash leftovers are reconciled even when notifications are disabled.

### Actor children and reply targets

A child's immediate spawner is distinct from its lineage root. `agents.spawner()` returns `{ id, kind, runId? }`; `agents.followUp({ id: "spawner", message })` and `agents.steer` accept that bound target. Inside an actor-spawned task, it names the actor and its spawning activation run, not the implementing lead's Main. `agents.main()` / `id: "main"` still deliberately address the root Main. An absent spawner binding fails and does not fall back to the root; old workers must be respawned to get the new binding.

Automatic completion goes to the spawning actor's live run inbox. If that activation ends before consumption, a write-ahead result is transferred once to that actor's persisted mailbox for its next activation. Wait/status consumption or live-inbox delivery suppresses a later mailbox copy. The mailbox envelope includes `data.resultFile`, an actor-local JSON file containing the full result (including structured value), so a later activation can read more than the bounded notification. Consumed foreground/live results leave no full-result archive; a mailbox handoff retains its result until that activation consumes it. Unread results and receipt tombstones are bounded by `retention.actorRunArchiveMs` on the existing owner sweep (pending mailbox items are protected). Stopped actors retain unread results within that retention window; Fabric never silently delivers them to Main as Main-owned children. A session-owned child still stops when its spawning worker shuts down; that stopped outcome is preserved, not a promise that the child survives shutdown.

Live preparation never consumes individual outcomes: only a completely prepared batch gets one atomic pre-send receipt, and its full results remain until delivery cleanup. As with any uncertain `sendMessage` outcome, a committed pre-send claim chooses at-most-once delivery. Foreground `run`/`wait`/terminal `status` commits durable consumption **before returning the value to the actor program**, not in a best-effort post-delivery receipt. A transient receipt failure is retried once; persistent failure rejects the observation without returning an unrecorded result. Archive unlink failure does not undo consumption or fail a returned result. A mailbox activation refused by `validWhile`, unable to start its worker, or failing without actual model output/tool execution retains the full result in a persisted deferred-handoff side store, outside the runnable FIFO. The next valid activation receives labelled unread-child context with the original activation facts and `data.resultFile`; it does not retry the stale handoff as the current activation. Owner restart restores this side store but does not independently launch a retry. Successful inference consumes the attached snapshot and removes its full archives. Deferred handoffs expire with `retention.actorRunArchiveMs`.

**Review-role mitigation for older installations (synthetic and unit-tested; not independently native-Pi verified):** this mitigation's evidence is separate from the native actor-child routing proof; do not attribute that proof to this workaround. For bounded subtasks, keep the result in the same `fabric_exec` program and wait before deciding the verdict:

```ts
const result = await agents.run({
  task: "Review this bounded part of the diff; return your findings. Do not message Main.",
  transport: "process",
});
return result;
```

`agents.run` includes the wait; alternatively `spawn` followed by `await agents.wait({ id: child.id })` in the same program acknowledges the result. Inspect its terminal status/error and do not declare review complete if the wait or program deadline expired. On updated workers, addressed progress can use `id: "spawner"`; no `fabric_reply` action is required for ordinary task-agent final results. Do not substitute `id: "main"` for an actor reply target.

### Native runner session attribution

Pi runs record the live native Pi session ID in `runnerSessionId`, including
`--no-session` task agents and durable actors owned by Main or a resident host.
This is the ID sent upstream as the gateway's `session_id`; it is **not** the
transport `sessionId` (for example, a process PID) or the Fabric run ID.
`agents.status`, `agents.wait`, and run listings expose the latest native ID.
If Pi replaces its session during a run, `runnerSessionIds` keeps the distinct
observed IDs in first-seen order, while `runnerSessionId` follows the latest.

Run records also retain `mainAgentId` and `fabricSessionId` for the parent Main,
alongside the task name and, for actor activations, `actorId`/`actorName`.
Actor run copies retain these fields in `runs/<run-id>/status.json`.
The `pi.agent_start` and terminal `run.*` lifecycle payloads carry
`runnerSessionId` and the parent `fabricSessionId` when available.
Native identity comes from Pi's live session manager, not a pre-launch session
header: Pi can replace a header-only session's seeded ID during startup.
No new store or configuration is required.

### Work-item attribution

Pass `workItem` to `agents.spawn`, `agents.run`, `agents.handoff`, or `agents.createActor`
(`agents.create` is an alias) to associate the work with a GitHub issue or pull request.
Use the exact `https://github.com/OWNER/REPO/issues/NUMBER` or
`https://github.com/OWNER/REPO/pull/NUMBER` URL, at most 200 characters, without a
query, fragment, or trailing slash. If omitted, a child inherits its caller's
item. Set `PI_FABRIC_WORK_ITEM` when launching Main to give it a default. A live
actor keeps the item resolved at creation for all its activations across restarts.

Run records include `parentSession` (the immediate caller's native session),
`parentRun` (that caller's Fabric run, if any), and `workItem`. For actor
activations without a spawning run, `parentSession` identifies the owning session
when known. New records use `null` for unknown or inapplicable values; older
records can omit the fields. These fields do not change reply routing or access.
Remote placement and sandbox runs record attribution in the launching host's
status. Their remote bootstraps do not yet pass the item to descendants.

### Stalled Pi error recovery

After a failed or aborted assistant response (including `Error: Terminated`), Fabric allows Pi's own retries to recover. The recovery watchdog honours native `auto_retry_start.delayMs` announcements with the announced delay plus 60 seconds of slack, capped at a 10-minute recovery incident. Errors and lifecycle chatter without a delay do not extend the deadline. Nonempty text/thinking/tool-call deltas refresh the no-progress timer; a successful assistant response clears recovery. Healthy inference and tool execution retain their existing deadlines, and the overall run deadline still applies.

Process Pi task children use native retry settings of `retry.maxRetries: 6`, `retry.baseDelayMs: 5000`, and `retry.maxAgentDelayMs: 160000` (5, 10, 20, 40, 80, 160 seconds) through a child-local agent settings file, only when neither the user's agent settings nor project settings specify `retry`. The original settings are unchanged. Each task keeps a native `session.jsonl` in its run directory. Without an interrupted report to return (below), a child that exits on overload, transient throttling, server errors, or a premature disconnect before its final answer can resume that exact session after 30, 60, then 120 seconds, at most three times within the same 10-minute incident bound. Stops, aborts, account/quota limits, deterministic errors, and final answers prevent resume. Recovery announcements appear in run events, `run.resumed` lifecycle entries, and status warnings; exhausted recovery keeps the session on disk until normal run cleanup.

Child shutdown after RPC stdin closes is bounded: 5 seconds for graceful exit, then SIGTERM and a further 5 seconds before SIGKILL. Recovery failures settle `agents.wait`/`join` and notify detached callers normally. Same-session recovery preserves prior conversation and completed tool results; it sends a short continuation prompt without replaying the original task. Already-running workers retain their loaded implementation; newly launched workers use the rebuilt package.

### Interrupted task final reports

Pi workers atomically replace the run's `status.json` as assistant text arrives. `lastCompleteText` retains the last nonempty, fully streamed assistant message (including prose before a tool call); `partialText` retains the current assistant text snapshot/deltas until that message completes. Both use the existing bounded `latestRunText` retention. Thinking and tool-argument deltas are never treated as report text. If forced termination prevents the worker from publishing a terminal record (including an immediate Windows stop or SIGKILL), the manager retains `text`, `partialText`, and `lastCompleteText` from that last atomic checkpoint in its synthesized result. Stop/deadline status and error stay authoritative: checkpoint prose is not a completed result or structured reply. Status reads and atomic replacement use bounded retries for transient Windows sharing conflicts, without replaying the task.

An ordinary Pi task that ends with a model stream disconnect/premature close or `server_is_overloaded` after a completed tool turn can expose its persisted output without losing the report. **The status stays `failed`**, with the original `error` and native child `exitCode` (even when that code is zero). `partialText` and `text` hold the raw partial report if present, otherwise the preceding complete assistant message, explicitly treated as partial output, never as a completed report. `warnings` separately contains `final report interrupted by a model stream error; showing the last persisted output` and the error. Retained text is not proof that the requested work or report is complete: consumers requiring success must require `status: "completed"` before interpreting a verdict, structured reply, or JSON prefix. `agents.wait`, `join`, and `status` retain the full record. Background completion and compact handoff summaries preserve the warning and identify the output as partial; handoffs report `completed: false`.

Fabric makes no model call to regenerate this report and writes no summary; an eligible interrupted report prevents same-session resume without changing the failure status. Eligibility also requires that the interrupted turn has no tool call that started and is still unresolved: streamed calls (including completed argument streams), completed `toolUse` messages awaiting execution, and running tools must all resolve before an earlier completed tool turn can authorize retention. Runs without completed tool work or persisted assistant text keep their previous failure/recovery behavior. Stops, timeouts, deterministic/account errors, lost oversized events, and actor directives do not qualify. Structured reply/schema handling cannot promote a failed interruption to success, even if a durable `fabric_reply` already exists. Normal completion is unchanged. No extra store or configuration is needed (smarty-dev#7567, #6730).

### Fleet write attribution for process children

Ordinary process workers and their CLI children receive `SMARTY_ROLE=task-agent` before
exec. A valid parent `@SHA` stamp is retained as `task-agent@SHA`: `smarty-role` stamps
all session roles with the shared org repository revision, not a role-specific content hash.
An unstamped parent stays unstamped; Fabric does not invent provenance. The fleet write
governor derives their lane from the child's cwd, not from a role or a lane environment variable. Explicit actor runs retain their inherited role
and set `PI_FABRIC_ACTOR_NAME`; that actor identity takes precedence in the governor. An
ordinary task spawned by an actor clears `PI_FABRIC_ACTOR_NAME`, so its governed
writes count as the task-agent writer, not as the spawning actor. This is write attribution, not an authorization boundary.
Ordinary tasks drop the spawner's `PI_FABRIC_ROLE` override, `PI_FABRIC_ROLE_SESSION`,
`PI_FABRIC_ROLE_PROJECT`, and `SMARTY_READ_CLASS`,
so participant discovery cannot still report the parent's role or critical-read class.
Explicit actor runs retain both. Parent environment and bound session/mesh routing are unchanged.

Process task agents set `SMARTY_GIT_READ_ONLY=1` and replace inherited Git credential helpers with a task-only helper that requests the existing read App token for the GitHub owner in the remote path; it answers credential `get` only and refuses other hosts. The token is used in memory and grants only the read App's existing `contents:read` access, so fetches can work without exposing the global write helper and pushes remain denied. Actors and Main do not receive this configuration, and no standing access is added.

Task agents return status to their parent; they must not call `smarty-status` to update the
parent's status comment. That helper keys ordinary comments by role/worktree, so a task
agent's call would create a separate `task-agent/<worktree>` comment and leave the
parent's unchanged. The parent owns and writes its status updates. No parent-role environment variable
is exported for status impersonation.

The installed admin audit's `actor()` likewise records `PI_FABRIC_ACTOR_NAME`, else
`SMARTY_ROLE`. Non-actor session roles rendered by `smarty-role --format fabric` (including
security passes and acceptance auditors) therefore execute and are recorded as `task-agent`;
the role instructions describe the assignment, not a separate process identity. This coarse
attribution is intentional for delegated work: it identifies the actual task-agent writer
without claiming the parent's role. It does not identify the named review assignment; retain
that provenance in the Fabric run/task and review receipt. Work requiring a distinct session
role in the admin audit must use a separately role-launched root session, not an ordinary task
agent. Fabric does not change those external helpers or their audit schema.

### Spawn-bound task return address and escalation guard

For process-transport tasks, `agents.main()` returns the **immediate spawner's exact
participant id and native Pi session id**, captured at launch. Sending to `"main"`
uses that same address. Recursive tasks may return to their task/actor spawner;
Fabric does not discover a replacement by name, role, or principal. The original
`PI_FABRIC_MAIN_AGENT_ID` and `PI_FABRIC_SESSION_ID` remain the root topology and
storage fields; they are not overwritten with a nested task's return address.

A process task's `agents.send`, `agents.steer`, `agents.followUp`, or `agents.tell` to a Main may
address only its bound spawner, that spawner's ancestor chain, or an explicitly
allowlisted exact Main session. Other Main-bound sends fail before publication
with `TaskEscalationTargetError` (`FABRIC_TASK_ESCALATION_TARGET_DENIED`), naming
all allowed ids. Task-to-task/actor sends retain existing routing; Mains, explicit
actor activations, and other transports are not subject to this guard. A task
spawned by an actor remains a task (the inherited actor id is cleared), while the
actor name remains available for existing fleet write attribution.

**Launcher/helper contract (smarty-dev#2950 / #2982):** set
`PI_FABRIC_TASK_ESCALATION_TARGETS` on the spawning Pi process **before its Fabric
runtime is initialized** to a JSON array of exact session targets, for example:

```sh
PI_FABRIC_TASK_ESCALATION_TARGETS='["session:<product-owner-org-session-uuid>"]' pi
```

The shared helper must obtain that session from the product owner's explicit org
instance binding, never from a role/name lookup. The default/unset value is `[]`;
invalid JSON or non-`session:` entries are rejected. This smallest implementation
uses the environment contract, not a new `fabric.json` key or public spawn option.
The manager snapshots the list and propagates it unchanged to recursive process
children, so later ambient changes cannot retarget a running child's sends.
Stop/respawn children to apply a changed binding or allowlist.

Fabric itself (not the external helper) sets `PI_FABRIC_SPAWNER_ID`,
`PI_FABRIC_SPAWNER_SESSION_ID` (the actual native Pi session, not a PID),
`PI_FABRIC_SPAWNER_CHAIN` (JSON exact ancestor ids), and
`PI_FABRIC_TASK_PROCESS_CHILD=1` through the manager-owned launch snapshot. Do not
set those manually. These are wrong-recipient safety checks within the trusted
local process boundary, not a sandbox against a hostile same-UID agent.

### Image-heavy lifecycle events

Pi repeats message history in `agent_end.messages` and tool results in `turn_end.toolResults`. Fabric streams past these redundant top-level fields, recording empty arrays in the worker event log. Large accumulated histories therefore do not trip the event-size guard or interrupt completion/retries. Authoritative message/tool events, final text, usage, and Pi's persisted session history are unchanged.

The 4,194,304-character guard still applies to other event data, including a single oversized authoritative message. It is not a model token limit. Already-running workers keep their loaded implementation; newly launched workers use the rebuilt/updated package.

### Reuse discovered model keys

Use `agents.models({ runner: "pi" })` and copy the returned `key` verbatim, or use an explicitly configured `models.aliases` name. Reuse the `model` returned by a successful spawn. Do not reconstruct it from an agent's display name. For example, an agent named “Sol” need not share the version number of one named “Astra”. Prior success with one key does not validate a different key.

`provider/model` selectors prefer an exact visible match. A near-miss ID resolves to the closest available model on the **same provider**, using Fabric's existing similarity ranking; ties prefer recent usage, then canonical key order. For example, `openai-codex/gpt-6-sol` resolves to `openai-codex/gpt-5.6-sol` when that is the closest visible model. The returned handle's `model` and the worker's `requestedModel` contain the canonical selection. Unknown providers and names without sufficient resemblance still fail before launch. Model IDs containing `/` stay provider-scoped. Configured aliases keep their ordered, exact-target fallback chains.

For independent launches, await `Promise.allSettled` and inspect every result. An uncaught `Promise.all` rejection ends the Fabric program and can abort sibling calls still in flight; it does not prove every requested model was unavailable. Already completed calls are not rolled back, so retain successful handles and retry only failed launches.

```ts
const requests = [
  { task: "Review src/guard.ts", model: "anthropic/claude-sonnet-4-6" },
  { task: "Review src/guard.ts", model: "openai-codex/gpt-5.6-sol" },
];
const results = await Promise.allSettled(requests.map(request => agents.spawn(request)));
return results.map(result => result.status === "fulfilled"
  ? { ok: true, handle: result.value }
  : { ok: false, error: String(result.reason) });
```

### Parent inheritance and fleet model policy

Without an explicit `model`, Pi children and live actors inherit the spawning run's **actual admitted model and thinking**, ahead of `agents.model` / `agents.thinking`. This includes actor/task parents, not just Main. Explicit model/effort choices still win; a different runner does not inherit a Pi model. Global actor templates retain deferred inheritance until import.

The trusted host's `<agentDir>/fabric.json` can set:

```json
{ "agents": {
  "deniedModels": ["cliproxyapi/gpt-6-astra", "cliproxyapi/gpt-6-sol"],
  "deniedModelReplacement": "cliproxyapi/gpt-6.1-sol"
} }
```

These policy keys are ignored in project/workspace `.pi/fabric.json`, even in trusted projects. The default deny-list is empty. Fabric checks requested selectors and canonical selections case-insensitively, including aliases, inherited models and defaults, before spawn/create or model-setter mutation. A denial raises `FabricModelDeniedError` (`code: "FABRIC_MODEL_DENIED"`), names #2236 and the configured replacement, and never silently falls back to another model. Alternate runners also admit the backend selector produced by their argv normalizer (including `veda/`, `claude/` and `anthropic/` routing forms). Under active policy, Claude aliases must have an allowed native CLI catalog `resolvedModel` (checked as both a runtime ID and `anthropic/<id>`); Veda requires backend `pi` and an exact concrete `provider/model` resolved by the Pi registry. Unknown targets, Veda aliases/bare IDs/defaults and other Veda backends fail closed with the same typed refusal before queueing or durable submission. Allowed canonical targets, not unresolved selectors, are forwarded to workers. In-place Prewalk checks policy at manual/automatic arm and again before switching Main, and denied binding clears preserve the old binding when the actual owning-session fallback is denied. The fixed refusal code is preserved in public TypeScript guest catches; arbitrary host error properties are not transferred. Deploy the host policy to enforce the fleet list; rebuilding does not retroactively change existing workers or resident owners. See the [public-path CLI proof and installation-only owner gate](model-policy-acceptance.md).

### Explicit model exceptions (#3134)

`agents.spawn`, `agents.run`, `agents.create` (including `createActor`) and actor
`agents.setModel` refuse an explicit selector matching the configured
`requireReason` prefixes unless `modelReason` (or its `opusReason` alias) is a
non-blank string of at most 200 JavaScript characters. The package default is
`["gpt-6-astra", "opus", "claude"]`; bare entries match any provider and
provider-qualified entries restrict the provider/model prefix. Claude models
and the `claude` runner additionally require the reason to name `#N` or an
issue URL. No explicit model is silently substituted; only indirect/default
resolution may use the optional host fallback. The error names the configured
runner role default and tells the caller to omit `model` or supply a named exception:

```ts
await agents.spawn({ task: "Bounded compatibility probe", model: "cliproxyapi/gpt-6-astra",
  modelReason: "Named exception: reproduce an Astra-specific parser failure" });
```

Only the trusted host's `<agentDir>/fabric.json` may override the list:

```json
{ "agents": { "modelPolicy": { "requireReason": ["cliproxyapi/gpt-6-astra"] } } }
```

Bare entries match a model-ID prefix on any provider; provider-qualified entries
match that provider/model prefix. Matching is case-insensitive. The default list
is `["gpt-6-astra", "opus", "claude"]`; `[]` disables the gate (rollback).
Project/workspace policy entries are ignored even in trusted projects. The
trusted profile may also set `modelPolicy.fallbackModel` and
`fallbackThinking`; these are not root-policy rollback fields and the fallback
model is not package-defaulted. Omitted `model`, inherited role or project
defaults, Sol and other unlisted models are unaffected unless indirect
resolution needs the configured fallback. Existing actors recheck grants on launch/resume;
an explicit `setModel` request needs its own exception. Aliases resolve before
exception admission; only the exact canonical target can match a grant.

The reason is retained verbatim on run records and actor definitions/session
bindings, and follows the effective binding into activation run records. Clearing
or replacing a binding clears its old reason. `opusReason` is accepted as an
alias for request-level `modelReason`; this does not add a configuration key or
change the config API. A Claude model or the `claude` runner requires a reason
that names an issue (`#N`) or includes an issue URL. The `run.spawned` lifecycle
event is emitted after actual worker registration (not queue admission) with
`data.model` and, when supplied, `data.modelReason` for metering.

A valid reason is the record, not authority to use Claude/Opus. The switch is
one matching grant in the fixed host source `/etc/smarty/model-exceptions.json`:

```json
{
  "version": 1,
  "grants": [{
    "id": "g-20261014-0001",
    "issue": "Smarty-Pants-Inc/smarty-dev#12140",
    "reason_url": "https://github.com/Smarty-Pants-Inc/smarty-dev/issues/12140#issuecomment-123",
    "role": "task",
    "lane": "fv2-1127fix",
    "host": "intel1",
    "model": "cliproxyapi-anthropic/claude-opus-5-5",
    "thinking": "medium",
    "granted_by": "model-economics-lead",
    "granted_at": "2026-10-14T14:20:00Z",
    "expires_at": "2026-10-17T14:20:00Z",
    "status": "active"
  }]
}
```

Before worker or actor-binding admission, Fabric freshly reads this file. ONE
active, unexpired grant must match the issue inside `modelReason`, the lane,
short host name, exact role and exact canonical model, with effective thinking
at or below the grant's ceiling. There are no model prefixes or alternate
backend/provenance matches. Roles are `task`, `actor:<name>`, or `lane`; Fabric
children are never leads. The lane is the cwd basename of the ROOT session's
bound participant record, supplied by the host, not an environment variable,
child cwd, request argument, manager cwd or project root. A host with no root
binding refuses with `lane-mismatch`. When the root lane cannot be read, every
lane-independent grant field is checked first: a grant that is unlisted,
revoked, expired, over the 72 hour cap, or for another host, role, model or
thinking keeps its own terminal denial. Only a grant that would admit but for
the lane refuses with `lane-unresolved` (a root record that is missing, not
fresh, unreadable, not absolute or names no lane; the detail carries the
lookup's error class, never its path), and an actor keeps retrying that
refusal with its bounded preparation backoff. The lane is
`basename(root Main cwd)`, so a grant for `smarty-pants` does not match a Main
in `worktrees/<lane>`. Each actor captures it once at creation; an actor with no
stored lane (created before this, or whose capture failed) stores the lane
that its first admission reads from a fresh root record. The stored copy stands
in only while its own root's record is present but not fresh and was last seen
at most 30 minutes ago (`EXCEPTION_LANE_FALLBACK_MAX_AGE_MS`). A Main's own
Fabric runtime counts its root as seen now. A root whose lineage was cleanly
closed, or that was last seen longer ago, refuses with `root-ended`. That
refusal is terminal, with or without a stored lane: callerless work parks with
a hard block, and `resetSession` once the root is back is the way out. When the
host cannot tell the root's age (a lookup error, no record without a close
receipt, a write-stalled mesh, or a NATS directory that reports no lapse age),
the stored lane is not used and the refusal stays `lane-unresolved`. Upgrade
note: an actor that an older Fabric already parked with a hard block over its
lane needs one `resetSession`; its next fresh admission then stores its lane.
The host is `os.hostname().split('.')[0]`.
Omitted thinking resolves to the actual effective host default, not low/off;
child bounds clamp ordinary launches, while route-pin effort remains exact.

The file must be a root-owned regular file of at most 1 MiB (normally mode
`0644`), with no group/world write; every parent through `/` must also be
root-owned and not group/world writable. The reader preserves `O_NOFOLLOW |
O_NONBLOCK`, opened-fd `fstat`, bounded reads and stability checks. Provision
only through the reviewed root runner (`smarty-rootops`); no config, agent
directory, workspace or environment variable can redirect it. Unsupported
Windows/ownership platforms admit no exceptions. Missing files use
`file-unavailable`; unsafe metadata/symlinks use `untrusted-source`. Unknown
versions, duplicate ids, ANY malformed entry, unknown status, invalid ISO
date-time or non-increasing timestamps invalidate the whole file (`malformed`).
TTL above 72 hours refuses with `expiry-too-long`; exactly 72 hours is valid.
Set `status: "revoked"` to revoke (`revoked`). Expiration needs no file edit or
sweep (`expired`). Other mismatch denials are `unlisted`, `lane-mismatch`,
`host-mismatch`, `role-mismatch`, `model-mismatch` and `thinking-exceeds`; an
unreadable root lane gives `lane-unresolved` (retried) or `root-ended`
(terminal), as above. All come through `FabricModelExceptionDeniedError`
(`FABRIC_MODEL_EXCEPTION_DENIED`) before a worker is launched.

Bare `#N` means `Smarty-Pants-Inc/smarty-dev#N`; `repo#N`,
`Smarty-Pants-Inc/repo#N`, and that organization's GitHub issue URLs normalize
to the same canonical issue. Foreign-owner references and arbitrary URL
fragments cannot authorize. Leads and Main's own model selection are unchanged;
the fleet default remains GPT-6.

Each admitted launch appends once to
`~/.local/state/smarty/route/opus-exceptions.jsonl`: `grant_id`, `issue`, `lane`,
short `host`, `role`, canonical `model`, effective `thinking`, `run_id`,
`time` and `lane_source`: `root` when the lane came from the root's fresh
record, `persisted` when an actor's stored lane stood in for it. Audit uses the
immutable approved grant, not another parse/read. Legacy
`ts`, `ref`, `reason` and `launcher` remain; nonexception inherited-switch rows
retain their old format. Audit failure is a warning, never an authority source.

**Operator/lead request flow (event-driven, target under 10 minutes):** the
launching lead publishes a mesh `ask` on `fleet.models.exception-request`,
addressed to model-economics-lead's CURRENT session, with
`{issue, reason_url, role, lane, host, model, thinking, requested_by}`.
The lead reads the newest `kind: "announce"` on that topic immediately before
sending; model-economics-lead publishes `data: {session}` at every start.
Main cannot subscribe to a topic on this Fabric, and an unaddressed event
wakes no one. Until [smarty-dev#11077](https://github.com/Smarty-Pants-Inc/smarty-dev/issues/11077)
installs name addressing, use that announced session, NOT
`to: "model-economics-lead"`; after installation the name replaces the lookup.
No extra actor is needed. model-economics-lead replies on the same topic with `kind: "answer"`,
`to: requested_by`, and `{grant_id}` or `{refused: reason}`. A lane waiting more
than 10 minutes alarms chief-of-staff. This is the lead/operator workflow, not
an automatic denial transport or a new actor. The band file
`~/.local/state/smarty/models/claude-band.json` is an untrusted meter, NEVER an
admission authority. The launcher reader of this same v1 format is tracked in
[smarty-dev#12389](https://github.com/Smarty-Pants-Inc/smarty-dev/issues/12389).

Decision C keeps the process-backed fake-worker integration: it proves a denied
request produces no worker launch and a matching host exception completes the
real manager/provider admission path, without contacting a model provider. It
is a native-process admission integration, not a live model end-to-end test.

Protected explicit selections refuse when the required reason is absent. An
indirect/default selection first uses a configured non-protected `agents.model`
when available, otherwise the host/profile
`agents.modelPolicy.fallbackModel`, paired with `fallbackThinking` (default
`high`); this fallback is optional and has no package-wide model default. If the
fallback is unset or unavailable, an inherited Claude binding is refused with
`agents.modelPolicy.fallbackModel` named. Fabric does not silently select a
provider that may not be installed on a non-fleet host. A successful fallback
receipt/result uses the exact transition label:
`model: inherited <old> -> <new> <thinking> (#11863)`.

Each allowed exception or inherited switch is appended as one JSON object to
`~/.local/state/smarty/route/opus-exceptions.jsonl` using one `O_APPEND` write:
`{ts: ISO UTC, role: task | actor:<name>, model: original Claude, ref: issue | null, reason: supplied | inherited-switch, launcher: fabric, host}`.
A receipt/logging failure is surfaced to the caller but does not block the run.

### Requested models are authoritative

For Pi workers, Fabric reapplies the resolved `provider/model` over RPC **after startup extensions finish**, reapplies the requested thinking level, and independently reads `get_state` before sending the task. A successful `set_model` response alone is insufficient: it can echo the requested model even when an extension switches away during `model_select`. Thinking is reported at Pi's effective, capability-clamped level.

With `thinking.bounds` configured, Fabric clamps each run's level into the bounds before launch and reports the original as `requestedThinking`. `agents.run` and `agents.spawn` also accept `thinkingBounds: {min?, max?}` inside the caller's bounds; children inherit the effective bounds and never widen them. See [thinking control](thinking.md#child-runs).

Startup waits for a correlated RPC readiness response. Startup, model admission, and task execution share the run's configured `timeoutMs`; there is no separate 15-second admission cap. RPC readiness does not guarantee a fast `set_model`: authentication checks and async `model_select` hooks can still wait on provider initialization or shared resources during concurrent launches. A slow handshake may use the remaining run budget, but it never resets or extends the overall deadline.

Selectors with no available match, rejected/malformed RPC responses, or a remaining model mismatch fail the run without sending its task. A startup or admission stall exhausts the overall deadline with `timed_out`, also without sending the task. Queued controls wait for admission too. After parent-side selector resolution, the worker must use that canonical model: it does not substitute an MRU model or fall back during admission. Standalone `AgentManager` callers can also supply a unique exact bare model ID; ambiguous IDs must be provider-qualified.

`requestedModel` preserves launch intent in run records; `model` follows verified child state and actual assistant attribution. The manager and participant UI preserve that observed value; the launch label cannot overwrite it. If assistant attribution drifts after admission, Fabric terminates the child and reports both requested and observed models in the failure. This verifies Pi's local provider/model identity, not a remote provider's internal routing.

Existing workers are not retroactively changed by rebuilding or reloading the parent. Stop and respawn affected workers to apply model admission.

Pi workers with extensions enabled also inherit the parent session's `pi-multiprovider` `/switch-account` pin, when that extension is installed. Fabric forwards the pin as `PI_MULTIPROVIDER_SESSION_PINS`; the child rebinds it to its own session id. This is host state, not a model argument. Claude and Veda runners, and `extensions: false` children, do not receive it. A resolved request or parent-session account pin keeps one-shot placed tasks local with audit reason `inherited account pins require the local worker`, so the existing pin forwarding/rebinding contract is not silently dropped.

### Profile guards through custom Pi launchers

Native `cli.js` launchers keep Pi's resource discovery and trust behavior. When a
custom or shell launcher has no discoverable native SDK, Fabric still passes
`--no-extensions` to prevent automatic discovery of another Fabric generation.
For extension-enabled runs it also passes explicit `-e` paths for the selected
personal profile's non-Fabric extensions and installed package extensions.
The profile is `PI_CODING_AGENT_DIR`, or `~/.pi/agent`; relative settings paths
resolve from that profile directory. Fabric does not install missing packages or
replay project resources, and its pinned Fabric extension loads separately. An
installed npm package whose version does not satisfy the configured spec is
skipped with a warning, because Pi would otherwise reinstall it.
Explicitly disabled extensions and resident startup probes do not replay profile
hooks.

Include and exclude filters match each extension's path as listed, or as reached
through a selected directory, exactly as Pi matches them, even when that
directory is a symlink. Exclusions also match the symlink target's path, so an
exclusion written against the target holds too. Each file is then passed once:
as in Pi, its highest-ranked entry decides whether it loads, and an excluded
entry is not overridden by a lower-ranked entry for the same file. Top-level
settings outrank packages, and a top-level exclusion also wins when a package
lists the identical path (Pi would keep the package entry there). A top-level
inclusion of that identical path does not re-enable a package's exclusion,
matching Pi.

The worker log's `fabric_profile_extensions` event records extension basenames,
`loadedCount` (paths supplied to Pi), and `skippedCount`. Missing or invalid
entries are skipped independently with one counted `worker_warning` per entry;
these warnings also appear in the run receipt. Pi remains responsible for loading
the supplied extension modules.

The replay fails closed. If the profile's `settings.json` exists but cannot be
read or is not a JSON object, Fabric refuses to launch the task: the run fails
before the launcher starts, with an error naming the settings file and the
reason (never its contents), and the worker log records a
`fabric_profile_extensions_refused` event. A missing `settings.json` means no
profile configuration, so there is nothing to replay and the task launches.
Native `cli.js` launchers are unaffected.

### Choose the child's language

`agents.run`, `agents.spawn`, `agents.create`, and `agents.handoff` accept `kernel: "typescript" | "python" | "inherit"`. Omit it or use `"inherit"` to inherit the caller's `executor.kernel`; use a concrete value so a skill or model can choose its strongest language for the task. Workflow agents, `rlm.query`, and council members/synthesis forward the same option. This selects the **child's** Fabric language, not the language of the current `fabric_exec` program; that program still uses its configured kernel.

TypeScript caller example:

```ts
return agents.run({
  task: "Analyze the dataset and report a compact result.",
  runner: "pi-durable",
  kernel: "python",
});
```

Python caller example:

```python
return await agents.run({
    "task": "Inspect TypeScript API compatibility and report concrete findings.",
    "runner": "pi-durable",
    "kernel": "typescript",
})
```

Concrete kernels require a Pi runner (`pi-durable` or `pi`) with Fabric extensions enabled. Claude, Veda, and `extensions: false` reject concrete choices before launch; omitted/`inherit` keeps those runners native and their status has no Fabric kernel. Invalid kernel values reject without guessing. A supported run's handle, result, and status record expose the resolved `kernel`, never `inherit`. Explicit kernels and inherited Python load the Fabric extension/tool even when the parent is outside full-code mode.

Language and configured Python backend policy (`executor.pythonRuntime`, default `monty`) are frozen before launch and forwarded to workers, recursive children, alternate-cwd children, and resident handoffs. One-shot `agents.run`, `agents.spawn`, and `agents.handoff` have no public backend override. Monty is the sandboxed default and fails closed if its optional dependency is unavailable; it never falls back to CPython. CPython is an explicitly configured native escape hatch, trusted outside schema enforce; selecting Python does not promise the same isolation or library support across backends. See [execution kernels](kernels.md).

Persistent actors freeze their language and Python backend when created. `agents.create` and `agents.createActor` accept actor-only `pythonRuntime: "cpython" | "monty"`, constrained by configured `executor.pythonRuntime` (default `monty`). Monty policy refuses `cpython` with `FabricPythonRuntimePolicyError` (`FABRIC_PYTHON_RUNTIME_POLICY`); explicitly configured `cpython` permits either backend, including stricter sandboxed Monty. Omission inherits configured policy, and the resolved backend stays fixed across later policy changes, activation, and restore. `ask`/`tell` cannot switch either; recreate the actor to change language or backend. Do not mix languages in one persistent session. Global templates preserve omitted/`inherit` kernel selection and omitted Python backend until import into a new actor; explicit selections stay explicit. Public template saves check explicit backend selections, and import checks the importing caller's current policy before creating an actor. The global registry remains passive metadata: a stored CPython template stays readable under Monty policy, but importing it is refused. A trajectory handoff freezes the caller choice when scheduled and keeps the original session history unchanged.

```ts
const result = await agents.run({
  name: "security-review",
  task: "Review the current diff for concrete security defects. Do not edit files.",
  transport: "process",
  tools: ["read", "grep", "find", "ls"],
});
return result;
```

Create background handles explicitly:

```ts
const handle = await agents.spawn({
  task: "Map the persistence layer and identify its public entry points.",
  transport: "process",
});

// Continue with independent work here.

return await agents.wait({ id: handle.id });
```

Set `cwd` on `agents.run()` or `agents.spawn()` to choose a leaf or recursive Pi child's filesystem execution directory, including another repository or a non-Git directory. Absolute paths are accepted; relative paths resolve from the parent Fabric manager's cwd. Fabric canonicalizes the directory (including symlinks) before launch, and reports that effective path in the handle, status, participant snapshot, result, and log status. Invalid, missing, inaccessible, or non-directory paths fail without falling back to the parent. Workflow helpers, `council.run()`, and `rlm.query()` forward `cwd` and `worktree`. Persistent actor definitions and trajectory handoff still do not accept `cwd`. Omission inherits the immediate caller’s cwd; descendants resolve relative paths from that effective directory, not the original project root. Project/mesh lineage, recursion depth/budget, and the caller’s resolved kernel/backend remain unchanged.

For Pi children, selecting `cwd` neither grants nor requires project trust. Fabric adds no trust gate and passes neither `--approve` nor `--no-approve`; Pi loads `AGENTS.override.md`, `AGENTS.md`, and `CLAUDE.md` under its normal context rules, while protected project resources remain governed by Pi's saved decisions and `defaultProjectTrust`. Each runner keeps its native startup behavior. A generated worktree is evaluated at its own canonical path.

Extension-enabled Pi children inherit the parent’s full-code mode, including ordinary non-recursive leaves. They retain `fabric_exec` as the outer tool, and their optional `tools` allowlist also constrains nested Pi and captured-tool calls. `extensions: false` explicitly opts out; Claude/Veda and parents outside full-code mode keep their existing tool surfaces. Recursive children additionally receive only the delegated `agent` risk. An inherited optional-tool allowlist is intersected with requested/default descendant tools before launch (including durable transfer); malformed inherited allowlists fail closed. Selecting another cwd cannot restore filtered tools. This is not filesystem isolation: enabled tools, trusted extensions, and native execution retain their normal host privileges. A launch-policy change requires `/reload` and newly launched children; it does not hot-swap an already running worker’s tools.

### Durable participant residency

`agents.spawn()` and `agents.create()` accept `residency: "session" | "durable"`. The default is `session`. It keeps the usual lifecycle: the current Pi host owns the participant and stops or suspends it when the host shuts down. The model chooses `durable` during execution. Users do not configure it as a setting.

A session actor is suspended, not stopped, when its Main reloads or exits. If the Main stays gone past the restart grace (120 s, with proof that its process died), a peer Main or its resident host retires the actor in its registry: it is `stopped` with `stopReason: "host-exit"` and a `sessionOrphan` marker. When the same session starts again (`pi --session <id>`, a herdr relaunch, or a resume), Fabric restarts every such actor in that session. Each keeps its id, instructions, filters, topics and mailbox. It resumes from the session's saved mesh cursor, so a long downtime replays only the last few minutes. Fabric never restarts a stopped actor whose `stopReason` is `explicit` (`agents.stop` or `agents.remove`) or `directive` (the actor stopped itself). It also never restarts an older stopped row that has no reason or root-gone marker. The owning Main removes a stopped actor of its own with `agents.remove({ id })` (smarty-dev#9241).

#### Stopping an actor that still has queued work (smarty-dev#16416)

`agents.stop` never drops an actor's work silently. When the actor's queue, parked list, overflow, pending `agent_settled` interval windows or dead-letter file hold anything, the stop is refused before any effect with `FabricActorQueuedWorkError` (`code: "FABRIC_ACTOR_QUEUED_WORK"`). Its message and `counts` name `queued`, `parked`, `overflow`, `deadLetter`, `inFlight` and `settled`. Wait until the actor is idle, or pass `dropQueued: true`. An idle actor with an empty queue stops exactly as before. An activation in flight never refuses a stop: stopping a busy actor is the normal operator action, and the run is stopped as always. Its item is not dropped silently either. When it has no caller (a mesh event, host event, `tell` or `followUp`), the stop first archives it, as below, and the result carries `stoppedQueue` with `counts.inFlight`. A caller's `ask` in flight is rejected by the run's abort, as before, and is not archived (pi-fabric#1572 round 4). The refusal applies to the explicit operator stops only: the `agents.stop` API and tool (for a local actor, a resident-owned durable actor, or a remote owner reached through the control plane), `/fabric stop` and `fabric-actors stop`. Internal stops are never refused and behave as they always did: the stop inside a removal, a session reset, a Main close and a host shutdown. A persistent Main close or host shutdown does not stop its actors at all: their queue checkpoint stays on disk and the next owner runs it again. A non-persistent manager (a non-Main identity, an untrusted project or a mesh-disabled session) keeps no queue on disk; its close stops each actor, rejects waiting asks and records each callerless item as dropped, as before (pi-fabric#1572).

`agents.stop({ id, dropQueued: true })` stops anyway and archives the work. It moves the item of the activation in flight (a caller's `ask` included), the queue, overflow, parked list, pending settled windows and dead-letter file into one file, `<actor dir>/stopped-queues/<stamp>-<sha256-12>.jsonl`. The archive is written durably before anything changes: if the write fails, the stop throws and the actor keeps running with its work. Next to it, `stopped-queues/moved-to.jsonl` gets the stop record (archive path, sha256, actor name, root and project). Nothing is deleted. The first line is a header with the counts; each further line holds one queue record (the same record the queue checkpoint saves) or one dead-letter entry. The stop result carries `stoppedQueue: { archive, sha256, counts }`, and the actor's message log gets a `MOVED-TO <path>` line followed by the sha256. A caller still waiting on an `ask` is rejected as before; its item is archived and marked `caller: true`. A remote stop through the control plane passes the opt-in to the owner; its acknowledgement carries no archive path, so read it from the actor's message log. The preliminary stop inside `agents.remove` archives only when the removal passes `dropQueued: true` (below).

To restore archived work, create the replacement actor, then call `agents.requeueArchived({ id, archive })`. It feeds each archived item to that live actor through its normal callerless arrival path, so the actor's current activation filter and dedupe key apply, once per item. No authority of the caller is added: an item keeps only the sender, verification and principal its stop archived. Every item id offered is recorded per archive, in `<stamp>-<sha256-12>.requeued.jsonl` next to it, so each archived item is requeued once: calling it again, or for another actor, adds nothing. An item that was in flight when the actor stopped is requeued like a queued one; it runs again, as a resumed item does after a restart. The result reports `requeued`, `filtered`, `superseded`, `alreadyRequeued`, `skipped` (a rejected caller's ask, an item whose payload could not be archived, or a source other than a mesh event, host event or direct message) and `notQueued`. An actor that cannot take an item takes nothing more: that item and every later one come back in `notQueued`. Each gets a `notQueued` ledger line with its reason. That line does not count as requeued, so a later call offers the item again and the archive still blocks a plain remove (pi-fabric#1572 rounds 7 and 8). This happens when the queue and overflow are full and the item cannot spill to the dead-letter file (below). The actor's queue is checkpointed durably before the ledger lines are written, so a crash can only offer an item twice, never record one that was not queued. A rejected caller's ask is recorded as `skipped`. Resident-owned actors route the call to their resident host.

The archive must be one a stop recorded. The file's own name proves nothing, since anyone can compute a sha256. While the stopped actor exists, it must be known to the same owner, the file must sit in its `stopped-queues/` directory, and its message log must hold the `MOVED-TO` record its stop wrote for exactly this path and the full sha256 of the file's bytes. Once a removal moved the archive (below), the path the stop returned still works: the archive is looked up in the newest `<actorId>.recoverable-<stamp>/stopped-queues/` of the target's root. It is fed only to a successor with the predecessor's name, root and project, and only when the stop record carried with it in `moved-to.jsonl` names this file and its sha256. Any other file, including an edited, copied or forged archive, is refused before anything is queued.

Requeued items are appended in their archived order behind the work already queued. They never replace newer queued work: an archived mesh event whose coalesce key matches a newer queued event does not replace it. The newer event keeps its place and payload, and the archived one counts as `superseded`. Past the queue and overflow, a requeued mesh event spills to the dead-letter file as a protected entry, which trimming never drops. Spills are accepted only while the file stays within 90% of both its bounds (9,000 entries and 45 MiB). Ordinary routed events therefore keep 10% of the file as headroom, and a spill that would cross that line comes back in `notQueued`. Protected entries can still crowd out ordinary dead letters: when the file passes a bound, ordinary entries are dropped, oldest first, and the owner gets a drop alarm (below). An archived item from a coalesced activation keeps its `coalesced` history, its older-omission summary and its original mesh acceptance facts, queued or spilled. Its records are then judged one by one by the activation filter and dedupe key when it runs, not by its primary event alone.

`agents.remove` never deletes this recoverable work (smarty-dev#16444), nor the live work of a running actor (pi-fabric#1572 round 5). While the actor has a stop archive in `stopped-queues/` with an item its ledger does not record as `requeued`, `superseded` or `skipped` (a `filtered` item, or one a full actor did not take, still counts), dead letters that `setActivationFilter` holds, queued, parked or overflow items, a callerless item in flight or a pending settled window, removal is refused before any effect with `FabricActorQueuedWorkError` (`operation: "remove"`, counts `archived`, `heldDeadLetter`, `queued`, `parked`, `overflow`, `inFlight` and `settled`). A caller's ask in flight does not refuse it: its caller hears the run's abort. Every removal entry point judges this first: `agents.remove`, `/fabric remove`, a resident's `removeActor` and `fabric-actors remove`, whose preliminary stop runs only after the check passes. With `agents.remove({ id, dropQueued: true })` (`/fabric remove <id> --drop-queued`, `fabric-actors remove --drop-queued`), the removal's stop first archives the actor's in-flight item, queue, overflow, parked list, settled windows and dead-letter file into `stopped-queues/` as above, durably and with its `MOVED-TO` record, before anything is emptied. Just before the actor tree is deleted, `stopped-queues/` and `dead-letter.jsonl` move to `<meshRoot>/session-archive/<rootId>/<actorId>.recoverable-<stamp>/`. If that move fails, the tree is kept and the removal stays pending. Once the whole actor tree is archived on removal (pi-fabric#1568), these files travel inside it. Creating an actor with the name of a stopped actor replaces it the same way: the predecessor's archives and held dead letters are kept with its removed tree, and the create is not refused. So the documented restore works with the same name: stop with `dropQueued: true`, create the actor again under its name, then call `agents.requeueArchived({ id: <new actor>, archive: <path the stop returned> })`. A removal accepted before this refusal existed finishes as it was accepted. A resident-owned actor's removal forwards `dropQueued` to its resident host. A client sends `dropQueued` only to a resident host that publishes support for it (`queuedWork: 1` in its owner record); an older host would ignore the field, so the request is refused before dispatch until the resident is handed over to the current release.

A callerless delivery with an explicit stable replay ID, delivery ID or coalesce key that ends before inference is re-queued for that same actor once. If the retry also ends before inference, Fabric emits one addressed `ops.owner` event of kind `actor.run.unstarted` naming the actor, delivery ID and both run IDs, then consumes the item; a run that started inference is not re-driven. Removal never re-drives. Terminal run status records `stopIntent` with the reason, request time, caller `{ kind, id }` and path (including `agents.stop`, `actors.stop`, `actors.remove`, `session-reset` and `residency-teardown`); legacy status without caller provenance remains readable. When automatic manager close records a stop intent, its reason is `"teardown"`, not `"explicit"`: it stops the worker, not the activation. Recovery still waits for the old worker to be gone. It delivers a saved answer or reuses a completed result if available; otherwise the restored activation can run again. An eligible interrupted activation can run again after restart even if inference began, so its external effects can repeat. The one-time unstarted retry does not guarantee exactly-once execution across restarts.

```ts
const audit = await agents.spawn({
  name: "integration-audit",
  task: "Run the integration audit and report concrete failures.",
  residency: "durable",
  tools: ["read", "grep", "find", "ls", "bash"],
});

const supervisor = await agents.create({
  name: "migration-supervisor",
  residency: "durable",
  instructions: "Process migration messages until verification succeeds.",
  topics: ["team.migration"],
  delivery: "followUp",
  triggerTurn: true,
});

await agents.tell({ id: supervisor.id, message: "Own the remaining migration." });
return { audit, supervisor };
```

##### Stopping a durable resident whose wake is refused

If a dead resident reports `RESIDENT_WAKE_CONFIG_MISMATCH`, do not repair its config or wake it just to stop its actors: startup can run its retained queues first. The owning project's lead can use the local CLI on the owner machine, under the OS account that owns the mesh. This stops **all** durable actors for the selected root, in both actor registries; it does not stop other roots or session-residency actors. It requires Linux `flock`/`setpriv`, a file mesh, and the resident's established kernel fence.

```sh
fabric-actors stop-offline --mesh-root <mesh-directory> \
  --resident <residency-directory-or-hex-prefix> --confirm-dead-root <exact-root-id> \
  --drop-queued --main-stopped --evidence-file <local-attestation.txt>
```

`--main-stopped` is your attestation that you verified the original Main is down, not a liveness override. Record the session and process checks in the evidence file. The command refuses a live or uncertain holder, a held fence, unreadable records, and unresolved custody it cannot safely archive. For a live resident use the normal `agents.stop({ id, dropQueued: true })`. There is no dry run or per-actor option on the offline command.

The CLI never starts a resident or runs an activation. It writes and verifies the ordinary `stopped-queues/*.jsonl` archives and `moved-to.jsonl` records before emptying the queue checkpoints. Older checkpoints combined queued, parked and overflow work without placement labels; all their items are kept and counted as `queued`. It marks the actors explicitly stopped and withdraws their retained wake routes without rewriting `config.json`, the retained config snapshot or the mesh event log. The final JSON receipt under the residency reports `live: 0` from registry readback, `archived` (the number of records moved in this operation) and each archive's path and hash. Only an explicit later `agents.requeueArchived` feeds these archives to a replacement actor.

If the command reports an incomplete stop, keep the resident down and inspect `offline-stop-pending.json` and the listed archives. The marker blocks startup in releases that support offline stop; do not remove it, repair the wake mismatch, or start an older release to bypass it. This command does not automatically resume a partial stop.

A Main session's actors keep a mesh cursor in the session's actor directory. After `/reload` or a restart of that session, they receive the topic events that were published while no runtime was reading them. A longer downtime replays only its last 10 minutes, and a new session starts at the current end of the log.

A local Main with `mesh.enabled` has a work inbox (smarty-dev#754): `fleet.*` events whose `to` is its session id or name, and that no steer or follow-up delivered. Main receives them as one `<fabric-inbox>` message at turn start and when a completed run settles. An alias-addressed event younger than 60 s waits, so its steer arrives first. Exact-session events bypass that grace on idle wake, new-run start and completed settle; active-turn boundaries still leave time for their native steer. Confirmed steer/follow-up and consumed inbox receipts are indexed from the whole session history and cached per recipient across reloads. Delivery IDs take precedence over message IDs, then work keys, then ref-only fallback: distinct deliveries sharing a ref or key are not collapsed. The persisted cache is age-pruned at the inbox horizon and capped at 1,024 hashes, evicting oldest receipts first; its serialized cursor, receipts, timestamps and pending metadata target at most 75% of `mesh.maxEventBytes`. Canonical session history still suppresses receipts evicted by the capacity cap; the cache is not an unbounded lifetime ledger after history deletion. Cursor/pending recovery is independent of receipt eviction. Queued native messages are not receipts. An inbox message that enters a turn acknowledges its event IDs in the cursor state (smarty-dev#8962): they are never injected again, whether or not the session file confirms the message, and a fully acknowledged batch moves the cursor at once. A high-water sequence that is never lowered (a save merges the stored one) and up to 256 out-of-order acknowledged IDs stop a reload, a re-scan from an older cursor or a stale writer from injecting them again. The model also sees each inbox event once: the request-time `context` hook keeps the first copy of an event ID and cuts every later copy from the request, including copies Pi queued before the acknowledgement. A mixed batch keeps its new events. An acknowledged event whose first copy compaction summarized away is cut from every copy. The session file keeps every message. Addressed shadows older than 2 h are expired on the first drain, including saved pending batches and pending events the live log no longer returns, and counted in one passive `pi-fabric-inbox-summary` line without starting a model turn. `PI_FABRIC_INBOX_HORIZON_MS` configures the horizon in positive milliseconds; blank, invalid, zero or negative values use the 2 h default. Expiry changes only injection: the events remain available through `mesh.read`. On a Pi that queues a triggered message behind a live prompt preflight and reports that preflight with `ctx.isPromptPending()` (it sets `pi.hostCapabilities.triggeredMessageQueuesBehindPreflight`, Smarty-Pants-Inc/pi#74, and `promptPendingVisible`, Smarty-Pants-Inc/pi#76), an idle Main also reads the inbox when the mesh log changes and starts a turn for it (smarty-dev#1595, #4313). It does not poll: a non-persistent watch on the mesh root plus one timer for the exact next known deadline (steer grace, wake cooldown, or the bounded retry after a mesh lock timeout). An event addressed to the Main's exact session id wakes an idle Main at once, without the 60 s grace or the cooldown, and admits the earlier inbox events with it in order. An event addressed by session name keeps the 60 s grace, and events for other recipients never delay inbox work. The trade-off is at-least-once delivery: a steer that lands after the shadow was injected can repeat the work, though a confirmed receipt still suppresses the shadow. Because each wake is a model turn, an idle Main otherwise wakes at most once per 5 minutes (`PI_FABRIC_INBOX_WAKE_COOLDOWN_MS`); an event of kind `p0` or `steer` wakes it at once. If the filesystem watch fails, Fabric reports it in observation health, and idle wakes then wait for turn boundaries and known deadlines. Each idle wake publishes one `fabric.inbox.wake` event (kind `idle-wake`, data `{count, reason, ids}`), so wakes can be counted from the mesh log. After a run that the user cancelled, the idle wake stays off until the next turn starts. A provider error does not disarm future addressed work. While a prompt is in its preflight, the wake sends nothing: that prompt's turn start takes the batch. On an older Pi the idle wake is off: a wake could start a run while a prompt is still in its preflight, and that prompt would fail.

A busy Main reads its follow-up queue only when its run would stop, so inbox messages are sent as steers, which Pi reads after every turn: work addressed to a Main in one long tool-driven run is in its next request, not at the run's end. Pi's default one-at-a-time steering mode takes one inbox message per turn, and, on a host with turn provenance, one message holds one sender's events. A steer lost without an abort (`clear_queue`, the editor's dequeue) is sent again after two turn boundaries without evidence that it is still queued; the receipt stays the transcript copy, so a repeat is suppressed. The 2 h expiry counts from when the Main began reading (at start, or after more than 2 h without a read): work that arrived while the Main kept reading is kept, even when it waited longer behind other work, and a pending batch expires 2 h after its offer.

The first durable request starts one hidden resident host for the current root when needed. Every durable actor create/import and one-shot spawn uses its authoritative fenced request path, including the first actor in an empty registry. It publishes the owner in the standard participant directory. Fabric routes `steer`, `followUp`, `tell`, blocking `ask`, and `stop` through the acknowledged mesh control plane. The process uses the captured agent, mesh, timeout, recursion, and cost-ceiling configuration. It also uses the runner, model, and tool capabilities that the originating call explicitly authorized. Users do not configure a daemon profile or workflow policy.

The original TUI can shut down after the transfer. Durable agents continue until they reach a terminal status. A resumed copy of the same root can call `agents.status`, `agents.wait`, `agents.log`, and `agents.cleanup`. The mesh stores terminal notifications and active actor deliveries until Main resumes. Durable actors keep their registry definition, mailbox history, runner session, mesh subscriptions, and replay cursor. Main relays session-bound host events while it is available. The cross-process relay can omit oversized raw image blocks. The relay keeps their redacted media descriptors.

A durable actor has one resident execution owner. Other trusted sessions in the project can call `ask`, `tell`, `steer`, `followUp`, and `stop`; Fabric routes each call to that owner. Direct messages carry the caller's model and thinking binding. Actor status, mailbox history, logs, and definition export are shared project views. Only the owner can clear the mailbox or change tools, events, instructions, delivery policy, and project defaults. Fabric sends durable actor removal to the resident owner. The hidden host exits after a short idle grace when it owns no live durable actor or running durable agent. Durable residency requires a trusted project and `mesh.enabled`. Schema enforce mode does not support it.

Recursive cwd also works with durable `agents.spawn()`: the caller resolves explicit relative cwd before ownership transfer, and persisted handles retain effective cwd, kernel, and recursion metadata for later status/log reads. Startup retries reuse the original launch (including effective worktree cwd and capability flags); they do not resolve the target again. Resident-host recovery does not replay an interrupted spawn: its outcome is reported as indeterminate to avoid duplicate execution. This is not migration of a running session to a new cwd; existing workers must finish or be replaced by a new launch.

#### Resident startup fencing and legacy drain

Explicit resident starts acquire the same immutable-inode process-shared `flock` on every supported POSIX platform before constructing managers or admitting execution. Linux also requires `setpriv --pdeathsig KILL` for the lock helper. Missing/broken lock tooling fails closed; there is no PID-file/unlink fallback. Automated recovery remains Linux-only. Windows durable residency remains unsupported.

On POSIX, `host-fence.json` binds the established protocol to the exact device/inode of `host.lock`. The host never unlinks that kernel-fence inode, including on clean close. Corruption of PID diagnostics does not defeat an established kernel fence or block recovery after its holder exits. An empty/torn record, an unproven existing inode (even one naming a dead PID), or a replaced inode is instead refused before initialization, with a startup diagnostic directing the operator to verify a drain. A dead PID alone cannot exclude a legacy reclaimer already committed to inode replacement. The provenance record is not evidence that legacy processes were drained, and it must not be fabricated to bypass this refusal.

**Rollout and rollback remain coordinated operations:** prevent legacy-capable launchers/starters from entering, record the identities of the launchers/hosts/Pi groups being drained, confirm their exit with bounded owned termination, and retain before/after process and residency-root scans. Only after those checks establish no old owner or pending reclaimer may an operator remove the legacy/uncertain startup records (and obsolete provenance, if an inode was replaced) to allow a fresh claim. Do not remove live or unknown records, and do not downgrade into an established root alongside a newer host. This change does not claim that such a fleet drain has run.

A failed/timed-out start or client close keeps its owned launcher handle until termination is confirmed. Launcher stop waits up to two seconds for TERM, then escalates and verifies exit for up to two more seconds. Ordinary process workers instead have seven seconds to finish their existing five-second execution-child cleanup before outer escalation. Linux retains birth identities for observed descendants and their separately detached execution groups before stopping a custodian; exit/liveness includes all retained groups, not just the worker or launcher. Each signal revalidates an owned birth anchor; recycled or unknown groups fail closed. The real worker acknowledges its parent's cleanup custody before spawning execution, and reports native execution close over that same private IPC channel. Windows retains only its legacy native-worker stop contract, with destructive SIGTERM and no execution-tree custody IPC. Other POSIX platforms retain observed descendant groups through `ps` but never use unknown births to signal those groups or escalate their custodian before its drain completes. Unconfirmed cleanup stays an error. Failed verification retains custody for retry/close and remains an error.

Explicit Windows host starts retain the legacy atomic exclusive-create (`"wx"`) claim on `host.lock`; neither the host claim nor its establishment path spawns `flock`. Clean close removes only the token-owned claim, after closing its descriptor. Existing empty, torn, or stale claims are never automatically unlinked: a verified drain is required. This compatibility path is not an OS-backed execution-tree fence and does not enable durable Windows residency or automatic crash recovery.

Normal terminal process-worker publication is followed by a bounded natural-exit observation before destructive stop, so a final native-session flush is not interrupted. Successful settlement and admission release still require confirmed execution exit; a terminal failure with retained custody does not prove exit or authorize collection.

Readiness transfers custody only when the published per-attempt launch token matches this client's launcher. If a competing host wins, the client leaves that winner untouched but joins/stops its own losing attempt before returning success. A successfully ready owned durable host is not terminated by client close. POSIX CI without lock tooling uses an explicit **test-only, in-process** lock adapter for isolated request/commit harnesses; this does not enable native Windows durable residency or replace the product kernel fence.

#### Cancellation and uncertain durable outcomes

Resident mutations race cancellation on one immutable decision record. If abandonment wins before commitment, the host cannot create the requested actor/run/worker or perform cleanup later. Cleanup joins a running worker without foregrounding it or consuming its completion; these effects happen only after commitment. Caller cancellation is forwarded through the public provider, registry, executor and resident exchange, including offline cleanup.

If commitment wins, cancellation, an executor deadline, publication failure or host loss cannot prove rejection. The caller receives `ResidentOutcomeUnknownError` (including its name in public error text), with request/entity/owner IDs when known and **do not retry or reassign** guidance. The outer registry/QuickJS cancellation gates preserve all resident receipts, even if the guest cannot resume or leaves host calls unawaited. Reconcile via `agents.status` / `agents.actorStatus`, `agents.list` / `agents.actors`, and `agents.stop` with the known ID once registered. There is no local create/cede/compensating-remove/reclaim recovery for durable creation. New clients refuse mutation dispatch to live owners without `requestFence: 1`; restart/upgrade old owners at their safe boundary.

**Bounded request retention (P3):** upgraded resident hosts advertise `requestExpiry: 1`. Clients then use rollback-safe format-3 command envelopes with an immutable timestamp generation in the request ID. The host's existing request poll scans decisions, responses and consumption acknowledgements in 5 ms streaming slices, with a new scan every minute. Only terminal, explicitly acknowledged entries older than **24 hours** (including the acknowledgement age), without queued/processing requests or live/pending entity references, are collected. Cancellation that wins abandonment is a terminal acknowledgement; a committed but unacknowledged late response remains retained.

Actor `stopped` closes admission; it is **not worker-exit proof**. The host retains the creation commitment and its immutable actor/owner reconciliation IDs while the original activation drains or any owned writer remains live/unresolved. Collection of a stopped registry row requires the owning host's full writer/drain snapshot, including actor IDs on agent runs and checked process-exit/run-tree evidence. Unknown or incomplete recovered-worker evidence fails closed; it never authorizes deleting a commitment.

Before unlinking any eligible fence, the host durably advances a constant-size, monotonic `request-expiry.json` watermark. Dispatch and the first-mutation fence reject an expired generation with `ResidentRequestExpiredError` / `RESIDENT_REQUEST_EXPIRED`, even if a replay changes `createdAt`; the mutation fence rechecks after its hard-link CAS to close a collector race. An expired result is **not permission to rerun/reassign**: reconcile the original entity. Previous hosts reject format 3 before dispatch, so rollback cannot replay a collected request. Legacy format-1/2 requests keep their immutable fences indefinitely; compatibility with older fenced owners does not silently make their requests collectable.

The existing residency health/error note reads the sampled `request-retention.json`: retained count/bytes, unknown count, legacy count and collector errors. Unreadable/unsafe entries, unacknowledged outcomes, live references and orphan temporaries are kept and reported, never deleted to recover space. This is deliberately not a hard disk quota: unresolved/legacy debt needs operator reconciliation. Never delete or roll back the expiry watermark. Linux/local-filesystem checks do not establish Windows or network-filesystem guarantees.

For deterministic native-process regression proof only, the resident host accepts `PI_FABRIC_TEST_RESIDENT_DELAY_STAGE=before_commit|after_commit` plus `PI_FABRIC_TEST_RESIDENT_DELAY_MS` (integer 1–10000). Both are off by default; absent/invalid values do nothing, and no startup/idle work is delayed. The first stage pauses a picked-up request before preparation/commit; the second pauses a successful committed request before response publication. Use an isolated HOME/agent/mesh under a private temporary directory, and leave these variables unset in production. They change timing only, never the winning fence decision.

### Trajectory-preserving handoff

A handoff delegates work from Pi to Pi through a real fork of the caller's active session branch. It blocks while the delegated work runs. The worker receives more than a task string. One complete `fabric_exec` invocation forms the atomic frontier unit. An explicit `agents.handoff()` call records a deferred request in the guest. It does not create a child or stop the program at that line. Later sequential and parallel calls continue as usual.

Pi finalizes the native outer `fabric_exec` tool result after the complete Fabric program returns. At the `message_end` boundary, Fabric forks through the original assistant entry that contains the native `fabric_exec` call. It appends the exact finalized native `toolResult` to the child branch. Fabric then starts the selected executor in the same workspace and waits before Pi performs another Main inference. The child sees the outer call and frontier result exactly as finalized before handoff replacement. This context includes the Fabric source, output, and persisted trace. Fabric does not rewrite nested calls as synthetic assistant turns. It materializes an in-memory source in the same native Pi session format.

Fabric sets no special count or size limit for handoffs. The normal `fabric_exec` output and trace projection limits apply before the boundary. Handoff fails closed when Fabric cannot identify the active outer turn or when that turn belongs to an incomplete parallel top-level tool batch.

```ts
await pi.edit({
  path: "src/guard.ts",
  edits: [{ oldText: "return false;", newText: "return true;" }],
});
await agents.handoff({
  model: "anthropic/claude-haiku-4-5",
  task: "Continue from this completed Fabric invocation.",
  when: ({ count }) => count("pi.edit") >= 1,
});
await pi.bash({ command: "pnpm test guard" });
return "Frontier Fabric invocation completed";
```

`when` is an optional pure synchronous predicate that runs inside the Fabric guest. It receives immutable `{ calls, count(ref?) }` facts for each successful resolved bridge call that finished earlier in the same `fabric_exec` program. These calls include `pi.*`, `extensions.*`, `mcp.*`, external providers, and computed `tools.call()` refs. `count()` counts all calls. `count("pi.edit")` counts one ref. `count(["pi.edit", "schema.commit"])` counts a set. Fabric records each generic call under its resolved target. Fabric excludes failed calls. A false predicate does not start a child and reports a clear failure. The function never crosses the host bridge. Omit `when` to schedule unconditionally.

In the guest, `agents.handoff()` resolves to `{ scheduled: true, status: "deferred", boundary: "fabric_exec_end" }`. Code later in the same Fabric invocation cannot consume the child output. At the outer boundary, Fabric replaces Main's tool result with the compact completion `{ handedOff, completed, status, agent, implementation, error? }`. The `model` field is required. The target runner is Pi. The `worktree` field is unavailable because the implementation must remain visible in the caller's workspace. You can also set `task`, `name`, `kernel`, `transport`, `thinking`, `tools`, `timeoutMs`, `extensions`, `recursive`, `schema`, and `compact`. Fabric does not switch or rewrite the history of the source session.

After an explicit handoff settles, Fabric queues one visible `pi-fabric-handoff-complete` custom message as a follow-up and wakes Main. The TUI shows the executor name, model, status, and a bounded conclusion. Main summarizes the outcome and reported checks, preserving links and other concrete identifiers without redoing the delegated work. Failed, stopped, and timed-out handoffs (including launch errors) instead prompt Main to explain what happened and propose a next step without retrying or taking over unprompted. Internal continuation instructions are included in model context but omitted by the message renderer. Prewalk keeps its existing verification continuation.

**Executor-local failure continuation.** If a running trajectory executor encounters a failed nested handoff (including a launch or depth-limit error), Fabric queues one hidden `pi-fabric-handoff-continuation` follow-up in that same executor. It tells the executor what failed and to finish its original assignment directly in the existing workspace, preserving completed work and running verification without stopping at a handoff-failed report. It must not retry the handoff, spawn a replacement executor, or raise limits. Fabric cancels any local Prewalk arm so the next write cannot delegate again. The failed boundary remains failed; this is not a retry or a claim that the work succeeded.

This fallback is available once per executor run, with a persisted receipt that survives reload and worker recovery. Main, ordinary children, and actors keep their existing completion policy. Explicit stops, cancelled callers, timeouts, and token-limit termination do not trigger the fallback; the executor's original deadline, permissions, and token accounting remain in force. A blocked executor reports its blocker honestly. Fabric does not classify free-form final answers as failures or relaunch an agent merely because its answer contains failure text.

**Trajectory compaction.** Set `compact` to give the executor a compacted transcript in place of the full raw branch. A value of `true` applies the default summary. Use `{ instructions?, preserve? }` to add compaction instructions of up to 8K characters and as many as 16 explicit preserve facts of up to 2K characters each. These limits match `compact.request`. Fabric budgets the complete inherited context, including the finalized outer `fabric_exec` result and any thinking-transfer digest, before appending the compaction marker. The executor sees the projected summary plus a bounded, tool-pair-safe raw tail; an oversized outer call/result pair is summarized together to avoid leaving an orphan result. When available, the destination model window and its Pi compaction settings apply, including trusted project/model overrides. Source-model usage is not treated as destination calibration. Without model metadata, the raw tail is still bounded (20K estimated tokens by default). The append-only child file retains the full raw trajectory. Fabric records the successful outcome under `compaction` in the child's `pi-fabric-handoff` custom entry, including sections, tokens, and cut point. If requested compaction cannot produce a valid result, the handoff fails; the unbounded fork is never silently launched. Omit `compact` to keep the fork verbatim.

### Context-inheriting spawn

`agents.run()` and `agents.spawn()` accept `seed: "task" | "branch" | "snippet"` for Pi children. The default `"task"` keeps the historical behavior: the child receives the task alone. Other runners fail before launch when `seed` is not `"task"`.

`seed: "branch"` starts the child from a copy of the caller's current session branch, with the task appended as a new user turn. Unlike `agents.handoff()`, it never blocks Main or waits for the `fabric_exec` boundary; the caller keeps running and can `wait` later. The copy ends at the caller's last completed turn: Fabric drops the in-flight assistant turn that holds the outer `fabric_exec` call (the newest assistant entry after the latest user message with an unresolved tool call), so the child never sees a dangling tool call. Fabric materializes the copy with the same session machinery as handoff, applies thinking transfer when the child model's reasoning channel differs, and records a `pi-fabric-fork` custom entry with `boundary: "last_completed_turn"`. The seed works with `worktree: true`. Durable `agents.spawn()` refuses `seed: "branch"` because the resident host accepts no session seeds; use `"snippet"` there.

`seed: "snippet"` prefixes the task with the last `seedMessages` user and assistant messages (1 to 50, default 12) inside an `<inherited-conversation>` block. Only text survives: tool calls, tool results, thinking, and images are dropped, and each message is truncated to 4,000 characters. The cut is deterministic and works with durable residency.

A supervised fork pairs a mailbox actor with a branch-seeded worker. The worker inherits the conversation; the supervisor reviews each result:

```ts
const supervisor = await agents.create({
  name: "fork-supervisor",
  instructions: "Review a worker result. Reply APPROVE or a concrete correction.",
});
let task = "Implement the plan we just agreed on.";
for (let round = 0; round < 3; round++) {
  const worker = await agents.run({ task, seed: "branch", worktree: true });
  const verdict = await agents.ask({ id: supervisor.id, message: worker.text, data: worker.worktreeResult });
  if (verdict.text?.includes("APPROVE")) return worker;
  task = `Revise the previous attempt in a fresh fork: ${verdict.text}`;
}
return "Supervisor did not approve after 3 rounds";
```

### Automatic Fabric-boundary prewalk

`/fabric prewalk` adapts Can Bölük's [Prewalk research](https://stencil.so/blog/prewalk) for Fabric. OMP changes models inside one live agent loop at the first edit or write that a todo gates. Fabric uses a coarser atomic boundary. The first successful monitored mutation marks the current outer `fabric_exec`. All remaining nested calls settle before prewalk continues. This behavior preserves programmable sequential and parallel Fabric semantics.

```text
/fabric prewalk
/fabric prewalk Implement the token guard and run its tests
/fabric prewalk --status
/fabric prewalk --off
/fabric prewalk --disable
/fabric prewalk --enable
```

When you supply a task, Fabric arms prewalk and immediately submits the task to Main. Without a task, it captures the next user input. Select the executor in `/fabric settings` under **Prewalk**. **Always re-arm** uses `prewalk.model` to arm prewalk automatically at each Main session start without interaction. It also arms prewalk after each completed handoff. Child agents and actors do not auto-arm from inherited settings, so trajectory executors finish their assigned work without handing it off again on their first write. Explicit arming remains available. `/fabric prewalk --off` cancels only the current session arm. `/fabric prewalk --disable` persists the master switch to the project config when trusted (global config otherwise), cancels any live arm, and keeps prewalk inert after restart; `--enable` reverses it.

Host extensions that must serialize work after prewalk can use the acknowledged protocol exported from `pi-fabric/protocol`. Emit `FABRIC_PREWALK_REQUEST_EVENT` with `{ version: 1, context, claim, respond }`. Fabric calls `claim()` synchronously; the first claimant owns the request. It calls `respond({ ok: true })` only after prewalk is armed, or `respond({ ok: false, error })` after cancellation or failure. A request that is not claimed means no compatible Fabric runtime is installed. The protocol intentionally arms without submitting a task, so the caller can deliver its next queued row only after the acknowledgment.

The default value of `prewalk.mode` is `"in-place"`:

1. The arm owes a recorded plan before any handoff. With `prewalk.requirePlan` (default on), a mutation boundary reached without one is withheld: Fabric delivers a hidden plan checkpoint to Main that asks for `prewalk.plan({ outcome, steps, verification, risks })` inside `fabric_exec`. That recorded plan is the readiness signal: Fabric snapshots it at claim time and delivers it in the hidden continuation (in-place) or the executor task (trajectory), so the executor receives it even if the action result is discarded or the outer output is truncated. Main keeps working on the frontier model, nothing is selected or switched, and the arm stays armed.
2. Fabric detects the next successful `pi.edit`, `pi.write`, or `schema.commit`, then lets the full outer program settle. An audited mutation also consumes the shell-write drift window, so those edits cannot re-fire as `fs.drift` on a later read-only shell boundary. A successful `pi.bash` or `pi.powershell` can also trigger detection when no audited mutation occurred. In that case, a stat-baseline diff of the work tree identifies shell writes such as heredocs, `sed -i`, and formatter binaries as a filesystem trigger (`fs.drift`). Set `prewalk.detectShellWrites` to `false` to disable this behavior.
3. At the finalized outer result boundary, Fabric selects `prewalk.model` on Main.
4. Fabric sends one hidden continuation as a passive context message. It tells Main to continue the current task, complete the remaining implementation, check related call sites, and run verification. That single message carries the captured task text, the recorded plan when one exists, and, when the reasoning channel is not replayable, a bounded advisory digest of the frontier model's deliberation. Fabric also keeps it as the claim's canonical payload, and the request-context hook injects it into any request that would otherwise run without it.
5. The boundary does not terminate the outer tool. The same Main session keeps running on the executor model and its next request follows naturally, carrying the continuation exactly once. Claiming a prewalk-in-place handoff therefore suppresses `terminate` from the boundary result. Competing user steers drain in order into that request without delaying the continuation, and no completion-only turn follows. The passive message is persisted after the boundary turn's tool results, so later turns and runs read it from the transcript.
6. After the continuation settles, Fabric compacts the session with the configured compaction engine. Set `prewalk.compactOnReturn` to `false` to skip this step. Fabric then restores the Main model captured at the boundary.

In-place mode uses Main directly and keeps one transcript. It works with `agents.enabled` set to `false`. Pi's public extension model switch can leave the executor selected on Main, including in a later session that inherits it, so Fabric restores the captured Main model when the continuation settles, when a new session is still on that executor, and when prewalk is cancelled or reloaded. A switch can fail before continuation when the model is unavailable or unauthenticated. The outer result then reports the cause, and because the in-place boundary does not terminate, Main keeps running on its captured model and explains the failure in that same run; no queued follow-up repeats it. The return after a settled continuation can also fail. Fabric then drops the arm without re-arming, keeps the failure visible, and preserves the captured Main model: a later session start or `/fabric reload` retries the return, auto-arm stays skipped while Main is still on the executor, and an explicit `/fabric prewalk` arm overrides.

Set `prewalk.mode` to `"trajectory"` to use child-based behavior. Fabric forks the exact finalized outer call and result into a Pi child. It starts the selected executor in the shared workspace and waits. When the child finishes, Fabric replaces the boundary result with the executor report and queues a hidden continuation. Main verifies the implementation with the applicable checks and provides a summary. It does not repeat completed executor work, and it relays links, PR numbers, and commit hashes verbatim. If the child fails, stops, or times out, Fabric queues a hidden follow-up that reports the result and proposes an action. Main always tells the user how execution ended and what the child completed. Every boundary reports a result. The executor uses `prewalk.thinking` for reasoning effort. When unset, it inherits `agents.thinking`. The parent Fabric card and activity UI display the synthetic `agents.handoff` call, child identity, live status or current tool, nested preview, metrics, and terminal result. Users can see progress during the wait. Trajectory mode requires enabled agents. Explicit `agents.handoff()` also uses this behavior.

**Thinking transfer across models.** Providers define the shape of stored thinking blocks. Codex uses encrypted reasoning items. Anthropic requires valid signatures. Replaying these blocks to another provider can place them in unusable request fields or cause failure. Fabric applies a family policy when it writes the trajectory child session. It uses `preserved` when the executor has the same provider and API family as the source model. For openai-completions reasoning targets, it uses `re-signed`. This policy keeps the thinking text and normalizes the signature to `reasoning_content`, which lets preserve-thinking servers receive earlier reasoning. For other targets, Fabric uses `stripped`. Fabric removes the thinking blocks and foreign thought signatures, then adds a bounded digest custom message with entry IDs for continuity. The digest covers the current task's deliberation from the boundary model only (never an earlier task's or another model's reasoning) and is omitted when no current task boundary carries usable thinking. Fabric records the policy and counts under `thinkingTransfer` in the child's `pi-fabric-handoff` custom entry. In-place prewalk cannot rewrite Pi's session log. When channels are incompatible, it embeds the same digest in the hidden continuation message. Fabric never modifies the source session.

Prewalk does not add system-prompt instructions. It queues its hidden continuation only after a matching mutation boundary, so the continuation is not an open-ended prompt on each turn. The plan checkpoint is one hidden custom message per boundary that still owes a plan, delivered as a steer so it lands before the frontier model's next call, and it is never a system prompt. Readiness comes from the `prewalk.plan` action, and the claimed handoff carries the plan explicitly: the executor sees the full recorded plan in its first continuation request or task, not just a nested tool result. While a handoff is in flight, `prewalk.status` also reports the claim's `claimedReadiness` (`planned`, `disabled`, or `unplanned`), distinguishing a plan that was recorded and consumed from an arm that never recorded one. A boundary keeps withholding while the plan is missing and asks at most twice for a task, then hands off unplanned with a visible warning so an armed session cannot stall. A recorded plan survives a failed handoff and is dropped when the captured task changes; re-arming, cancelling, or reloading Fabric resets readiness so the next task plans again. Use `prewalk.status` inside `fabric_exec` for the arm state and its readiness flags. It also reports the loaded build identity of the extension entry and the lazy runtime module against the files currently on disk (`runtime.entry`, `runtime.lazyRuntime`, each with `loadedSha256`, `diskSha256`, and `stale`). Pi's loader native-imports `type: module` ESM extensions, and `/reload` clears only its factory cache, not the process ESM registry: an extension path the process has already imported keeps its first evaluation until the session process restarts. After rebuilding pi-fabric, restart the session to run the new build; `prewalk.status` is the one-call check for whether the loaded runtime is stale. A turn that settles without a handoff leaves prewalk armed. A matching mutation consumes the arm through an in-place switch or trajectory spawn. A completed explicit `agents.handoff()` also consumes it, as does `/fabric prewalk --off`. Fabric drops the settled turn's captured task text so that it captures the next prompt as new input. Both modes require full code mode. Schema enforce mode does not support them.

The filesystem fallback compares each file's size and mtime with a baseline captured when prewalk was armed. Fabric refreshes the baseline after every considered boundary and settle. In Git work trees, it lists files through the index, so ignored build output does not register. In trees without Git, it walks the files and skips only `.git` and `node_modules`. Both listings exclude Fabric's own state directory before the tracked-file cap, so runtime cache writes are bookkeeping that neither triggers prewalk nor consumes the tracking budget. Other tools keep their own directories, and Fabric does not encode them: a Git work tree follows the project's ignore rules, so adding a tool directory to `.gitignore` removes it from the listing. Artifact writes elsewhere then count as drift. The diff cannot identify who made a change. An external editor save during a shell-running window also counts. The fallback scans only programs that ran `pi.bash`, so read-only turns have no scan cost and cannot trigger it. Stat drift can occur without a content change, for example from rare `touch` churn. This drift triggers prewalk. The report lists affected files in `trigger.files`.

### Claude Code runner

Install and authenticate the official Claude Code CLI (`claude`) through its normal process. Fabric calls this binary directly. Select it for one call or for all calls:

```ts
const models = await agents.models({ runner: "claude" });
const haiku = models.find((model) => model.key === "claude/haiku");
return agents.run({
  runner: "claude",
  model: haiku?.key,
  task: "Review the current diff. Do not edit files.",
  tools: ["read", "grep", "find", "ls"],
});
```

`agents.models({ runner: "claude" })` requests the initialization model catalog from the installed CLI. The catalog includes aliases, resolved IDs, descriptions, and supported effort levels. Fabric does not hard-code this list. The handshake sends no user prompt or model inference request, so discovery has no model charge. The call starts the configured local binary. Starting the local binary gives model-authored `agents.models` calls Fabric's `execute` risk. Fabric caches the catalog for 60 seconds. Claude model keys have the form `claude/<runtime-value>`, such as `claude/default`, `claude/sonnet`, and `claude/haiku`. Fabric removes this namespace before passing the value to `--model`.

Claude runs call `claude -p` with stream-JSON input and output, partial messages, `--permission-mode dontAsk`, `--tools`, and `--allowedTools`. Fabric converts its portable core allowlist as shown below:

| Fabric tool  | Mapped Claude Code tool |
| ------------ | ----------------------- |
| `read`       | `Read`                  |
| `grep`       | `Grep`                  |
| `find`, `ls` | `Glob`                  |
| `bash`       | `Bash`                  |
| `edit`       | `Edit`                  |
| `write`      | `Write`                 |

Unknown tools cause failure before launch. Set `extensions: false` to start Claude in safe mode. The default value, `true`, keeps the user's standard Claude Code customizations. The explicit tool list continues to control the tools that the model can use. JSON schemas use Claude's native `--json-schema`. Fabric normalizes usage, cost, turns, tool activity, errors, and Claude's session ID into the standard Fabric result and dashboard transcript. It adds `--no-session-persistence` to one-shot runs.

Claude-backed children have no recursive Fabric capabilities. Fabric rejects `recursive: true`, `fabric_exec`, and direct `mesh.*` access. Choose `runner: "pi"` for RLM or recursive Fabric. For host-managed mailbox and event coordination, use a persistent actor backed by Claude.

### Veda runner

The `veda` runner starts the [Veda CLI](https://github.com/kennyfrc/veda) as a one-shot headless child. Install and authenticate the configured backend CLI with its normal procedure. Veda can use `agy`, `codex`, `claude-code`, `droid`, `pi`, and any backend that the installed Veda build registers. Fabric invokes `agents.veda.binary` with `-b <backend> -p <persona> --json`. It sends the task through stdin:

```ts
return agents.run({
  runner: "veda",
  persona: "frontend", // select a built-in or custom Veda persona
  model: "agy/gemini-3.1-pro-high", // send this value to the configured backend
  task: "Review the current implementation for architectural risks. Do not edit files.",
  tools: ["read", "grep", "find", "ls"],
});
```

With no active host policy, Fabric forwards Veda model values unchanged to the selected backend. Use `agents.veda.model` to set a backend-specific default. An explicit `agents.run({ model })` value has priority. If you omit both values and the host deny-list is empty, Veda selects its own backend default. Under an active host deny policy, Fabric refuses unknown defaults, aliases and bare selectors before queueing or durable submission; select `agents.veda.backend: "pi"` and configure `agents.veda.model` or pass an exact allowed `provider/model` present in the Pi registry. Other Veda backends are refused because their actual target cannot be established. The admitted concrete selection is forwarded to Veda. Personas do not depend on models.

When `agents.veda.backend` is `claude-code`, the Claude/Opus `modelPolicy.requireReason` guard applies independently of the deny-list. A reason alone cannot admit a backend default or opaque selector such as `sonnet`: exception admission requires one exact concrete `provider/model` confirmed by the host registry and a matching v1 grant. Native Claude requires a known concrete catalog target. Workers receive the canonical admitted selector; neither a backend-qualified provenance alternate nor a model prefix can match the grant. Audit records the approved canonical selector and effective thinking, not an inferred backend default. Other and unrecognized Veda backends retain their existing pass-through behavior; Fabric must not imply it knows what model their own defaults select. Add custom personas at `~/.config/veda/personas/<name>/AGENTS.md`. Set the global default with `agents.veda.persona`, or select a persona for one run with `agents.run({ persona })`. `agents.models({ runner: "veda" })` currently returns an empty advisory list. Fabric normalizes usage (`inputTokens`/`outputTokens`/`cachedTokens`), backend conversation ID, turns, and errors from the Veda `--json` envelope. The data appears in the standard Fabric result, dashboard, lifecycle events, and budget ledger.

For each run, Fabric passes `--tools <allowlist>`. It passes `--no-tools` for an empty allowlist. This setting has priority over tool frontmatter in the persona. The built-in read-only personas specify `tools: none`. The `worker` persona specifies `tools: all` with `sandbox: workspace-write`. Fabric does not pass `--sandbox`, so persona frontmatter defines the sandbox, and `worker` agents can change files. The `navigator-plan` persona also requires a `<program>` design block, and `worker` requires a `<worker_report>`. A failure in either protocol appears as a run error, so `navigator-chat` is the default for free-form tasks.

Each run gets an isolated `fabric-<run-id>` Veda session through `-S` and `--no-sel`. Parallel children cannot share selection or conversation state. Veda stores these sessions under `.veda/sessions/` at the project root. Outside a Git repository, it uses `~/.config/veda`. This repository includes `.veda/` in `.gitignore`.

Veda children do not have recursive Fabric capabilities. Fabric rejects `recursive: true`. Veda does not support steering, so steer and follow-up calls throw when called. It also cannot run persistent actors because each invocation executes one headless prompt. Use `runner: "pi"` when you need recursive Fabric or persistent coordination.

### Custom runners

The `pi-durable` runner uses the full isolated Pi/Fabric worker host. In this fork it is opt-in: the default stays `pi`, the CLI runner our route pins, release pinning and residency build on. See [Durable Pi runner](durable-pi.md) for recovery boundaries and the separate `pi-durable-leaf` hosted factory. Neither restores arbitrary `fabric_exec` continuations.

A Pi extension can add a runner through the `pi-fabric/runners` subpath. The subpath is never loaded by the Fabric extension at startup.

```ts host
import { registerAgentRunner, listAgentRunners, getAgentRunner } from "pi-fabric/runners";

const unregister = registerAgentRunner(adapter); // FabricWorkerRunner | FabricHostedRunner
```

Every adapter has an `id` (`/^[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*$/`, at most 64 characters; `pi`, `claude`, and `veda` cannot be replaced), a `label`, and a `capabilities` object in which every flag is a required boolean: `recursiveFabric`, `steer`, `followUp`, `persistentSessions`, `kernels`, `handoff`, `modelDiscovery`, `imageInput`, `compaction`, `questions`, `sleep`, `writePolicy`. Optional hooks are `models()`, `defaultModel()`, `normalizeModel()`, and `mapTools()`. The built-in runners declare their flags in the same table, so every capability check is uniform. Fabric refuses a request that needs an undeclared capability before admission, budget, or worktree side effects: `recursive: true` needs `recursiveFabric`, an explicit `kernel` needs `kernels`, `images` need `imageInput`, session seeds (trajectory handoff, `seed: "branch"`) need `handoff`, `readOnly`/`writableRoots`/`shell` or an inherited confinement need `writePolicy`, routed child dialogs need `questions`, `agents.compact` needs `compaction`, and actors need `persistentSessions`. A runner that declares `writePolicy` receives the effective policy in its launch context and must enforce it. In a scoped session, every launch context also carries `scope`: the host-issued [scope](providers.md#principal-and-scope) narrowed for that run. Runners pass it on to any provider that reads data for the run.

Two kinds exist:

- `kind: "worker"`: `launch(context)` returns `{ workerPath, workerArguments }`. Fabric runs that script under the selected transport and reads the [worker protocol](#worker-protocol) files. The context carries the run files, the task and launch facts, and `fabricWorker`, the launch Fabric would use for its own worker, so an adapter can wrap it. The optional `stop()` runs before the transport kills the process. A worker that dies before any progress is relaunched with the same launch (startup retry); Fabric never re-prompts a custom worker mid-run.
- `kind: "hosted"`: no Fabric process. The adapter owns execution, for example in a daemon. `prepare(context)` must be pure and returns a JSON locator of at most 8 KiB. Fabric writes it to the run record (`hosted.locator`) and `hosted.json` before it calls `start(locator, context, reporter)`. `context.idempotencyKey` is the Fabric run id, so a second submission with the same key must not start a second run. `liveness(locator)` answers `running`, `sleeping`, `settled`, `cancelled`, `interrupted`, or `unknown`. `stop(locator, reason)` is required and returns `{ confirmed }`. `abort`, `sleep`/`wake` (with the `sleep` capability), `steer`, and `followUp` are optional. The adapter delivers steer and follow-up messages itself; a delivery failure lands in the run transcript.

The hosted `reporter` has `progress({ turns, toolCalls, currentTool, text })`, `usage(total)` with the cumulative run usage (Fabric records the increase, which feeds budgets and `tokens.usage` lifecycle events), `transcript(event)`, `question(q)`, `finish({ status, output, structured? })`, and `fail({ error, retryable })`. `question` routes like a Pi child dialog: direct UI when the parent has one, otherwise a [decision](decisions.md#routed-child-questions), and only with `agents.childQuestions: "route"`. The run record shows `blockedOn` while it waits.

Fabric never relaunches or re-prompts a hosted run. A `sleeping` run stays `running` with `sleeping: true`. When liveness reports `interrupted` or `unknown` (or `settled` without a result), the run settles `failed` with `outcome: "indeterminate"`. The same outcome marks a stop the adapter did not confirm, and a durable spawn request the resident host was processing when it restarted. Hosted runs work with `agents.run`, `spawn`, `wait`, `status`, `stop`, `steer`, `followUp`, the dashboard, budgets, and `residency: "durable"`. Persistent actors need a worker runner.

Registration is process-local. The resident host runs Pi with `--no-extensions`, so a durable run or actor using a custom runner requires `residentModule`: an absolute path to an ES module that registers the adapter when imported. Fabric refuses durable creation without it. The resident host imports the module before creation or launch. Durable actors retain the module path in their registry so a new owner imports it before recovering activations; their runner ID and session file survive restart, without falling back to Pi if registration is unavailable. Session actors need only process-local registration and `persistentSessions`; their worker receives the actor's stable `sessionFile` in its launch context. On restart the host also imports modules for durable hosted runs and calls `attach(locator, context, reporter)` for every unfinished hosted run; a run whose runner cannot be loaded settles indeterminate. When the resident host shuts down, durable hosted runs are detached; they keep running and are re-attached on the next start. Session hosted runs are stopped with the session.

An illustrative daemon-backed adapter:

```ts host
import { registerAgentRunner, type FabricHostedRunner } from "pi-fabric/runners";

const daemon = "http://127.0.0.1:7777"; // hypothetical job daemon
const call = async (path: string, body?: unknown) =>
  (await fetch(`${daemon}${path}`, { method: body ? "POST" : "GET", body: JSON.stringify(body) })).json();

const runner: FabricHostedRunner = {
  kind: "hosted",
  id: "jobd",
  label: "Job daemon",
  residentModule: new URL(import.meta.url).pathname,
  capabilities: {
    recursiveFabric: false, steer: true, followUp: false, persistentSessions: false,
    kernels: false, handoff: false, modelDiscovery: false, imageInput: false,
    compaction: false, questions: false, sleep: false, writePolicy: false,
  },
  prepare: (context) => ({ job: context.idempotencyKey }),
  start: async ({ job }: any, context, reporter) => {
    await call("/jobs", { id: job, task: context.task, cwd: context.cwd }); // idempotent by id
    void follow(job, reporter);
  },
  attach: async ({ job }: any, _context, reporter) => void follow(job, reporter),
  liveness: async ({ job }: any) => (await call(`/jobs/${job}`)).state ?? "unknown",
  stop: async ({ job }: any) => ({ confirmed: (await call(`/jobs/${job}/stop`, {})).stopped === true }),
  steer: async ({ job }: any, message) => void (await call(`/jobs/${job}/input`, { message })),
};

async function follow(job: string, reporter: Parameters<FabricHostedRunner["start"]>[2]) {
  const result = await call(`/jobs/${job}/wait`); // replays the result after a restart
  reporter.usage(result.usage);
  reporter.finish({ status: result.ok ? "completed" : "failed", output: result.text });
}

registerAgentRunner(runner);
```

### Worker protocol

A worker runner process talks to Fabric through four files named in `context.files`. `pi-fabric/runners` exports a JSON Schema for each (`AgentRunRecordSchema`, `LifecycleLineSchema`, `TranscriptEventSchema`, `SteerCommandSchema`, protocol version `FABRIC_WORKER_PROTOCOL_VERSION = 1`). Readers ignore unknown fields.

| File | Direction | Content |
| --- | --- | --- |
| `statusFile` | worker writes | The run record, replaced atomically (write a temporary file, then rename). `status` moves from `running` to `completed`, `failed`, `stopped`, or `timed_out`; `text`, `value`, `error`, `turns`, `toolCalls`, `usage` (cumulative), `currentTool`, and `blockedOn` are the public fields. |
| `lifecycleFile` | worker appends | One `{ version: 1, event, occurredAt, data }` line per event: `tokens.usage` (a per-event increase), `question` (a dialog to route), and the `pi.*` lifecycle events. |
| `logFile` | worker appends | Transcript events for logs and the dashboard: `message_end` with a `user` or `assistant` message, `tool_execution_start`, `tool_execution_end`, and `extension_error`. |
| `steerFile` | Fabric appends | Commands with `id` and `ts`: `steer`, `follow_up`, `set_steering_mode`, `set_follow_up_mode`, `compact`, and `ui_response` (`requestId` plus `value`, `confirmed`, or `cancelled`) answering a routed `question`. |

A worker that exits without a terminal record is treated as a dead transport: it is relaunched only when it made no progress, and otherwise settles failed.

### Switching Main's session model

`agents.switchModel` changes the live Pi session model in place and keeps it there:

```ts
await agents.switchModel({ model: "anthropic/claude-opus-4-5" });
await agents.switchModel({ model: "cheap" });
```

The selector resolves in order: a `models.aliases` entry (a string alias is one target; an array is a fallback chain where the first authenticated target wins), an exact `provider/id`, an exact model id, then the closest match across provider, id, and display name. Closeness ties fall to the most recently used model, read from the [pi-model-sort](https://github.com/monotykamary/pi-model-sort) extension's usage store when it is installed, and then to the highest-sorting key, mirroring pi's newest-alias convention. An optional `provider` argument narrows every stage. Selectors with no resemblance to an authenticated entry and exhausted alias chains throw; the session model stays unchanged. `agents.models()` enumerates the authenticated registry entries this resolution runs against. The result reports the active model, the previous one, and how the selector resolved: `via` is the alias name for configured aliases, or `closest`, `recent`, or `latest` for fuzzy picks. A call naming the active model returns `{ switched: false, reason: "already-active" }`. The switch applies to the next model turn and later, unlike `prewalk`, which temporarily installs an executor model at a mutation boundary and then restores the boundary model.

Pi-runner `model` arguments on `agents.run`, `agents.spawn`, `agents.create`, and `agents.handoff`, plus actor defaults and activation overrides, resolve through the same selector logic (aliases, closest match, recency). The execution owner's `agents.models({ runner: "pi" })` result is authoritative: provider-qualified near-misses are matched only on that provider, selectors with no similar visible candidate and exhausted aliases fail with a session-availability error. Fabric revalidates the canonical model at the worker launch boundary, including remote and durable actor execution, so stale bindings cannot start a model that is no longer visible. Catalog-fresh or custom IDs must appear in the owner's visible registry before a Pi participant can use them. Claude and Veda model values keep their runner-specific behavior.

This is the host-level equivalent of the `pi-model-switch` extension's `switch_model` tool, with aliases moved into Fabric configuration so project and agent scopes behave like every other Fabric section.

### Changing this session's own live Main

`agents.setThinking` accepts this Main's exact `session:<id>`:

```ts
const main = await agents.main();
const effort = await agents.setThinking({ id: main.id, thinking: "high" });
```

This call uses Pi's synchronous thinking setter: the in-flight inference stays
unchanged, and the next model turn consumes the new effort. It returns Main's
native read-back state plus `previous: { model?, thinking? }` and `caller` (the
exact calling Main ID); `thinking` shows Pi's capability clamp.
Cancellation, deadline, authority and liveness are checked after the serialized
queue wait, with no await between the final fence and native state/journal commit.
Only session scope is supported; a Main thinking binding cannot be cleared.
Actor IDs and names (including an actor named `main`) keep their existing binding
behavior for both setters.

**Main `agents.setModel` is deferred entirely**, for own and remote targets:
`Main setModel is not supported yet (own or remote); see smarty-dev#4153`.
It refuses before registry resolution, native authentication, publication or
mutation. Pi's native model setter awaits authentication before mutation without
a requester cancellation/commit guard; same-process execution does not close
that window. The pre-existing `agents.switchModel` API is unchanged by this cut.

Only this session's own live Main may change thinking. Cross-process thinking
changes are refused, even for a recorded lead or org/product owner:
`remote Main model changes are not supported yet; see smarty-dev#4153`.
Nothing is queued or mutated. Follow-up support is tracked separately; this PR
contains no Pi-core patch. Participant format-1 capabilities stay unchanged and
`mainBindings` is false. Ordinary discovery and messaging remain compatible.

Successful own-session changes write a `pi-fabric.main-binding-change` entry in
this Main's native Pi journal with the action, caller, target and before/after
model/effort; the public calls retain their ordinary Fabric execution audit.

Native artifact proof (keyless, offline real Pi RPC; no external inference):
`nice -n 19 node scripts/prove-main-bindings.mjs dist/index.js "$TASK_OUT"`.

### Per-task memory cap (Linux, smarty-dev#8257)

On a host where the check passes, each process **task** runs in its own transient
systemd user scope with `memory.max` set to `agents.processMemoryMaxBytes` and
swap capped at 0. The default is 24 GiB, and only root policy can change it (see
[configuration](configuration.md)). A runaway task then hits its own OOM boundary,
which prevents it from exhausting the host. Stopping the task stops its whole scope.

To be eligible, a launch must be a task: the worker arguments carry no exact
`--actor-id` flag. The host must also pass these checks:

- Linux with unified cgroup v2.
- An explicit, usable user-bus environment (`$XDG_RUNTIME_DIR/bus` or a
  `unix:path=` `DBUS_SESSION_BUS_ADDRESS` socket).
- The `memory` controller delegated to the user manager.
- `systemd-run` on `PATH`.

These checks only stat or read files; Fabric runs no D-Bus command. The scope goes
in `agents.processSlice` when root policy sets it, and in `app.slice` otherwise.

Pre-admission ineligibility keeps the legacy launch. This covers actors,
non-Linux hosts, and scrubbed environments such as CI or `smarty-test-env`.
Without an explicit `processSlice` they do not run `systemd-run`, and an explicit
slice still gives an uncapped scope as before. A backend executable proven
missing also permits legacy launch. Once capped admission starts, a scope
rejection, failed cap request, timeout or unverified receipt raises
`TaskScopeAdmissionError`; the task is never replayed uncapped.

Task environments drop inherited `FABRIC_TASK_MEMORY_MAX`,
`FABRIC_TASK_CGROUP` and `FABRIC_TASK_SYSTEMD_RUN_WRAPPER`. The launcher
exports them into the task's worker only after it admits a capped receipt. The
worker passes those same values to its own native agent (same run), which is how
that agent's bash hook and `PATH` see the cap. They never come from a parent. The admitted path appears as
`cgroup` on the run record and handle. A missing `cgroup` means the task ran
uncapped.

#### Task-local `systemd-run`

Tasks often run `systemd-run --user --scope ... -- CMD`. A real scope would leave
the task's capped cgroup leaf, and stopping the task would not stop it. After the
boundary is verified, the launcher writes a task-local shim to
`<scope root>/bin/systemd-run` (mode 0700). It puts that directory first on
`PATH` and exports its path as `FABRIC_TASK_SYSTEMD_RUN_WRAPPER`. The shim is a
self-contained POSIX `sh` script, so it needs no Node or Bun features.

- **`--user --scope` from inside the task leaf** (or a cgroup nested under it):
  the shim parses the options strictly and then `exec`s `CMD` in place. The pid
  is the same, the cgroup leaf is the same, and argv is passed through byte for
  byte. Nothing is evaluated, and `${VAR}` is not expanded. A task stop therefore
  stops `CMD` too.
  - Accepted options: `--user`, `--scope`, `-q`/`--quiet`, `-G`/`--collect`,
    `--no-ask-password`, `--description` and `-u`/`--unit`. Unit names are
    validated, then ignored. `-p`/`--property` accepts `MemoryMax=` and
    `MemorySwapMax=` only. Separate, `=` and attached (`-pX`) forms all work.
    Sizes are `N`, `NK`, `NM`, `NG`, `NT` or `infinity`.
  - Any other option or property in this mode (`--slice`, `--setenv`,
    `--machine`, `CPUQuota=`, `1.5G` and so on) exits 1 with a message. It never
    falls through to the real binary, which would create an escaping scope.
- **Other `--user` modes inside the task leaf** (services, timers, path units
  or shell mode without `--scope`) are refused under rule smarty-dev#8257:
  user-manager units must not escape the task memory cap or `agents.stop`.
  Unique long-option abbreviations resolve to their full names before policy
  checks. Ambiguous or unknown options that cannot prove a safe mode are refused.
- **Known non-user modes and information commands** (`--version`, `--help`, a
  system-manager `--scope` without `--user`) run the absolute real binary with
  the original arguments. So does a process outside the task leaf.

Stop confirmation watches the retained owned leaf's `cgroup.events` for
`populated 0`, which covers the whole subtree. It subscribes before the first
read and uses one bounded deadline, not membership polling. Watch/read failures
or a still-populated subtree raise `TaskCgroupStopUnconfirmedError` with the
remaining pids and do not report success.

**Tighter limits apply to the whole task (ponytail tradeoff).** A process in a
leaf cgroup that holds processes cannot get its own memory sub-cgroup (cgroup v2
has a no-internal-processes rule), and a real separate scope would escape. So
`MemoryMax=X` lowers the **whole task leaf's** `memory.max` to
`min(X, current memory.max, agents.processMemoryMaxBytes)`, and that lower cap
lasts for the rest of the task. The shim refuses the request, without changing
anything, unless all of these hold:

- the leaf's swap is 0;
- `memory.max` is a byte cap;
- the new cap is above the task's current `memory.current`.

It never raises the cap. `MemorySwapMax=` is only validated, because swap is
already 0. A later `systemctl --user daemon-reload` can reset `memory.max` to the
scope's own `MemoryMax` (the root cap), which is never higher than the root cap.

Inside a capped task, the native `bash` tool's hook allows plain `systemd-run` on
`PATH` only when all of these hold:

- `FABRIC_TASK_SYSTEMD_RUN_WRAPPER` is truthful: the first executable
  `systemd-run` on `PATH` resolves to it.
- The command does not rewrite lookup. That rules out `PATH` assignments or
  `unset`/`read PATH`, `hash`/`alias`, `sudo`/`doas`/`busybox`, `command -p`, and
  `env -i`/`-u`/`-S`/`-`.

PATH-preserving wrappers such as `nice`, `timeout`, `env X=1` and `bash -c` work,
and so does the shim's own absolute path. Any other absolute or path-qualified
spelling, such as `/usr/bin/systemd-run` or `./systemd-run`, is refused, as are
plain spellings when the shim is not truthful. The reason says the cap is
already applied. Uncapped fallbacks and Mains still allow the same commands.

This guard covers supported agent tools. It is **not a security sandbox**:

- Scripts, other tools and same-UID native code can still call the real binary
  or the user manager.
- The check reads command words only. A `bash -c` that merely mentions an
  absolute `systemd-run` is refused too.
- Pi's bash tool may prepend its own bin directory to `PATH`, and the check does
  not model that directory.

The shim and its scratch directory live until the task boundary is confirmed
closed.

Ponytail tradeoff: Fabric gives each task its own cap. It does not scan or
account for other user units, so it does not enforce a host-wide total, and a
host running many tasks can still commit more than its RAM. Set aggregate limits
on the slice itself.

### Transports

**Execution-custody scope cut (smarty-dev#2566 / pi-fabric#218):** agent
admission currently supports only `process`; `auto` selects `process`.
Explicit `tmux`, `screen`, `localterm`, and `herdr` requests fail before launch.
Removing a session/pane does not prove its separately detached execution group
exited. Those adapters and their historical integration details below remain in
source, but must not be re-enabled until they retain birth-safe execution
custody, cooperatively drain the worker, and confirm the entire group's exit.
The follow-up belongs to [smarty-dev#2566](https://github.com/Smarty-Pants-Inc/smarty-dev/issues/2566);
this is a fail-closed implementation scope cut, not product-owner risk acceptance.

Cancelled/revoked launches are registered for custody before attempting cleanup,
even if cancellation won before normal admission registration. Queued stop joins
that same fence; actor run/wait cannot finish its same-session drain while exit
is unconfirmed. A later positive receipt from the exact transport can discharge
a transient failed-cleanup mark and retry collection.

On the supported execution-tree custody path, terminal results are not exit
receipts. Public stop and manager close reject
unconfirmed execution cleanup, retain the admission permit and run handle, and
keep working files. Unknown process/group identity is never permission to signal
a recycled numeric ID or to discard custody. Worker crash publication waits for
execution drain; on Linux surviving same-birth group members remain cleanup
anchors after the leader exits. Portable POSIX leaderless groups without such
anchors remain unresolved and are never signaled blindly.

**Windows scope cut:** the new execution-tree custody/exit receipt is unsupported
on Windows. Ordinary process workers preserve the pre-PR native-child cleanup
and worker-exit behavior, with no custody handshake or `fabric-execution-settled`
receipt. A native child close is **not** proof that its tool descendants exited;
the Linux/POSIX tree guarantee above does not apply to Windows. Durable Windows
residency remains unsupported. Re-enabling a Windows tree receipt requires an
OS-backed, birth-safe boundary (for example a Job Object), plus native Windows
stop/timeout/CLI-crash/custodian-death tests with pipe-independent descendants.
This is an implementation scope cut, not certification of legacy Windows tree
cleanup or a product-owner risk acceptance.

| Transport   | Operation                                                     | Command to attach            |
| ----------- | ------------------------------------------------------------- | ---------------------------- |
| `process`   | Runs a detached local worker process with the lowest overhead. This is the default transport | none |
| `tmux`      | Disabled pending execution-custody support                    | none                        |
| `screen`    | Disabled pending execution-custody support                    | none                        |
| `localterm` | Disabled pending execution-custody support                    | none                        |
| `herdr`     | Disabled pending execution-custody support                    | none                        |
| `auto`      | Selects `process` only                                        | none                        |

The following session-transport integration notes describe the disabled adapters
and their re-enablement requirements, not currently supported admission paths.

Herdr uses its local socket API to create an argv-backed background tab as one atomic operation. It does not change focus or require shell quoting. Automatic selection works only when the parent Pi process already runs in Herdr. This requires `HERDR_ENV=1` with an injected workspace and socket. Select `transport: "herdr"` under the same conditions. Use the attach command in the handle to open a child directly. Herdr workers inherit the server environment, not the parent shell. Fabric forwards an explicitly set `PI_CODING_AGENT_DIR` through the pane's environment map so the child uses the selected Pi profile; an unset selector leaves Herdr's default behavior unchanged. This does not copy profile files, credentials, `PATH`, or the rest of the parent environment. Instead, the parent resolves the Pi launcher and the worker runtime to absolute paths with its own `PATH` before launch. The worker runs JavaScript entrypoints and extensionless `#!/usr/bin/env node` launchers through its absolute runtime, and passes the selected launcher to nested Fabric as `PI_FABRIC_PI_BINARY`. Other commands inside the child still use Herdr's server `PATH`.

Each Herdr tab is labelled with the child's name and the first 12 characters of its run ID, so a person can tell which run it belongs to. The Herdr transport fails closed. When a `layout.apply` reply is dropped, the launch fails without a retry, because its outcome is unknown: Fabric neither adopts a pane nor launches again, and the error names the tab where a worker may still start. Fabric keeps that run's worktree and run files. A dropped `pane.get` does not end a run. Only `pane_not_found` from a reachable server ends a run at once. A Herdr server whose socket is gone, as in a live handoff, is given 5 minutes. After that the run fails as "Lost track of the worker", not as an exit: the worker may still run in its pane. Fabric never relaunches such a run. A run is also treated this way when a stop or its deadline cannot confirm that the worker exited. Each such run, and each unconfirmed launch, gets an `unresolved-worker.json` file in its run directory. While that file exists, `agents.cleanup`, the durable-agent cleanup, closing the manager and every retention sweep keep the run's files and worktree, also after the owning Pi session exits. Check the worker, then remove the files by hand. With other transports, Fabric relaunches a lost run only after its previous worker is gone for certain. A process worker that exited is never signalled afterwards, because its process id may already name another process.

Every launch takes a slot from a budget of 20 `layout.apply` calls per minute for each Herdr server (smarty-dev#266). On Unix the ledger is a directory next to the server's socket (`<socket>.pi-fabric-spawns`, created with mode 0700). The socket path is canonical: symlinks are followed by hand, so an alias whose target a live handoff removed still names the same server, and launches of one run through an alias and its target join. The ledger is shared by every Fabric process of that user, whatever its `TMPDIR`. When a minute's slots are taken, a launch waits for a later minute, for at most 2 minutes on a monotonic clock, jitter included. It then fails with an error that names transport `"process"`. Closing the agent manager ends the wait. Fabric turns the budget off, with one warning, when it cannot use the ledger safely: it is not a real directory, not owned by the user, or writable by other users; or one of its ancestors is a symlink, owned by another user (other than root), or writable by other users without the sticky bit. The budget is advisory: builds without it ignore the ledger, and it binds only among Fabric processes of one user on one host. On Windows the ledger is keyed by the pipe name in the temp directory, so two spellings of one pipe, or two `TEMP` directories, use separate budgets. Actors and background agents should use `transport: "process"`.

LocalTerm provides the required primitives that match tmux: detached creation, pinning, listing, capture, exec, attach, and kill. Pi Fabric requires no LocalTerm patch. Start the daemon before you select this transport:

```bash
localterm start
```

`/fabric agents` lists the children. Run `/fabric attach <id>` to show the correct attach command. A caller abort stops a run that never produced progress and detaches a run that already did: the child keeps working to its own terminal state and reports it, so a returned program or a cancelled tool call cannot discard a long participant's work. A worker that catches an external signal mid-run, or whose transport dies after doing work, is resumed, so an interruption the run can recover from never becomes a terminal stop. The manager relaunches the same run in the same directory, hands the child a continuation of the task, keeps the stopped attempt's turns and token usage in the run record, and emits `run.resumed`. An explicit stop, a run deadline, and the `agents.maxTokensPerChild` limit stay terminal. Three resumes bound one run, and the run deadline covers every attempt. When a program uses orchestration entry points such as `agent`/`workflow.agent`, `agents.run`/`agents.wait`/`agents.ask`, `council.run`, or `rlm.query`, Fabric increases the whole-program `executor.timeoutMs` to at least `agents.timeoutMs`. The same increase applies to `agents.*` refs called through `tools.call()` and to refs calculated at runtime. The parent deadline then cannot stop a child that remains within its own agent budget.

Set `worktree: true` to create a dedicated Git worktree and a `pi-fabric/<name>-<id>` branch from the repository containing the selected `cwd`. Fabric writes that worktree at `<repo>/.pi/fabric/worktrees/<id>` so copy-on-write cloning can keep ignored build artifacts on the same volume, and it records the path in the repository `.git/info/exclude` file. Simple `git worktree add` commands run through `pi.bash` take the same clone-first path. Fabric retains worktrees for inspection until you call `agents.cleanup()`. When the selected cwd is a repository subdirectory, Fabric uses the matching subdirectory in the generated worktree when it exists; otherwise it uses the worktree root. The reported effective cwd is the generated worktree path, and Pi evaluates that generated path as its own canonical cwd. The caller's project and mesh roots remain unchanged, so a child targeting another repository still belongs to the orchestrating Fabric topology. A recursive child in a worktree stays in the same participant directory and does not create another `.pi/fabric/mesh` inside that worktree.

At settlement, a `worktree: true` result and status carry `worktreeResult: { path, branch?, baseRef?, changedFiles, diffstat: { files, insertions, deletions }, kept, diffError? }` beside the existing `worktree` path string. `baseRef` is the commit the branch started from. `changedFiles` is the sorted union of tracked changes against `baseRef` (committed or not) and untracked, non-ignored files, capped at 500 entries; `diffstat.files` counts all of them. Untracked text files up to 1 MiB count their lines as insertions. Fabric computes the summary with two bounded Git calls (15 second timeout each); a Git failure leaves the counts at zero and sets `diffError`. `kept` reports whether the worktree still exists; worktrees stay until `agents.cleanup()`.

Set `agents.worktree.setup` in [configuration](configuration.md#agents) or `worktreeSetup` on one request (which wins) to run a shell command in the new worktree root before the child starts, for example `"bun install --frozen-lockfile"`. The command runs through `/bin/sh -c` (`cmd /c` on Windows) with a 10 minute limit. A non-zero exit or timeout fails the launch with the last 2,000 characters of output and removes the worktree and its branch.

### Write confinement

Local process-transport Pi task agents launched by `agents.spawn()` (including `agents.run()` and durable tasks) now default to `writableRoots: [effectiveCwd, privateScratch]` with `shell: "unconfined"` when their host run root lies outside the task cwd. The private scratch is the run's own short TMPDIR, described below, outside its run root: host-owned completion routing, status, event, control and session records remain outside the model's write roots. No shared mesh, export or profile root is added. If the canonical host run root is inside the cwd (including the existing durable resident layout), Fabric skips only the implicit default, preserves the previous unscoped launch, and logs one `write_policy.default_overlap_unconfined` notice naming smarty-dev#11705, which tracks moving resident runs outside cwd. This is an accepted residual, not confinement; explicit `writableRoots` and inherited policies are unchanged. Manager and worker internal filesystem writes are unaffected by this tool policy. Fabric creates the scratch directory outside that task's run directory and exports it as the child's `TMPDIR`, `TMP`, and `TEMP`. Actors, resident startup probes, hosted runners, and the Main are unchanged. A runner without the `writePolicy` capability (including Claude and Veda) keeps its previous unrestricted behavior and logs `write_policy.unsupported` once per task run.

An explicit `readOnly`, `writableRoots`, or `shell` request replaces the task default, subject to inherited confinement below. `writePolicy: "unrestricted"` opts out, writes a `write_policy.unrestricted` event before launch, and cannot be combined with those explicit fields. It cannot escape a caller's existing confinement.

For writable local process tasks, `TMPDIR`, `TMP`, and `TEMP` are set before the worker starts, so native temporary files such as Pi's large-output spills stay inside the existing write grant. Fabric keeps a caller's `TMPDIR` when both its lexical and real paths are inside a granted root. Otherwise it creates a private `0700` directory beneath a granted root other than the cwd, falling back to the last root. The default task's dedicated `--tmpdir` takes precedence, as does an actor run's. It is a short private directory `r.<10 hex>` (created exclusively, exactly `0700`) outside the run directory, so the fleet bash guard's `<TMPDIR>/p.XXXXXX` fits its 60 bytes (smarty-dev#15878). It goes under the caller's own TMPDIR, else under the parent of smarty-role's `SMARTY_SESSION_STORE` when that store holds the caller's TMPDIR. Children of a write-confined caller keep `<run dir>/tmp`. The run's `status.json` records the directory as `temporaryDirectory`. Fabric removes it after the run tree, when it prunes a failed, stopped or timed-out run down to its retained record, and in the retention sweeps that remove the run, including resident run retention. A link, a hard link or more than 64 entries in it keeps the run, as the in-tree `tmp/` did. If no candidate fits, the child still launches on `<run dir>/tmp`, as before. Fabric then writes a `tmpdir.short_unavailable` warning event (code `FABRIC_SHORT_TMPDIR_UNAVAILABLE`) to that run's `events.jsonl` and, at most once per caller TMPDIR per 6 hours, raises the manager's alarm as for held admission permits: a stderr diagnostics line and, from Main, a `fabric.alarm.agent-admission` event of kind `short-tmpdir-unavailable` addressed to its owner. No root is added to the policy; read-only, empty-root, and unrestricted launches keep their previous temporary environment.

The fleet launcher can move that `TMPDIR` again. smarty-role's role-pi shim starts Pi in a fresh `0700` session store, recorded as `SMARTY_SESSION_STORE` and `SMARTY_SESSION_STORE_ID`, and the fleet bash guard exports a `0700` `p.XXXXXX` child of that store as the session's `TMPDIR`. A writable policy with `shell: "unconfined"` therefore also lets `write` and `edit` reach that one directory, so files under Bash's `mktemp -d` work (smarty-dev#15856). It must be the current `TMPDIR`, a physical directory of ours with mode `0700`, named `p.XXXXXX` and directly inside the store whose device and inode match `SMARTY_SESSION_STORE_ID`. The store itself and anything else outside the policy roots stay refused. The shell could already write there, so this grants nothing new. Read-only and `shell: "deny"` policies are unchanged.

`agents.run()` and `agents.spawn()` accept `readOnly?: boolean`, `writableRoots?: string[]`, and `shell?: "deny" | "unconfined"` for Pi children. Setting any of them creates an explicit write policy:

- `readOnly: true` refuses every `write` and `edit`.
- `writableRoots` (at most 32) resolve against the child's cwd, including a generated worktree. Omitted roots default to that cwd. A root must exist or be creatable inside the cwd; Fabric creates missing ones. `write` and `edit` outside the roots fail. Fabric checks the lexical absolute path and the real path of the nearest existing ancestor, so a symlink cannot escape a root, and an unresolvable path fails closed.
- Explicit policies refuse `bash` and `powershell` unless the request sets `shell: "unconfined"`. The task default allows shells so coding and test commands keep working. Fabric does not parse shell commands and has no shell deny list for package installation or service/unit control.

The default confines native `write`/`edit` and nested `pi.write`/`pi.edit`, **not shell writes**. Native `bash` runs outside Fabric Landlock. Nested `pi.bash` uses Landlock only when the host independently enables `executor.landlock` on Linux; its role grants also include shared caches and the Git common directory, not just these task roots. Each default run logs `write_policy.default` once with the effective policy and a warning that shell writes are unconfined by this policy, including on hosts without Landlock. This is tool-level protection, not an OS sandbox.

An explicit or inherited write policy pins the task to the local worker: one-shot remote placement does not forward policy or scratch arguments and must not silently drop an explicit policy. Default tasks keep normal remote placement; such a launch remains unrestricted and logs `write_policy.remote_unconfined` once and does not claim that the local default applies. Remote policy forwarding is a separate launcher integration (smarty-dev#10544). An unrestricted opt-out also keeps normal placement behavior.

The child Pi process enforces the policy. The worker passes it as `PI_FABRIC_WRITE_POLICY` and loads a small guard extension with `-e`, so it applies even with `extensions: false`. The guard blocks top-level tool calls through Pi's `tool_call` hook and nested `pi.write`, `pi.edit`, and `pi.bash` calls inside `fabric_exec`. It covers tools named `write`, `edit`, `bash`, and `powershell`, including captured overrides with those names; other extension tools and MCP servers are outside it. Native Fabric executors (CPython, `node-process`, `bun-process`) run outside the hook: a confined launch that would use one fails before launch, and a confined child refuses to run one, unless `shell: "unconfined"`. QuickJS and Monty stay available.

Confinement is inherited and only narrows. A confined agent's own children inherit its policy when they request none; an explicit request must keep `readOnly`, cannot switch to `shell: "unconfined"`, and must name roots inside the caller's roots. Claude and Veda runners fail before launch under any policy because Fabric cannot enforce it there. A confined agent cannot start durable agents or actors, since the shared resident host does not inherit its confinement.

### Write receipt

The result of every Pi child carries `writeReceipt: { paths, commands, truncated? }`, empty (`{ paths: [], commands: [] }`) when it changed nothing. Fabric records it from the child's own tool events, not from the child's report:

- `paths`: every absolute path a `write` or `edit` call completed on, in first-touch order. A blocked or failed call is not listed.
- `commands`: the text of every `bash` or `powershell` call the child made, whether it ran or the guard refused it. Some end events do not say which (a nested `pi.bash`, a durable run), so the receipt can also list a refused command; it never misses one that ran.

The content a `write` or `edit` call carries is never recorded. A shell command's text is recorded as given, so data written inline in a command (a heredoc, for example) is kept in the receipt. The receipt holds at most 256 paths and 64 commands of at most 4,096 characters, 64 KiB in all, and `truncated: true` marks one that dropped or cut anything.

A spawner should check the receipt, not the child's prose. The receipt catches a child whose report is wrong. It is not an authenticated audit log: the events come from the child's Pi process output, so code running as the child (an extension, or a shell that writes to that output) can add or hide entries.

### Scope narrowing

In a session with a host-issued [principal and scope](providers.md#principal-and-scope), every child inherits that scope. `agents.run()` and `agents.spawn()` accept `scope: { grants: [{ resource, actions }] }` to narrow it: each grant must be covered by one parent grant, or the launch fails before admission. The principal always stays the parent's. An unscoped session refuses `scope`. Durable spawns and actors keep the scope: the session sends it to the resident host with the request, so the durable child launches with the same scope it would get locally.

```ts
await agents.run({ task: "Summarize build logs", scope: { grants: [{ resource: "mesh:jobs/build", actions: ["read"] }] } });
```

### Child environment contract

Fabric children may read these environment variables. They are stable and versioned where noted; every other `PI_FABRIC_*` variable is internal and may change.

| Variable | Contents |
| --- | --- |
| `PI_FABRIC_LINEAGE` | JSON `{ version: 1, rootSessionId, parentSessionId?, parentRunId?, runId, depth, childIndex, worker: true }`. `childIndex` is the launch ordinal within the parent process. `agents.self()` adds the same object as `lineage` inside a child. |
| `PI_FABRIC_WRITE_POLICY` | JSON `{ readOnly, writableRoots, shell }` with canonical absolute roots. Present only for confined children. Malformed values fail closed to read-only with shell denied. |
| `PI_FABRIC_THINKING_BOUNDS` | JSON `{ min?, max? }` thinking bounds; see [thinking](thinking.md). |
| `PI_FABRIC_SCOPE` | JSON `FabricScope` `{ version: 1, principal, grants, digest, parentDigest? }`. Present only when the parent is scoped: the inherited or narrowed scope. The worker always clears `PI_FABRIC_SCOPE_FILE`. A child Fabric reads it as its root scope and fails closed when it is malformed. See [principal and scope](providers.md#principal-and-scope). |
| `PI_FABRIC_DEPTH` | Recursion depth of the child (the root is 0). |
| `PI_FABRIC_AGENT_NAME` | The child's display name. |
| `PI_FABRIC_RUN_IDENTITY` | Absolute path to the manager-owned [run identity receipt](#run-identity-format-1), not writable scratch. |

[Model-guidance components](components.md#model-facing-guidance-components) can target participants by canonical provider/model. Direct agents and actors retain their role prompt and receive matching append guidance after it. Recursive Pi children load the project components and resolve their own replaceable Fabric execution slot, so the parent does not duplicate guidance. Durable owners use the latest atomically committed guidance snapshot for each launch. Guidance changes prompts only; it cannot widen tools, approvals, or committed capabilities. Task text, message envelopes, run IDs, and timestamps stay out of the guidance system prompt, so repeated runs with the same role, model, and component projection retain a byte-stable prefix.

### Run identity (format 1)

Before launch, every manager writes 0600, single-link `run-identity.json` outside the child's
scratch. Pi children export `PI_FABRIC_RUN_IDENTITY` plus `PI_FABRIC_AGENT_RUN_DIR` and
`PI_FABRIC_PARENT_RUN`. Format 1 contains `runId`, canonical `runRoot`, `runDirectory`, optional
`temporaryDirectory`, `actorId`, `mainAgentId`, `meshRoot`, `owner: {kind, id}`,
`supervisor: {pid, processStartTime?}`, and millisecond `createdAt`. Owner kind is `residency`
for resident hosts, else the immediate `main`/`actor`/`agent` spawner (`process` if unbound).
Main and residency share this contract, including short scratch **outside** the run tree.

This is metadata, not a capability. Consumers must check native pins, realpath containment
`runDirectory == runRoot/runId`, no symlink ancestry, current UID, 0700 run/scratch and 0600
single-link identity; bind to this mesh and live `status.json` (run/actor/Main IDs, `logFile`
under this run, current `runnerSessionId`, and scratch; absent status `temporaryDirectory`
means `runDirectory/tmp`). Require running, no finishing/finished/lost-contact marker, live
supervisor/worker PID incarnations, and the worker as consumer ancestor (or self). Linux birth
identity is `/proc/PID/stat` field 22; unknown refuses. Other platforms need a native verifier.
Keep existing actor/claim/head authorization. Never hard-link, touch or modify manager files.
This does not defend against unconfined same-UID code. Upgrade runtimes before activating
receipt-requiring consumers; never fall back to a guessed residency layout.

### Session-bound launch roles

A launch role is not transferable to every history opened by a Pi process. At the first
`session_start`, Fabric binds the env role (`PI_FABRIC_ROLE`, else stamped `SMARTY_ROLE`)
to the **native session id and `projectOf(session cwd)`** before any lazy runtime use.
On `/new`, fork/clone, or resume/switch to a different history, an env-granted root
publishes `area-lead`, not its launch-granted `project-agent` or `org-agent` role. Actor adoption, resident-host configuration,
and completion-recipient metadata use the same checked role. Returning to the exact
original session/project retains its grant; changing only the cwd to another project
demotes it too. `PI_FABRIC_PROJECT` and Fabric session/id aliases cannot satisfy this check.

A launcher targeting an existing session can supply both `PI_FABRIC_ROLE_SESSION`
(the bare native id, without `session:`) and `PI_FABRIC_ROLE_PROJECT` (the exact canonical
project path). Both compare case-sensitively, without trimming or origin normalization;
partial/empty metadata fails closed. Older launchers without either field bind their
first native session, and Fabric records both fields in that process's environment so
`/reload` cannot rebind an old grant to a new history. The in-memory grant is immutable:
changing role env during a process does not promote another session. An explicit launcher
re-grant in a fresh process can authorize the new tuple, and an explicit same-tuple restart
keeps its role. These non-secret bindings are launch metadata, not proof against arbitrary
code already running with the host process's privileges.

## Unified participants and steering

Fabric uses one participant directory for each project. Every live entity has a fixed `kind` of `root`, `agent`, `actor`, or `provider` (work a provider registered as a [participant](providers.md#provider-participants), with `provider` set and no `runner`). It also has a `rootId`, an optional `parentId`, an `ownerHostId`, and an authenticated owner identity for the process that controls its lifecycle. **Main** is the local user-facing view of one root. **Peers** provide compatibility views of the other roots. These views do not use separate registries or control planes. **Fabric reserves Peer for another root Pi session. The term never means a child agent.** When asked about a peer, call `agents.peers()` first. `agents.list()` reports only child agents, so it cannot determine whether a peer root has settled.

`agents.self()` returns the participant record for the caller. `agents.sessions()` lists every live root Pi session, including the caller's root and peers, as symmetric participant records for session-to-session coordination. Call `agents.members({ scope?, kinds?, includeStale? })` to list all kinds. `agents.list({ scope? })` lists agents and uses `scope: "local"` by default. Set the scope to `"lineage"` for descendants of the same root across recursive runtimes. Use `"project"` for all live project agents. `agents.main()` and `agents.peers()` remain convenient compatibility projections. A root publishes its `role` (`PI_FABRIC_ROLE`, else `SMARTY_ROLE` without its `@` stamp) and its `project`: the checkout that owns its git common directory, so every linked worktree of one repository shares its main checkout's project. A root whose cwd is in another repository (a lead working from a worktree of a shared repository) sets `PI_FABRIC_PROJECT` to its own checkout, or any path in it; the root's actors and resident host use that project too. Roots also publish `repository`, their normalized Git origin identity, so moved lanes on other hosts can match the same repository despite different checkout paths. `agents.projectAgent()` first honors the exact lead id captured at provider launch from `SMARTY_LEAD_SESSION` or an ancestor `.local/lead` marker (a file containing `session:<id>`). That recorded return address is authoritative even when the lead advertises a different repository from the lane. It must be live and interactive with `steer`/`followUp` capabilities; the directory's owner, lease and collision checks still apply, and a bridge-stale mirror is refused. Only that exact recorded mirror is permitted; an unrecorded mirror cannot claim leadership. A failed recorded binding never falls back to another root. Without a recorded id, nothing is elected: a role, a name or a checkout path is a root's own claim about itself, never authority over another session, so a root tagged `project-agent` is not returned to a session that did not record it. The only answer without a record is the caller's own root, when that root is a native `project-agent` of the same repository (a lead asking for itself, or a worker asking for the lead it runs under). Every other unrecorded call throws `FabricProjectAgentUnresolvedError` (code `FABRIC_PROJECT_AGENT_UNRESOLVED`), whose message says how to record the lead: set `SMARTY_LEAD_SESSION=session:<uuid>` in the session's environment or write `session:<uuid>` to `.local/lead` in its checkout before it starts; the record is read once at start, so restart or reload after writing it. The same code, with distinct messages, reports an absent/stale recorded lead and a present non-interactive or capability-deficient recorded lead. Print/JSON roots publish `interactive: false`: they remain discoverable but cannot receive `followUp`/`steer`/`tell` or become project leads. A worktree agent reports to its project lead because `agents.main()` returns the worktree agent's own root. Standard discovery hides participants with expired execution-host leases. Shared summaries include operational metadata. They exclude agent prompts, results, and errors.

```ts
const main = await agents.main();
const sessions = await agents.sessions();
const peerRoot = sessions.find((participant) => participant.id !== main.id);
if (peerRoot) {
  await agents.steer({ id: peerRoot.id, message: "Coordinate on the shared migration." });
}
await agents.followUp({ id: main.id, message: "After the audit, reconcile the findings." });

const lineage = await agents.list({ scope: "lineage" });
return { self: await agents.self(), lineage };
```

When a Main session reopens after an abrupt exit, Fabric checks messages it handed to Pi but never confirmed. Pi appends incoming custom messages before sending a model request. If the complete session file agrees with Pi's history, the session was already saving messages, and neither the input nor a possible dispatch is recorded, Fabric can wake Main with that message without waiting for another prompt. A clean exit leaves saved inputs to Pi's own outbox. An uncertain delivery stays in the journal and raises a warning: check the session and any external effects before deciding what to do. An empty queue after `/reload` is not proof that an uncertain delivery failed.

Child dialogs (`select`, `confirm`, `input`, `editor`) are cancelled by default. With `agents.childQuestions: "route"` they reach the parent's UI, or a root-held [durable decision](decisions.md#routed-child-questions) when the parent is headless; the run record shows `blockedOn` while one waits.

For Main and one-shot agents, `steer` arrives after the tool calls in the current turn and before the next model call. `followUp` waits until the current run settles, or, for a busy Main, until the next tool boundary after it has waited `mesh.followUpFlushMs` (2 minutes by default). Each delivered message header carries `delivery` and `sent_at` (ISO UTC). A followUp to Main returns `pendingFollowUps` and `oldestAgeS`: how many of the caller's own followUps Fabric still holds for that Main, and the age of the oldest; switch to `steer` when they grow. When Main is idle and its oldest held followUp, from any sender, is older than `mesh.followUpStallSeconds` (10 minutes by default), the queue is stalled: the followUp (or `tell`) throws `Fabric followUp to <target> was accepted but is not being delivered: ...`, and the message stays held. A busy Main admits at most 50 held followUps or 256 KiB per sender, and 200 or 1 MiB in total; past that, the followUp is rejected with the reason. Held followUps are journalled under the mesh root until the session holds them, so a restart does not lose them. A followUp whose `data.coalesceKey` is a non-empty string (at most 200 characters) replaces a followUp from the same sender with the same key that Main still holds unread: the newest message and data take its place in the queue, the result reports `coalesced: true` and `replacedMessageId`, and the replaced one is never delivered, also after a restart. A replacement does not count twice against the quota. A followUp without a key, with another key, or from another sender is held as before, and one already handed to Main is never replaced. `agents.tell` to Main is a followUp and coalesces the same way. This is the Main parallel of an actor's mailbox `coalesceKey`; judging whether a notice is stale stays the sender's job. For actors, both operations add a message to the serial mailbox. `agents.status({ id })` accepts any participant ID. It returns complete details for a local run or actor and a bounded directory summary for a remote participant. `agents.setSteeringMode` and `setFollowUpMode` continue to control local one-shot runs.

Main message receipts include `triggered: true | false` when the owner can report it. `true` means delivery requested a new turn from an idle Main at admission; it is not a completion receipt. A normal `followUp` (including `tell` to Main) carries the same wake permission across mesh bridges as local delivery. A busy Main reports `false` while holding the followUp for the next eligible boundary, without starting an extra run. Passive, halted, provider-backoff-held, reload-held, and duplicate admissions also report `false`. A followUp received while Main is operator-halted also reports `halted: true, reason: "operator-halt"`; it stays passive and does not resume Main.

A provider/compaction failure holds triggering peer `followUp` and `steer` messages until 60 seconds after the failure; consecutive failures without a successful turn double this delay, capped at 4 minutes (`MAIN_PROVIDER_BACKOFF_CAP_MS`). Held receipts include `reason: "provider-backoff until <ISO timestamp>"`. Fabric retains the messages (with the existing durable journal and quotas) and schedules their release at the deadline, even with the ordinary busy followUp drain disabled. Only one byte/provenance-bounded triggering batch is handed to Pi for a retry whose outcome is still unknown: remaining batches and new peer wakes stay in Fabric, not Pi's native continuation queue. New held admissions during that attempt report `reason: "provider-retry in flight"`. One best-effort `fabric.main.wake` mesh event per released batch, with kind `provider-backoff-released`, reports its message IDs and deadline. A successful turn resets the delay. Successful manual compaction also releases held wakes once Pi becomes idle, even with `mesh.followUpFlushMs: 0`, without resetting the consecutive-failure count. An explicit TUI Escape or Main stop durably latches the operator halt, suppressing followUp, passive, actor-output, and host-event wakes and cancelling the timer. Generic SDK turn/settle aborts and manual operation-signal cancellation retain transient no-wake gates only; they do not by themselves latch that durable halt. Raw native SDK/RPC abort is transient; clients requiring a durable halt must use explicit Fabric Main stop. A fresh verified direct steer from another Main root may grant one run to an idle, fully settled Main only when its launch-bound role is `project-agent` or `org-agent`; unmarked, unknown, `task-agent`, and `area-lead` roots stay halted until human input. The durable halt stays latched during and after that run, so later followUps, actor output and backlog stay passive; another fresh peer steer may grant one more run after settlement. This exception never lifts the global Escape stop-world gate for actors, advisors, or Jev. Passive and `nextTurn` context do not arm the provider retry timer. An older owner or non-Main target may omit the field: treat that as unknown, not as `false`. A replayed control acknowledgement retains the original admission report; it does not describe a new wake. Existing cancellation gates and `steer` delivery semantics are unchanged.

A **non-retryable** provider error is never provider-backoff. Pi exposes only the failed assistant message to extensions (its `after_provider_response` hook fires for successful responses only), so Fabric classifies the HTTP status and JSON error body Pi formats into `errorMessage`: an HTTP 4xx other than 408, 429 and a throttling 409, a 409 whose body type is `invalid_request_error` (or another request/credential error type), or the gateway token `compaction_affinity_missing` (the raw-text fallback when no status survived). `X-Should-Retry` is not visible to extensions. 5xx, 429, a bare 409, network errors and Pi's `provider_limit` stay on the backoff above, unchanged. On a non-retryable error Main holds peer wakes, warns, and at the next idle boundary runs `ctx.compact` once (the path a human `/compact` takes). A completed compaction allows one attempt: the held work, or a one-time continuation of the failed turn when nothing is held. Success clears the incident. A failed compaction, or a second non-retryable failure of that attempt, raises one alarm. Any end of Fabric's own recovery compaction other than an explicit owner cancel counts as a failed compaction: an error, an extension veto, a no-op, or Pi's native compaction deadline, whether Pi reports it as aborted or not. The `session_compact_failed` event alone raises the alarm. Only an explicit Escape/Main stop latches the durable operator halt; generic operation cancellation does not. The alarm is a `ctx.ui.notify` warning, a `fabric.main.wake` event with kind `fabric.main.provider-dead`, an `ops.owner` / `fabric.main.provider-dead` event to Main's owner identity, and an `ops.owner` / `inbox.age.alarm` fired at once to the sender of every held message (all of them, up to Main's 200; published in batches of at most 50), once per address: it lists that sender's held message ids (the owner's lists all, at most 50 ids plus `heldCount`) and reuses the age pass's dedupe key for the address's first held message, so it crosses the mesh bridge to remote senders and the age pass never repeats it. The alarmed hold is not terminal: while a triggering message is held, Fabric probes the provider every 4 minutes (`MAIN_PROVIDER_DEAD_REPROBE_MS`) by handing the oldest held batch to Pi as one attempt, the same single attempt a backoff retry makes, and reports it with the `provider-backoff-released` event. A probe that fails keeps the hold and the alarm (no second alarm) and the next probe waits another 4 minutes, or until the provider's explicit retry delay (Retry-After) ends if that is later; held receipts name that time. While the alarm holds, Fabric's one-shot continuation of a failed turn does not run, so the probe (or owner input) is the only next provider request. A probe's work is in Pi's session once it is handed over, so a failed probe that took the last held batch is not dropped: until a turn succeeds, each later probe with nothing held sends one `pi-fabric-provider-retry` message that continues the interrupted turn, at the same interval and Retry-After floor. Only a turn the provider answers ends the incident. A probe that ends by Pi's retry veto, a model refusal or an abort, including when Pi's own retry of a failed probe ends that way, keeps the alarm, but the alarm is not permission to send that context again: it ends the continuation, so with nothing held no further request follows, and the next probe waits for a newly held triggering message or owner input. A probe that Pi rejects before its run starts never reached the provider: it keeps the alarm and the continuation, a rejected batch goes back to the front of the hold, and the next probe follows one interval later. Pi reports such a rejection only to the SDK host, without `agent_start` or a settle, so Main watches a probe that Pi took at idle until Pi is idle again (the 25 ms idle waiter) and needs no further input; a send that Pi defers until settlement ends is not treated as rejected. Owner input, an operator halt or a successful turn stops the continuation. A probe that comes due while Main is busy waits for its next idle edge: agent_end, a settle, the end of a compaction, or the drain's idle waiters re-arm it. One that comes due during prompt preflight is released by the drain's existing 25 ms preflight waiter when preflight ends, even if no run follows. A successful probe ends the incident, and the rest of the held queue follows in order, each message once. With nothing held and no probe handed over yet there is no probe. Held receipts report `triggered: false` with `reason: "provider-dead (non-retryable: <short error>); ops alarmed, held until provider probe at <ISO timestamp> or owner input"` (at most 200 characters, so it survives the control acknowledgement). Owner input, a successful turn (a probe included), or a later compaction (one more attempt, no second alarm) ends the hold.

The short error, notices, receipt reasons and alarm data carry only allowlisted tokens: the HTTP status, a known error type (such as `invalid_request_error`), and a fixed code (`compaction_affinity_missing`), for example `409 invalid_request_error: compaction_affinity_missing`. Provider message text never appears in them, because a provider can echo prompt or secret content and these fields reach peers, owners and the mesh bridge. The full provider text stays in the failed assistant message in the local session log. The same rule covers the `BLOCKED: provider error: <short error>` report that follows a retryable error's one automatic retry (#4012): its notice, session message and report payload carry the same short error, never the provider's first line.

The recovery compaction and the one attempt after it wait for Main to be idle without polling. One zero-delay tick leaves the hook that armed the step. If Main is busy at that tick, the step stays pending with no timer, and the next lifecycle edge re-arms it: the end of a run (`agent_end` or a settle), the end of a compaction (`session_compact`, `session_compact_failed` or the completion of Fabric's own `ctx.compact`), `session_tree`, the drain's idle waiters, or a newly held peer message.

An **unclassified** error (no HTTP status, no JSON body, no known token: a connection reset, for example) stays on the backoff, so a single network blip does not alarm. Main counts unclassified failed runs at their final settle, after Pi's own retries. The third in a row with no successful turn between them raises the same provider-dead alarm with cause `unclassified-repeated` and stops the backoff. Receipts then report `reason: "provider-dead (unclassified); 3 failures in a row, ops alarmed, held until provider probe at <ISO timestamp> or owner input"`, and the hold is probed as above. Owner input ends the hold but does not reset the count. Only a successful turn resets it. A classified retryable error between unclassified ones neither counts nor resets.

Exact-id `followUp`, `steer`, and `tell` use the same participant directory and mesh root as `peers()`, including participant files, state-only records and bridge mirrors. A cached miss is retried with a fresh read. If discovery lists the target but control presence is not yet admissible, the call throws `FabricParticipantNotYetMirroredError` (`code: FABRIC_PARTICIPANT_NOT_YET_MIRRORED`, `retryable: true`, “not yet mirrored”); retry after the next bridge presence refresh. Discovery never bypasses owner/capability or bridge admission checks. Messages to print/JSON roots fail with `FabricParticipantNonInteractiveError`.

Local routing returns `"main"` or `"local"`. For cross-process `steer`, `followUp`, and `stop`, Fabric resolves the exact owner of the target. It sends a control command addressed to that owner and waits for an acknowledgement that matches the version, target, and owner identity. Success returns `routed: "mesh", acknowledged: true` after this verified acknowledgement. Unknown IDs, stale owners, rejection, and timeout throw an error. The owner records each command it admits, so a replayed command is answered from the record and not run again. Each host keeps these records and their outcomes in its own store under the mesh root (`control-seen/`) until the command has expired and left the event log. Each claim is also made in the shared state, so owners that run an older Fabric version for the same host cannot run the command again. That shared copy is kept while the command is in the retained event log, unless the fleet owner has ended support for runtimes before Fabric B8 (see [architecture](architecture.md)). The dashboard actions `s`, `u`, and `x` use the same route. Set `mesh.enabled` to use cross-process control. See [`references/agents.md`](../skillsets/typescript/fabric-exec/references/agents.md).

A root session stays reachable for 5 minutes after its lease lapses, because a late heartbeat under mesh lock contention does not mean the session ended. Fabric sends the command to that root's last owner host, which acknowledges it when the session is alive. After 5 minutes, or when the target has no record on this mesh root, the `Unknown Fabric participant` error states the reason.

### Owner incarnation fencing

An owner keeps its host ID across restarts (a Pi session's Main ID, or a resident host's root-derived ID), a durable actor keeps its participant ID, and a restarted owner replays the retained control log. Every owner activation therefore publishes a fresh `ownerIncarnation` on its participant records, including same-process Main reloads and resident relaunches. Directory-routed controls capture that value before command publication. **Execution-bound** operations (`stop`, `ask`, cancellation and resident lifecycle/stop) depend on the specific activation: an unclaimed command for an earlier activation is refused before execution with `FabricControlStaleIncarnationError` (`code: FABRIC_CONTROL_STALE_INCARNATION`). Fabric does **not** automatically retry this refusal: re-read the participant and decide whether a new command is still wanted.

For a peer advertising fencing, an explicit incarnation on unclaimed `steer` and `followUp` must match the exact current owner incarnation in both rollout modes. A same-session reload refuses a queued predecessor epoch with the same typed stale-incarnation error; the caller must re-resolve and explicitly decide whether to send a fresh message. A different session has a different target ID, and a message is never retargeted to that replacement. Main and resident control consumption stays gated on successful durable publication/renewal of the current activation's participant epoch; unpublished commands remain queued and expired commands are not executed.

ACKs carry the claiming activation's incarnation. For all epoch-bound requests, a sender ignores other-incarnation successes and ordinary errors; an authenticated fencing refusal must name the exact rejected incarnation, or explicitly report `staleIncarnation: null` when the received command omitted its epoch. An omitted marker is not that attestation. Epochless requests to older owners accept legacy ACKs, with the same stable owner identity, target and bridge-link authentication checks. Already-claimed work remains deduplicated: replay reports its original outcome/incarnation or an indeterminate outcome, never a second delivery. Reuse an idempotency key only with unchanged input, including the originally captured incarnation; new execution-bound intent requires an explicit new decision, not reinterpreting an old key. The one built-in exception is a message the router addressed to a dormant actor's retained wake route: the woken owner refuses that predecessor epoch before any claim, so the router re-reads the participant once and resends once under the same key and the woken owner's epoch ([dormant wake](residency-runtime.md#dormant-actors-and-delivery-owned-wake-6782--7299)).

Rollout is destination-advertised: a fresh participant record without `ownerIncarnation` selects the existing legacy delivery path, unfenced, with one single-line counted warning per logical request. Version-1 owners without epochs receive epochless control commands; legacy-protocol Main/actor peers keep the existing `fabric.steer` relay. A valid published incarnation fences explicit stale epochs regardless of its protocol label; malformed advertised epochs are refused before publication. At an upgraded owner, the host-only [`mesh.controlIncarnationFence`](configuration.md#mesh) defaults to `"warn"`: unclaimed controls or messages omitting the epoch retain legacy admission, native or bridged, with a counted receiving-owner warning naming the sender at most once per sender per hour. Explicit wrong or stale epochs are refused in both modes. `"enforce"` also refuses omission, regardless of timestamps or uptime; removing only an epoch cannot downgrade a command in that mode. Flip to enforce only after every host runs a release containing this PR ([smarty-dev#7514](https://github.com/Smarty-Pants-Inc/smarty-dev/issues/7514)). The immutable sender `requestCreatedAt` is still captured before publication/lock waits for origin diagnostics, and `requestedAt` stays commit-stamped so waits do not spend the existing delivery/ACK budget. The bridge carries bound incarnation/origin fields unchanged. Recorded predecessor claims/outcomes remain observable without new execution. Fencing assumes a single active owner per host ID.

### Peer labels and queue gates

Every root participant mints a project-scoped label such as `FAB-1` when it first publishes: the prefix derives from the project directory basename (initials for multi-word names, up to three letters for single-word names) and the number comes from a mesh-wide monotonic counter, so retired labels are never reused. Labels appear on participant records, peer projections, and the dashboard, giving other sessions' tooling a stable handle to show users in place of raw session ids.

Two host-local, versioned events on `pi.events` let queue extensions coordinate with peers:

- `pi-fabric:peers:cards:v1` claims and resolves with live peer cards (`{ id, label, status, model?, cwd?, startedAt, updatedAt, pendingMessages }`), sorted by creation time.
- `pi-fabric:peer:await-settle:v1` claims and resolves once every watched peer (a `selector` label/id, or all peers when omitted) has been quiet for `settledForMs` (default 3s) since its last observed run. Peers that vanish from the mesh count as settled. The request accepts an `AbortSignal` for cancellation, and an optional `update` callback reports per-peer waiting status. Requests fail when the mesh is disabled.

[pi-queue-steer](https://github.com/monotykamary/pi-queue-steer-factory) uses both: its `/fabric await LABEL` gate row holds queued rows until the target peers settle.

### Participant lifecycle subscriptions

Use durable, source-qualified subscriptions when one participant must respond to the Pi or run lifecycle of another participant. Subscriptions differ from `agents.status()` because the host manages them across turns. The model does not need to poll.

```ts
const [peer] = await agents.peers();
if (peer) {
  await agents.subscribe({
    from: peer.id,
    events: ["pi.agent_settled"],
    to: "main",
    delivery: "followUp",
    triggerTurn: true,
    once: true,
  });
}
```

`agents.subscribe` accepts an exact source participant ID. You can use `"main"` for the caller's root. Supply one or more lifecycle events and an optional target, which defaults to Main. Set a `steer` or `followUp` delivery mode, an explicit `triggerTurn` policy, and the optional `once` flag. Inspect routes with `agents.subscriptions()`, and remove one with `agents.unsubscribe({ id })`. A subscription starts at the current mesh sequence and does not replay earlier events. Its delivery cursor remains durable across host restarts. The saved cursor moves at once past a delivered or skipped matching event. Past events that match nothing, it can trail by up to one read page (`mesh.maxReadEvents`), which a restarted host scans again. Delivery is at least once when a host crashes between inserting the target message and saving the cursor. Consumers can use the lifecycle event `id` to deduplicate side effects.

Pi events use these names: `pi.input`, `pi.agent_start`, `pi.agent_end`, `pi.turn_end`, `pi.agent_settled`, `pi.tool_error`, and `pi.session_compact`. Runner-neutral terminal events use `run.completed`, `run.failed`, `run.stopped`, and `run.timed_out`. Recovery events use `run.resumed` for a relaunched attempt after an unexpected stop, and `run.detached` for a run that outlived its caller's cancellation. The `tokens.usage` event provides bounded usage. The `component.state` event reports supervised component transitions. Lifecycle envelopes contain source identity and bounded operational metadata. They do not contain session transcripts.

A detached local `agents.spawn()` has a smaller convenience route. When `agents.notifyOnComplete` is enabled, terminal completion automatically sends Main a triggered follow-up. A call to `agents.wait()` makes the run foreground work and disables that detached notification. A wait that reaches its bound detaches the run again, so the notification still arrives.

For a code-owned typed alternative to a reasoning actor, use [Jev Main-turn observers](jev.md#main-turn-advisors-and-supervisors). They consume bounded selected event context with `program.nextEvent()`, work without mesh, and can explicitly opt into freshness-checked advice. They are session-owned Jev runs, not participant subscription targets.

## Persistent actors

`agents.create()` (also spelled `agents.createActor()`) makes a named actor. It and `agents.setInstructions()` accept either inline `instructions` **or** the pair `instructionsFile` + `sha256`, never both:

```ts
return agents.createActor({
  name: "reviewer",
  instructionsFile: "/home/paul/.local/share/smarty-dev/factory/current/roles/reviewer.md",
  sha256: "<lowercase 64-hex SHA256 of the file bytes>",
});
// The same pair works on agents.setInstructions({ id, instructionsFile, sha256 }).
```

The **owning host** (Main for local actors, resident for durable actors) resolves the file under the realpath of `agents.instructionsRoot`, defaulting to `~/.local/share/smarty-dev/factory/current/`. The root is configurable only in host configuration. Traversal components (`..`), outside-root paths, symlink escapes, non-regular or missing files, files over 512 KiB, invalid UTF-8, and digest mismatches are refused before actor state changes. Existing configured actor instruction size limits also apply. In-root symlinks are allowed, including a `current` symlink to a factory generation. The host reads one bounded byte snapshot and applies its text without BOM/newline normalization; `instructionsDigest` equals the supplied digest. Only the text is persisted, not a file reference; later file changes do not affect the actor. The existing >80% shrink guard still requires `replace: true` for intentional replacements.

**Platform boundary:** File-backed instructions require Linux and a genuine, accessible `/proc/self/fd`. The owner pins the canonical root with an `O_DIRECTORY` handle, checks its identity, then opens each canonical path component relative to pinned directory descriptors with `O_NOFOLLOW`. An ancestor link swapped between containment checks and opening cannot redirect the read outside the root; all handles close on success or refusal. Static in-root symlinks still work because they are canonicalized before that no-follow walk. Node does not expose a portable handle-relative open or Windows reparse-safe equivalent, so Windows/macOS/other hosts refuse **all** file-backed sources (including reparse-point paths) before filesystem access or actor mutation; use inline `instructions` there. Missing/inaccessible procfs also fails closed; there is no pathname-only fallback. This assumes the host controls mount topology/procfs; it does not defend against a privileged mount replacement.

The actor has a fixed runner, persistent runner session, serial mailbox, and optional
subscriptions to parent-session events or durable mesh topics. For NATS mesh events,
`eventsStartAt` on `agents.create` accepts epoch milliseconds or an ISO-8601 timestamp
and sets `DeliverPolicy.StartTime` only when each durable is first created. If omitted,
`DeliverPolicy.All` replays all retained events; reopening an existing durable or changing
topics does not reset its cursor.

```ts
return agents.create({
  name: "auth-supervisor",
  instructions: `Watch the main session until the auth migration is complete and tested.
Prefer silence. Reply with a directive only for material drift, a blocker, or verified completion.`,
  events: ["agent_settled", "tool_error"],
  responseMode: "directive",
  delivery: "steer",
  triggerTurn: true,
  thinking: "high",
  tools: ["read", "grep", "find", "ls"],
  requires: ["memory.recall", { ref: "mcp.github.search", optional: true }],
});
```

A host-managed Claude actor uses the same mailbox and event interface. It keeps Claude Code context between activations:

```ts
return agents.create({
  name: "claude-reviewer",
  runner: "claude",
  model: "claude/haiku",
  instructions: "Review each delivered event and report only concrete regressions.",
  events: ["agent_settled", "tool_error"],
  responseMode: "directive",
  delivery: "steer",
  triggerTurn: false,
  tools: ["read", "grep", "find", "ls"],
});
```

Claude actors can keep context and use mapped Claude Code tools to inspect or edit. They consume host events and mesh messages that Fabric delivers, then return text or directives. They cannot directly call `fabric_exec`, `agents.*`, or `mesh.*`. Use a Pi actor when the actor must coordinate recursively through Fabric.

In a scoped session, every actor is bound to the principal that created it. Actor info reports `principal: { id, digest }`, and every turn, durable ones included, launches with that scope. Fabric delivers a message whose sender does not cover the actor's scope as untrusted data from a different or narrower principal, so a narrower session cannot borrow the actor's authority. An unscoped actor treats any scoped sender this way. See [principal and scope](providers.md#principal-and-scope) for the trust table.

### Replace mesh topics without stopping an actor

Use `agents.setTopics({ id, topics, scope? })` to replace an actor's exact mesh-topic list. The list is required, duplicate topics are removed, and topic names follow the same validation as `agents.create`: 1–128 characters, beginning with an ASCII letter or digit, followed by letters, digits, `.`, `_`, `:`, `/` or `-`. Wildcards, blank names, non-string entries and malformed lists are rejected without clearing subscriptions.

Native slot-bound actors have immutable topics: `setTopics` refuses them with `FABRIC_ACTOR_SLOT_CLAIM_REFUSED` (`reason: "invalid"`) before changing their state. An ordinary actor cannot acquire protected slot topics through this setter either. Protected-actor drain support is tracked in [smarty-dev#13463](https://github.com/Smarty-Pants-Inc/smarty-dev/issues/13463).

For topic **drain-only** on an ordinary (non-slot) actor, save the subscriptions and replace them with `[]`. This stops new topic-matched admissions while work already accepted by the actor continues under its existing execution policy:

```ts
const actor = await agents.actorStatus({ id: "work-reviewer" });
const resumeTopics = actor.topics;
await agents.setTopics({ id: actor.id, topics: [] });
return { id: actor.id, resumeTopics }; // Keep this receipt to restore the list later.
```

This is not `agents.stop`, a queue purge, or an activation filter. The setter does not change the queue, overflow, running activation, claims or filters. Direct `ask`/`tell` messages, mesh events explicitly addressed to the actor's ID or name, and host-event subscriptions remain unchanged. Those sources can still admit work; topic drain-only is not a promise that the actor will become idle. Use `agents.setEvents({ id, events: [] })` separately if host-event intake must also pause.

After the maintenance or drain, restore the saved list. For example, if it contained `org.work.v1`, a fresh broadcast on that topic is eligible for admission again:

```ts
await agents.setTopics({ id: "work-reviewer", topics: ["org.work.v1"] });
await mesh.publish({ topic: "org.work.v1", text: "Review the next work item." });
```

Restoring a topic is the counterexample to treating `[]` as a permanent stop: the actor keeps its identity and accepts new matching events again. Events the monitor already passed while unsubscribed are not replayed. Matching is checked when the monitor dispatches an event, not against its publication time; an event not yet consumed can see the restored list.

Omitted scope and `scope: "project"` target a live actor without moving it between project and session storage. Session actors remain local to their owning session. The owning Main can change a durable actor through the existing resident mutation route, which requires an existing live resident owner and current command support; it does not auto-start a resident or provide generic foreign-root/remote forwarding. `scope: "global"` updates the stored global template through the global actor registry, without changing already-imported live actors.

For persistent live actors, the replacement is saved in the existing registry and published in actor presence. The shared `ActorMeshMonitor` reads the mesh log without per-topic subscriptions; both target selection and the ownership recheck read `actor.topics` live. The setter schedules that existing monitor after persistence. It does not create another subscription reader, reset the shared cursor, or resubscribe through a new abstraction.

### Shared actors and session bindings

A project-scoped actor stores one definition for the project. Select storage per actor with `agents.create({ scope: "project" | "session", ... })`; omitted scope uses `mesh.actorScope` as a compatibility default. Fabric keeps three pieces of state:

- **Project definition.** The shared registry stores the actor ID, instructions, runner, subscriptions, tools, and project model and thinking defaults.
- **Session binding.** A mode-`0600` file stores only `model` and `thinking` for one Pi session ID. It survives a resume of that session and does not rewrite `actors.json`.
- **Runtime.** One owner keeps the stable actor identity, serial mailbox, and runner session. Other sessions send direct work to that owner.

Fabric resolves each activation in this order:

```text
call override → session binding → project default → Fabric or runner default
```

```ts
const actor = await agents.actorStatus({ id: "release-reviewer" });

// Change only this Pi session.
await agents.setModel({ id: actor.id, model: "anthropic/claude-sonnet-4-6" });
await agents.setThinking({ id: actor.id, thinking: "low" });

// Override one call without changing the session binding.
await agents.ask({
  id: actor.id,
  message: "Review the release diff.",
  model: "anthropic/claude-opus-4-6",
  thinking: "high",
});

// Change the shared project default. This requires the runtime owner.
await agents.setModel({
  id: actor.id,
  model: "anthropic/claude-sonnet-4-6",
  scope: "project",
});
```

Omit `model` or `thinking` to clear the selected layer. A cleared session binding inherits the project default. A cleared project default inherits Fabric or runner configuration.

`FabricActorInfo.model` and `thinking` show the effective values for the caller. `binding` shows the session layer. `projectDefaults` shows the shared definition layer.

The persisted actor registry's optional `resolvedBinding`, shared actor presence, and `agents.members` instead report the resolved runtime binding: the admitted model/thinking known at creation, then the binding selected for the latest run (including per-call or foreign-caller pins). Final worker admission can canonicalize a model selector; the launched handle is authoritative. Registry rows keep project defaults in their original top-level `model`, `modelReason`, and `thinking` fields, so older runtime writers can drop the new optional binding without changing future defaults. The reader never derives project defaults from `resolvedBinding`. When that field is absent (for example, after an old-runtime save), shared views omit model/thinking to report an unknown binding; they never borrow the reader's session overlay or project defaults. Caller-local status and activation resolution retain their normal layering. Binding changes ride the existing create/run publications, without an extra registry save, event, or wake.

Own-root requests queue only explicit per-call model/thinking pins; omitted fields resolve from the owner's current session/project defaults when the activation launches, including after mailbox restoration. Foreign requests queue an already-resolved caller view: later owner binding changes cannot alter it, and absent fields use Fabric or runner configuration, never the owner's private session layer. This distinction survives persistence and restoration. An already-launched activation keeps its launch-time binding. `ask` waits for the owner to return a result. `tell`, `steer`, and `followUp` enqueue through the same owner. Pi and Claude actors both support these direct-call bindings.

Actor status distinguishes accepted work from a worker: `preparing` reports bounded setup in
`preparing.phase`, while `waiting` reports an AgentManager admission receipt in
`preparing.runId` with its current `queuePosition`. Only an admitted, launched worker gets
`inFlightRun` and `running`. Each actor-side pre-launch await has a 30-second deadline,
independent of the run timeout and legitimate permit waiting. A timeout logs
`ActorPreparationTimeoutError` (`FABRIC_ACTOR_PREPARATION_TIMEOUT`) with the phase,
returns the unlaunched activation to its durable queue with `preparationAttempts` incremented,
not the execution/restart `attempts` counter. Callerless work (mesh, host, and tells) retries
with 5-second, 15-second, 60-second, then 5-minute backoff; preparation failure never discards
its pending activation. After three preparation requeues, further failures report
`failing-preparation` and raise one owner alarm until a successful activation clears it.
A preparation that hangs without failing (outside these deadlines) raises no failure alarm,
so the resident host's maintenance tick reports any activation that has spent longer than the
host-only `agents.stuckPreparingMs` (default ten minutes) in preparation once per episode to its root Main:
`actor NAME stuck in preparing for N min (since T); its queued events are waiting.`
The time adds up across the preparation phases (presence, validity, binding, launch); time spent
`waiting` for an admission permit is not counted, so a permit wait alone never sends it.
The episode ends when the activation leaves preparing; each notice appends a line to
`<mesh>/metrics/stuck-preparing.jsonl` with `stuckMs`, the uncounted `waitedMs`, and `queued`,
the backlog behind it (queue plus overflow) (smarty-dev#6337).

Slow SQLite writer custody appends best-effort JSONL to `<mesh>/metrics/sqlite-holds.jsonl`
(smarty-dev#16549). `PI_FABRIC_SQLITE_HOLD_MS` sets the hold threshold in milliseconds
(default `2000`, `0` disables recording; invalid values use the default). Each line gives
`v`, `at` (end of the measured work), caller `tag`, holder `pid`, `release` (build SHA or package version),
`bridge` (this process hosts a bridge), `waitMs` (including async retries), `holdMs`,
`commitMs` (the COMMIT call, including its fsync), `rollbackMs`, `outcome`, and `phases`
with statement `tag`, `count`, `totalMs`, `changes` (from run results only), and `errors`.
Statement tags are the SQL verb, known table (when present), eight-digit fingerprint and method,
never SQL or bound values; a connection caps SQL phase classes at 128 (overflow is `other`).
A `bridge-notification-fence` row also has fixed `app:*` phases for ownership checks and the
synchronous per-event append, including archive operations and conditional receipt and wake writes.
A `keyed-group-commit` row uses the same recorder while holding only the mesh `.lock`: it times
per-event archive work and the shared directory and live-log barriers. `outcome: "close"` ends the
sample, not the individual publication outcomes; there is no SQL, `commitMs` or `rollbackMs` time.
For both tags, any nonzero threshold below 2,000 ms is raised to 2,000 ms. The app phases measure
elapsed wall time, not CPU or device time, and may include SQL phase time; do not add them to the
SQL phases. They contain no event metadata, identities or paths. Unmeasured time remains in `holdMs`.
Only holds exceeding the threshold emit, in a microtask after the transaction or grouped `.lock`
hold and synchronous cleanup. If this process is acquiring, holding or releasing a
migration/create fence, lines wait until all such scopes finish releasing `.lock` and `custody.lock`,
even across awaits; the last scope schedules the flush. At most 128 lines wait in memory (excess
lines are dropped), with no timer or polling. The current file and one rotated `.1` are each capped at
1 MiB; append contention or write/rotation failures drop the diagnostic, never the write.
New metrics directories use mode `0700`; existing group-writable directories (such as `0775`)
are supported, and append locks are released immediately or reclaimed when over 60 seconds old,
only if their device, inode, nanosecond ctime/mtime and size still match.

A failed activation records `activationBlocked` on the actor, and routers (factory review
routing) skip a blocked actor. Its `class` says whether it can recover by itself
(smarty-dev#6509). A `transient` block comes from a provider stream or network error, a 5xx or
429, a timeout, a preparation or lock timeout (code `preparation-timeout`), or a model-exception
root lane that could not be read (code `lane-unresolved`, smarty-dev#16357; a grant's own denial
or a `root-ended` refusal is hard). It records
`blockedAt` and `backoffMs`, and expires at `retryAt`: after `actors.transientBlockCooldownMs`
(default 10 minutes). After expiry, the actor info and the published actor record show
`activationBlockExpired` instead, so routers admit the actor again. Its next activation, queued
or routed, is the probe. A probe that completes clears the block. A probe that fails transiently
blocks again with the backoff doubled, up to `actors.transientBlockMaxMs` (default 60 minutes).
A failure inside the cooldown restarts the same cooldown and does not double it. A `hard` block
has no expiry. This covers credentials, permissions, policy, quota, a rejected request, context
overflow, a preparation failure other than a timeout, and any cause Fabric does not recognise. A
hard block stays until a run completes, the cause is fixed, or the actor is re-created. The class,
times and backoff are stored in the actor registry, so they survive a restart. On load, Fabric
re-classifies an older `unknown` or `failing-preparation` block from its stored reason with the
current rules. So an actor that an older host blocked for good on a transient cause recovers
without being re-created.

After repairing a hard `failing-preparation` cause, re-apply the actor's instructions with
`agents.setInstructions({ id, instructions })` (or the verified file form). This is the
in-place refresh used by factory activation. A successful refresh clears only that preparation
block and its failure streak, even when the instruction text is unchanged, and lets retained
work retry preparation. It does not reset the session, discard queued work, or clear any other
activation block, custody hold or dead-letter state. A refused or failed refresh keeps the
block. Clearing a block by re-apply writes the block's code and reason to private Fabric
diagnostics; while blocked, `activationBlocked.code` and `.reason` are on the actor's status.

A routed mesh event is accepted only once the receiver's persisted queue holds it; only then
does the host's mesh cursor pass it. Preparation retries run from that queue and never hold
the cursor, so one failing actor cannot stall other actors' events or archive catch-up, and a
restart restores the pending item without replaying already processed events.
Caller-owned asks retain three preparation requeues and terminal exhaustion so a waiting
caller receives a finite failure. Infrastructure rejections use
`ActorPreparationError` (`FABRIC_ACTOR_PREPARATION_FAILED`); finite unavailable-model
errors still fail the activation. A timed-out presence publisher remains serialized and
owes the latest state, but drains do not keep joining the same stalled mesh write.

The mailbox, history, and runner session remain shared. Host events and mesh subscriptions run once on the owner and use the owner's session binding. Opening another Pi session does not start another copy of the actor.

Use `scope: "session"` when one root Pi session needs its own definition, mailbox, history, and runtime; use `scope: "project"` for repository-wide guardians. Both run concurrently. Session identity propagates to recursive participant agents in the same lineage. Under project scope, every trusted session can read shared actor definitions, mailbox history, and logs. Do not store secrets in them.

Use `requires` to declare exact `provider.action` capabilities for every activation. An entry can use `{ ref, optional: true }`. Before launch, the host resolves and keeps one view identified by its descriptor hash. Pi children separately resolve the portable semantic digest. They run with a closed-world Fabric surface, so a live provider addition cannot expand the actor during a run. When required refs are missing, mailbox work stays queued. `missingCapabilities` reports which capabilities are available, separately from `idle | queued | preparing | waiting | running | stopped`. Changes to providers or catalogs retry dispatch. Actor status and run metadata include the normalized requirements and last committed digest. Claude actors receive the host availability commitment. They have no child Fabric surface to limit. If the private Claude session was removed, the next activation reports a clear failure and preserves actor context. Recreate the actor when you need a new Claude session.

This primitive supports emergent supervisors and advisors without another extension. Actors can observe all session-bound public Pi extension events. These include resource discovery; session start, info, switch, fork, compaction, tree, and shutdown events; input and before-agent-start; agent, turn, and message lifecycle; context and provider request or response lifecycle; tool call, result, and execution lifecycle; model and thinking changes; and user bash. Event names match the Pi extension names, such as `input`, `before_agent_start`, `tool_call`, and `tool_result`. Fabric also adds the synthetic `tool_error`. The only exception is `project_trust`, which fires before Fabric can read the trusted project actor registry. Actors only observe intercepting Pi hooks. An actor runs asynchronously and cannot block a tool, rewrite context, change provider headers, or return another extension hook result. Shutdown observations and observations during immediate session replacement are best effort because the owner runtime is shutting down.

Fabric sanitizes host-event JSON before placing it in the mailbox. The JSON includes a bounded snapshot of the recent session. Fabric redacts fields that resemble credentials and encoded blobs. Pi `ImageContent` blocks follow another path. Fabric replaces every persisted block with an indexed descriptor. It sends the raw image outside the mailbox with the transient activation and automatically submits it to the selected Pi or Claude actor model. There is no media opt-in flag because the explicit event subscription defines the trust boundary. Raw image bytes never enter `actors.json` or the actor mailbox record. The selected runner's persistent model session can retain images through its standard session behavior. Use `activation.signal.media` to read descriptor metadata for freshness predicates and correlation.

Actors handle one message at a time. By default, they coalesce repeated host events, which is useful for `message_update` and `tool_execution_update`. They restore from the trusted project actor registry.

Mesh events queue one by one. Past `mesh.actorQueueLimit`, an actor's callerless work waits in its own overflow (up to eight times the limit), which is saved with its queue and runs in order as the queue drains, so one busy actor never holds other actors' delivery. Past the overflow, a routed mesh event on a persistent host goes to the actor's own dead-letter file (`dead-letter.jsonl` in its registry directory, bounded at 10,000 entries and 50 MiB), the host cursor advances, and the owner gets at most one `actor.alarm` per actor per hour. Past either bound, ordinary routed entries are trimmed, oldest first, to 90% of both. Each drop is counted on the actor, and the owner gets a separate `actor.alarm` (`reason: "dead_letter_dropped"`), also at most one per actor per hour. Entries that `setActivationFilter` holds and accepted `requeueArchived` spills are never trimmed. While they hold the space, the trim can drop every ordinary entry, the event that just arrived included, and the alarm says so. Dead letters re-queue in order once the actor's queue drains below half, never ahead of work restored after a restart or an ownership change; restored work past the overflow goes back to the head of the dead-letter file and is not dropped, and a replayed entry leaves the file only once the actor's queue file holds it. Stale entries are archived before removal from the backlog, and current activation-filter matches use the normal skip receipt (see below). A recovered actor catches up and one sick actor never holds the other actors on its host. A failed preparation moves its item behind newer work, so it no longer stays first. Elsewhere, past the overflow an event is recorded on the actor as dropped. An `ask` to a full queue still fails at once. To combine queued events for one subject into a single run, set `coalesceKey` to a dotted path into the event's `data`. Events of the same topic with the same string or number there share the first event's queue place. The newest event stays the primary `payload`, and the run also receives a bounded `coalesced` history, oldest mesh sequence first, with an explicit summary of older omitted records. A running activation is never replaced. An event that arrives during a run still gets its own activation, regardless of residency. A review actor that reads the current pull request head is the typical case:

```ts
const reviewers = await agents.actors();
const reviewer = reviewers.find((actor) => actor.name === "review-astra");
if (reviewer) await agents.setCoalesceKey({ id: reviewer.id, coalesceKey: "payload.number" });
```

Pass `coalesceKey` to `agents.create` for a new actor, or `null` to `agents.setCoalesceKey` to clear it.

A merged input's `coalesced` records name each retained event's `id`, mesh `sequence`, `topic`, `kind`, and, when present, `event` (`data.event`) and `action` (`data.payload.action`). Each record includes its full mesh event as `payload` when it fits. Full-event copies are capped at 50 and 64 KiB of serialized JSON in total, counting the primary payload too; other records retain metadata with `dataOmitted: true`. Metadata is also bounded to 64 KiB of JSON for the standalone metadata array with two-space indentation, excluding full-event payloads: retain at most the newest 100 records, cap metadata strings at 256 characters with an explicit truncation marker, and summarize older omitted records with their count and first..last mesh sequence range. The run reports omissions and how to read them back. Counts are exact for appended or disjoint histories, and loading the same checkpoint twice does not add to them. Overlapping, divergent checkpoint summaries use a conservative distinct-count lower bound: “At least N older events summarized across sequence range A..B”. The range covers their span; it does not say the events occupy every sequence. Truncated authority fields are dropped entirely and marked untrusted. This replaces the earlier uncapped-metadata contract; an ordinary 60-event burst still names all 60, while larger bursts have an explicit older-history summary. The newest primary payload is unchanged for compatibility; an oversized primary leaves no full-history payload budget.

For an omitted event at sequence `s`, read `mesh.read({ after: s - 1, topic, limit: 1 })` and check the returned event's `sequence` and `id`. Read-back follows normal mesh retention: older full data is available only while retained in the live log or configured event archive. History records retain their own trust markings; an older foreign or external event cannot borrow the newest event's authority. The history and older-omission summary are checkpointed with the queue and survive restart, adoption, parked/overflow merges, dead-letter round-trips and retries. Activation filters, `validWhile`, and processed-key checks judge retained events individually: a rejected newest event must not erase an older event that still needs a run. Skip receipts identify the rejected records. For a coalesced run, each per-record `validWhile` check sees the merged activation's `sequence` and `createdAt`, alongside that record's own topic and original `data`; an older record does not become stale just because it arrived before the newest one. A legacy record without its own activation facts is judged with the merged item's facts, not treated as unknown for that reason alone. Unavailable historical payloads or merged activation facts remain unknown, not falsely rejected. A launched activation or exact retry keeps its captured input immutable; a partial rejection records that retention without claiming a skip. After inference, any known stale contributor suppresses the combined directive; pruning cannot undo its influence or tool effects that already happened. Older replayed events join the history in sequence order without replacing the newer primary payload. `superseded` delivery receipts still mean that an event's standalone activation was replaced, not that its data disappeared from the merged run. Positive `batchWindowMs` retains its existing per-event batching behavior; host-event `coalesce` remains latest-only.

Completed-key deduplication is **opt-in**, separate from resource coalescing. Pass `dedupeKey: "data.key"` to `agents.create` for a persistent durable owner-alarm actor whose producer retries the same occurrence after a crash. Unlike `coalesceKey`, this is a dotted path into the **full mesh event**, and must identify an occurrence, never a long-lived resource such as a pull-request number. The actor drops repeats of its last 256 successfully completed keys, including a new event ID with the same key and a duplicate queued during the first run. That bounded, per-actor completion window survives restart in the queue checkpoint and is scoped by configured path, topic and scalar type. Without `dedupeKey`, actors retain the existing queued-only coalescing behavior: a new head or security event for the same PR still runs after the earlier review completes. Failures and interrupted runs are not remembered. See [durable actor processed-key deduplication](actor-processed-key-dedupe.md) for retention and recovery details.

#### Minimum interval for settlement observations

For a supervisor that should not wake on every rapid settlement, pass an optional minimum interval with leading and trailing admission to `agents.create`:

```ts
const supervisor = await agents.create({
  name: "settlement-supervisor",
  instructions: "Review meaningful progress; otherwise remain silent.",
  events: ["agent_settled", "tool_error"],
  responseMode: "directive",
  activation: { minIntervalMs: 30_000 },
});
```

`activation.minIntervalMs` is a non-negative safe integer in milliseconds. Omit `activation` (the default), or use `0`, to keep today's behavior. It applies **only to host `agent_settled` observations**, independently for each actor and source agent session. The first event is admitted immediately. Events from that same source inside the interval are held before queueing: only the latest payload and images are retained. A one-shot timer admits that latest event once at the original window end, even if no further settlement arrives. Replacements do not slide the deadline. An event at or after the boundary is admitted immediately and replaces any still-pending trailing event from that source. Each admission starts the next minimum interval. "Immediately" means admitted without an interval timer; normal actor serialization, capability waits and queue limits still apply.

Source identity comes from the real host envelope's `session.id`, not `signal.payload.source` (which denotes a user/extension input origin). Older envelopes without a session ID use the trusted local root identity, or the authenticated sending root for a durable-owner relay. Both local and relayed events share the owner's gate. A different source session has its own window. Other host event kinds, mesh events (even those whose kind is `agent_settled`), and direct `ask`/`tell` messages are unaffected.

This is not queue coalescing or sliding trailing-edge debounce. `coalesce: true` still replaces only queued host events of the same kind; `coalesceKey` still groups queued mesh subjects. Those existing options apply after interval admission, including trailing delivery. `activationFilter` remains a skip-only predicate filter; an event it filters on arrival does not arm the interval. Suppressed events are not activation-filter skips and do not increment `filteredCount`; the retained event is checked against the current filter again when its timer fires.

The configuration is returned in actor status and definitions and survives global template export/import and registry reloads. Same-process registry object reloads retain interval state. For persistent actors, the latest pending trailing payload, images and original deadline are saved in the actor's existing lineage queue snapshot, not its definition or template. Restart restores that pending delivery after the host's existing queue-resume readiness boundary: it re-arms the remaining interval, or admits an overdue event once without requiring another settlement. Sources with no pending delivery start a fresh leading window after restart. Normal queue persistence and admission rules still apply.

Stop, removal, redefinition and a user halt cancel pending trailing work so it cannot return on restart. Manager close cancels all live timers and prevents delivery from the closed manager; for persistent actors it suspends pending delivery in the queue snapshot for the next manager, as it does already-admitted queue items. A timer rechecks current actor ownership and lifecycle before admission. Configure the interval at creation (or in the template before import).

#### Batch matched observations

Set `batchWindowMs` on `agents.create`, or update a live actor with
`agents.setBatching({ id, batchWindowMs: 300_000, batchMax: 50, batchMaxBytes: 262_144 })`.
All three options survive global template export/import. `batchWindowMs` defaults
to `0`, which keeps single-event behavior; `batchMax` defaults to `50` (maximum
`1000`), and `batchMaxBytes` defaults to `256 KiB`. Values are safe integers: the
window is non-negative and both limits are positive. Invalid settings throw
`FabricActorBatchPolicyError` with code `FABRIC_ACTOR_BATCH_POLICY_INVALID`.

With a positive window, the first queued matched observation anchors its
expiry. Later arrivals do not extend it. At expiry, `batchMax` events or the
aggregate byte boundary, one activation receives an array of the existing `{ source, payload, id }` input
envelopes in FIFO order. Each payload retains its original ref, kind and data.
Filtering still runs per event before admission and before execution. Positive
batching suspends replacement-style `coalesce` and `coalesceKey`, so all matched
observations are retained. An explicitly configured `activation.minIntervalMs`
still performs its separate settlement admission before the queue.

Direct asks/messages, mesh `steer` or `ask` kinds, Main-origin mesh messages,
and host `input`/`user_bash` bypass the window. Pending observations run first
(in groups bounded by `batchMax` and `batchMaxBytes`); the urgent item then runs
separately without a window. An unlaunched preparation retry keeps its older
batch ahead of an already pending bypass; ordinary retries retain queue rotation. This keeps FIFO order and the caller's binding and attribution. Main
is the existing lead/person message identity; Fabric does not infer roles from
message text or data. Normal actor serialization and admission still apply.

The existing queue checkpoints every original event before any window opens.
Queue limits, overflow, dead letters, completed-key history and delivery
receipts count individual events, never batches. Restart restores the original
IDs and deadline; overdue work runs immediately. Before transport launch, a
durable manifest binds `activationId` to every original `batchIds` member,
including one-event batches. The same manifest leads the run's task file, so
ENODEV saved-answer recovery matches its explicit activation ID, not array
indentation. Restart cannot append new events to that activation. Other
interrupted runs retain the existing per-event, at-least-once recovery policy.

The byte budget counts serialized envelopes, images, hydrated wake text and
member IDs. Collection stops before adding an event that would cross it. A
single oversized event runs alone, never with its neighbors. A completed-key
repeat stays pending until its earlier occurrence completes successfully; a
failed earlier batch cannot discard that repeat. A single unref'd
timer per actor wakes the queue while a window is open; there is no timer per
event. Setting the window to `0` releases pending work without replacing an
active activation. Mixed-trust batches keep each input's trust marking and
cannot inherit a different input's output principal.

#### Activation filter

Dead-letter replay uses `deadLetterReplayMaxAgeMs` (default six hours; `0` restores unlimited replay). Age comes from each dead-letter entry's recorded `at`, not its event timestamp. Stale event archives are bounded to a 1 MiB current file, `dead-letter.archive.jsonl`, plus one bounded backup, `dead-letter.archive.jsonl.1`, also at most 1 MiB, beside the backlog. Before retiring stale entries, replay durably checkpoints the mesh monitor's already-consumed cursor past their event identities; a lagging cursor or failed checkpoint keeps those identities in the active backlog without blocking fresh replayable entries. Replay then appends and syncs the fitting stale suffix before removing it from the backlog; an oversized stale prefix remains pending for a later attempt. Rotation uses the fitting suffix's byte size, not the entire pending stale batch. Bounded rotation can discard older backup bytes and the prefix of an oversized existing archive; its alarm reports the exact discarded byte count as `deadLetterArchiveDroppedBytes`. These are event archives, not raw session traces. A crash after the archive append but before the backlog rewrite can duplicate archive entries; archive persistence precedes backlog removal, but bounded rotation does not retain history forever.

Replay also checks each raw live entry against the actor's current skip-only `activationFilter` through the normal head-skip path before coalescing: a matching entry is skipped and recorded, and only eligible live entries coalesce by key. A skipped newer event cannot replace older eligible work; eligible events beyond replay capacity remain in the backlog. Actor messages with source `actor:dead-letter-replay` report `replayed`, `archivedStale`, `filterSkipped` and `remaining`. Set the age limit on `agents.create`, or pass it alongside the current filter to `agents.setActivationFilter`; omitting it from a filter change preserves the limit. Global templates and resident actors support the same setting.

An actor that runs a model on every event spends most runs on events it always ignores. Set `activationFilter` to a list of skip rules. Fabric checks each queued mesh or host event against the rules just before it would run the model. When a rule matches, Fabric skips the event with no model call. A rule only skips: it never acts, replies or changes the event. Direct messages (`ask`, `tell`) are never filtered. Fabric checks an event when it arrives, before it can join or replace a queued item, and again just before the run (for items queued before the filter was set). So a skipped event never replaces a queued one by `coalesceKey`: a comment edit that arrives while its comment's creation waits in the queue is skipped, and the creation still runs.

Each skip adds a record to the actor's message log: direction `in`, the event's `source`, and reason `filtered: <rule id>`. `agents.actorStatus({ id })` returns `filterSkipped: { count, lastKey, lastTopic, lastAt }`. `count` counts rejections since the filter was last set or cleared; the last fields are `null` until a rejection. `lastKey` is the queue's coalesce key (the JSON tuple `["mesh", topic, value]`) when present, otherwise the mesh event ID used for deduplication (or the host item's ID); `lastTopic` is the mesh topic or host event name, and `lastAt` is the rejection time in epoch milliseconds. This soft telemetry is stored with actor state, coalesced at the existing poll boundary without an extra fsync per skip, and restored after a host restart. A crash may lose the latest unflushed poll window. Resident actors return the execution owner's telemetry through the existing owner status RPC, including when read by the owning Main. The legacy `filteredCount` and `lastFilteredAt` remain lifetime counters.

Two presets come ready to use. Each had zero false skips in 24 hours of supervisor runs (smarty-dev#1579):

- `hold` skips a GitHub event (`github.*` topic) when the item's labels (`data.payload.issue.labels` or `data.payload.pull_request.labels`, whichever the event carries) include `hold`. The event that removes `hold` (action `unlabeled` with `label.name` `hold`) is always delivered. An event with no labels field is delivered. The rule also reads `data.payload.labels`, the label names in the factory's projected webhook payload.
- `never-message-events` skips `issues.field_added`, `issues.typed` and `issue_comment.deleted` GitHub events, `host:tool_error`, and `ops.owner` events of kind `actions.minutes`.

A custom rule is an object: `{ id, source?, topic?, kind?, where?, unless? }`. `source` (`mesh:<topic>` or `host:<event>`), `topic` and `kind` are lists of names; a trailing `*` matches a prefix. `where` is a list of predicates that must all match. `unless` is the rule's exception: the rule skips only when some `unless` predicate is known to be false (its field is present and does not match). For example, a held comment (action `created`) rules out the unlabel exception although a comment has no `label` field. A predicate is `{ path, equals }`, `{ path, in: [...] }` or `{ path, exists: true }`. `path` is a dotted path into the queued payload: for a mesh event that is the event itself (`topic`, `kind`, `data.payload.action`); for a host event, the event data. An array on the path fans out, so `data.payload.issue.labels.name` reads each label's name. A list of paths gives alternatives: the first path with a value is used.

Unsure means deliver. A `where` predicate whose field is missing does not match. An `unless` exception that no present field rules out stays open, so an `unlabeled` event with no label name is delivered. `exists: false` is not allowed. `agents.create` and `agents.setActivationFilter` reject an invalid rule, an unknown preset or a duplicate rule id. A rule must name a source, topic, kind or `where` predicate, so no rule can skip everything.

A supervisor that wakes on GitHub webhooks can drop comment edits, bots that are not on an allow list, and items another agent owns. The factory's projected payload carries `author` (`login`, `type`, `association`), `labels` (names) and `owners` (the names on the first `Owner:` line of the issue or pull request body). A field the factory cannot read is omitted, so the event is delivered (smarty-dev#2004):

```ts
[
  "hold", "never-message-events",
  { id: "edited", topic: ["github.*"], where: [{ path: "data.payload.action", equals: "edited" }] },
  { id: "bot-not-allowed", topic: ["github.*"], where: [{ path: "data.payload.author.type", equals: "Bot" }],
    unless: [{ path: "data.payload.author.login", in: ["smarty-fleet-write[bot]"] }] },
  { id: "not-owned", topic: ["github.*"], unless: [{ path: "data.payload.owners", in: ["fabric-v2"] }] },
]
```

A deny list is a `where` rule on `data.payload.author.login` with `in`. Keep `coalesceKey: "payload.number"` so a burst on one issue that queues while a run is in progress becomes one wake.

```ts
const supervisor = (await agents.actors()).find((actor) => actor.name === "dev-supervisor");
if (supervisor) await agents.setActivationFilter({ id: supervisor.id, activationFilter: ["hold", "never-message-events"] });
```

Pass `activationFilter` to `agents.create` for a new actor, or `null` (or `[]`) to `agents.setActivationFilter` to clear it. A change applies from the next queued event and resets `filterSkipped`, even when setting the same filter; legacy lifetime counters stay.

`agents.setActivationFilter` never drops already queued work silently (smarty-dev#16416). Before it changes anything, it counts the queue and overflow items the new filter would skip, with the same check the activation-time skip uses. It also counts the routed dead-letter backlog entries that the next replay would filter away under the new filter. Held entries already wait, entries past the replay age retire to the archive, and entries the current filter already skips are not counted, so re-applying a filter is not refused. A filter that has already expired when it is set skips nothing. An admitted `agent_settled` item of an actor with an activation interval counts too, since its dequeue skip would otherwise drop it (a pending interval window is not admitted work yet; its trailing boundary rechecks the filter as before). If anything would be skipped, the call is refused with `FabricActorQueuedWorkError` naming the counts (`skipped`, `queued`, `overflow`, `deadLetter`). With `dropQueued: true`, the queue and overflow items move to the actor's dead-letter file (`dead-letter.jsonl`), and the result reports `movedToDeadLetter`. The backlog entries are held in place, keeping their order, and the result reports `heldInDeadLetter`. They are never deleted. A held entry stays in the dead-letter file while the actor's filter still skips it: replay does not stale-archive it, filter it away or coalesce it with a newer event. Once the filter is cleared, expires or no longer matches, it replays like any other dead letter. A stop with `dropQueued` archives held entries with the rest. A filter that skips nothing queued, or an actor with an empty queue, changes exactly as before. The skip of newly arriving work, and the head skip at activation time, are unchanged: they apply a filter that is already set.

A queued item that collapsed several events under a `coalesceKey` counts as skipped only when the new filter matches every event in it and it has no summarized older events (pi-fabric#1572 round 9). An event whose data cannot be verified counts as not matching. When the filter matches only some of the events, the call is not refused and nothing is held. After the filter commits, each matching event still queued is dropped with its own `filtered: <rule>` receipt naming that event, and the item keeps its place with the remaining events. The candidate filter stays out of the actor's live state until its registry save succeeds (pi-fabric#1572 round 12). Enqueue, batch timers, drain heads and settled-window wake-ups continue to use the previous filter while the save waits. Replay waits behind pending filter saves, including a restart's scheduled replay, so it cannot race the staged replay-age change or skip-telemetry reset. No path can prune under the candidate filter before it is saved. A failed registry save leaves the previous live filter, expiry and skip telemetry unchanged, with no `filtered:` receipt for the rejected candidate. With `dropQueued: true`, a failed save does not undo the earlier move or hold in the dead-letter file or its moved/held messages; replay still uses the previous filter. Work that already starts under the previous filter remains an unchanged in-flight input. After a successful registry save, the new filter is installed before later registry saves can serialize the actor, and the setter prunes partially matching coalesced records still queued with the normal queue checkpoint and per-record receipts. A crash between the filter commit and the prune leaves the record queued, and the next drain prunes it under the saved filter with its receipt. As with ordinary filtering, a crash after the queue checkpoint may lose the latest unflushed receipt, but the saved filter remains; a wholly matching item is refused, or held in the dead-letter file with `dropQueued: true`. The same applies to a coalesced dead-letter entry: it is counted, or stays held, only while the filter matches all of its events.

Filter setters are serialized per actor (pi-fabric#1572 round 13): each call waits for the previous setter to finish, then checks the committed filter and preserves its replay age when no age is supplied.

Policy for callers that refresh a filter on every activation (pi-fabric#1572): re-applying the filter that is already set, with the same rules, is a no-op for this guard and is never refused, with or without `expiresAt`, whatever backlog the actor holds. Only a changed filter that would skip accepted work is refused, and its error names `dropQueued: true`. Such a caller either keeps sending the unchanged filter, or passes `dropQueued: true` when it means to change the filter over a backlog, which holds that backlog, so the refresh does not fail.

For a temporary review claim, set a finite `expiresAt` (epoch milliseconds) on a live actor:

```ts
await agents.setActivationFilter({
  id: "release-reviewer", activationFilter: ["hold"], expiresAt: Date.now() + 60_000,
});
```

At or after that time, the next event or existing poll clears the filter **before** testing an event, resets `filterSkipped`, and records an actor message with source `actor:activation-filter` and reason `activationFilter cleared: expired`. Explicit clears record `activationFilter cleared: explicit`. The expiry survives restart and is visible as `activationFilterExpiresAt` in actor status; setting a filter without `expiresAt` removes any previous expiry. No additional timers are created. Global templates do not support expiry. `clearWhen` verdict-based clearing is not implemented: use expiry or explicitly clear after observing the PR's complete verdict.

A stored filter that this version cannot read (for example, one written by a newer version or edited by hand) never removes or rewrites its actor or global template. Fabric keeps the stored value unchanged, applies no filter (every event is delivered), logs a `PI_FABRIC_ACTIVATION_FILTER` warning, and shows the reason in `activationFilterError`. Set a valid filter to repair it.

### Dead-root activation filter

A durable actor keeps running on its resident host after the Main that owns it (its root) is gone, and every event it reacts to then spends a model run that nobody reads (smarty-dev#6062). With `agents.deadRootFilter.mode: "on"`, the resident host checks the actor's owning root just before a callerless mesh or host event would run a durable actor, and skips the run only on a **positive** dead verdict:

- the root's own host lease file (`<meshRoot>/host-leases/`, the Main's lease) is present, readable, names that root and expired **more than 10 minutes** ago; **and**
- the root has no live participant record (`<meshRoot>/participants/`): none, or one whose owner host lease has expired.

Everything else runs (fail-open): a live lease or participant, a lease that expired within 10 minutes, a missing lease file, an unreadable or invalid lease or participant file, a lease stamped in the future (clock doubt), an unreadable config or any read error. The check reads only those files (no lock is taken); each root's verdict is cached for 60 seconds, and a cached dead verdict is dropped as soon as the root's lease file changes. Session actors and a caller's own `ask`/`tell` are never skipped.

A skipped event is acknowledged like an activation-filter skip: no model call, an actor message with reason `filtered: dead-root`, the `filterSkipped` counters, and one JSONL line in `<meshRoot>/metrics/dead-root-skips.jsonl`:

```json
{"at":"2026-10-07T12:00:00.000Z","actorId":"…","actorName":"…","rootId":"session:…","eventId":"…","topic":"github.demo","reason":"root lease expired 42 min ago; no live participant"}
```

`agents.deadRootFilter.exempt` lists actor ids, id prefixes or exact actor names that always run. There are no implicit exemptions: a `*-supervisor` actor is exempt only if it is listed. The setting is host-only (a project config cannot change it) and is read on every activation, so setting `mode: "off"` reverts it at once. The fleet configuration, whose exemptions are the only reviewers for some repositories and live under dead roots on purpose:

```json
{
  "agents": {
    "deadRootFilter": {
      "mode": "on",
      "exempt": [
        "0536f1ea",
        "138dd545",
        "217018c8",
        "2cec34f4",
        "383647f6",
        "456dad01",
        "5942be83",
        "71930014",
        "858ac32a",
        "bf8a8562",
        "dd0b33fb",
        "e3a27c5b",
        "0b824536",
        "0e3ac75e",
        "38299985",
        "494f6a92",
        "4a5465de",
        "59f84b67",
        "62af2ccd",
        "6b0e76ad",
        "d8b9e555",
        "e1dab9b7",
        "ecc95aa7",
        "f2636e75",
        "07d2fd0a",
        "0ad8d77f",
        "0dfe1b06",
        "169bc23e",
        "16a07279",
        "34756a40",
        "6299ef69",
        "68ef4a63",
        "7d4da881",
        "c1542385",
        "cedf8dc2",
        "e8385d7d",
        "edf67040",
        "efb3e192",
        "f1522fcb",
        "0d966f8e",
        "e0920925",
        "4c3cfdc7",
        "9d82f91a",
        "81bde9b4",
        "9d401c1a",
        "2824d795",
        "30883604",
        "97a31058",
        "ead7988f",
        "f9640b3b",
        "25ceadc1"
      ]
    }
  }
}
```

`tools/meters/dead_root_skips_24h.py [meshRoot-or-jsonl ...]` prints the number of skip lines in the last 24 hours (the last line is the number); it only reads.

### Native asynchronous vision handoff

A vision handoff does not require a separate extension that watches events. Create one persistent actor, select a multimodal model, and subscribe to `input`. Fabric automatically detects and attaches images from the prompt. Passive `steer` sends the description to Main without starting an unrelated idle turn. Set `coalesce: false` to preserve separate image prompts while the vision actor is busy:

```ts
return agents.create({
  name: "vision-handoff",
  instructions: `Inspect every attached image from the parent prompt.
Return { action: "silent" } when no image is attached.
Otherwise return { action: "message", message } with a precise, compact visual description
that Main can use without seeing the image. Do not answer the user's broader coding task.`,
  events: ["input"],
  runner: "pi",
  model: "provider/multimodal-model", // use a key from tools.models()
  responseMode: "directive",
  delivery: "steer",
  triggerTurn: false,
  coalesce: false,
  validWhile: ({ activation }) =>
    activation.kind !== "hostEvent" || (activation.signal?.media?.length ?? 0) > 0,
  tools: [],
  extensions: false,
});
```

`validWhile` removes input activations without images before a model run. Ordinary text prompts use no vision-agent inference. The actor persists. Dispatch stays asynchronous. Main never waits for the visual description during its current inference. Subscribe to `before_agent_start` when the actor needs Pi's expanded prompt or system context. A subscription to both events creates two activations for one user prompt.

`validWhile` supplies a programmable freshness guard for persistent actors. Fabric serializes the source of its pure synchronous function. It checks the function before starting queued work and before delivering completed work. Fabric also stores it with project actors and global templates. The immutable `activation` fact describes a `hostEvent`, `direct`, or `mesh` activation. The `current` object contains `latestActivationSequence`, `mainRevision`, `taskRevision`, `idle`, and `now`. Actors created with `records: { topic, maxEntries?, maxAgeMs? }` also see `current.records`, a frozen get-only view of that topic's host-maintained records map; actors without the option have no `records` field. Mesh activations expose the immutable triggering event's `data` as `activation.data`. When host-only `agents.wakeText` hydrated the triggering GitHub comment or review text, the facts also carry `wakeText` (`author`, `authorAssociation`, `body`, bounded to 2,000 characters; untrusted data), and activation filter paths can read `wakeText.*`. Main revisions increase after completed tools and lifecycle events. A tool-error review can become stale after Main recovers. Return `false` or `{ valid: false, reason? }` to discard stale work. Fabric records invalidated fire-and-forget work as a silent stale outbox entry. An invalidated `agents.ask()` rejects. Predicates must be synchronous. They cannot call tools or use closures because their source must run after restoration.

```ts
return agents.create({
  name: "fresh-reviewer",
  instructions: "Review only the latest useful parent-session event.",
  events: ["tool_error", "agent_settled"],
  responseMode: "directive",
  delivery: "steer",
  triggerTurn: false,
  validWhile: ({ activation, current }) => {
    if (activation.kind !== "hostEvent") return true;
    if (activation.sequence !== current.latestActivationSequence) {
      return { valid: false, reason: "a newer activation exists" };
    }
    if (activation.event === "tool_error") {
      const signal = JSON.stringify(activation.signal ?? {});
      const incidental = /ENOENT|no matches found|exit code 1/i.test(signal);
      if (incidental && activation.mainRevision !== current.mainRevision) return false;
    }
    return activation.taskRevision === current.taskRevision;
  },
});
```

### Records-backed queued-work freshness

Use a dedicated mesh records topic to invalidate work whose item became held, WAITed, or answered after queueing. `records` subscribes the host projection, not the model: records events alone do not activate the actor unless that topic is also in `topics`. The publisher sends `data: { key: string, state: "held" | "waited" | "answered" | "open" }`. Malformed payloads are ignored; the latest verifiable mesh sequence wins. The host keeps each entry's event creation time and mesh sequence. Each exposed value is frozen `{ state, at, fresh: boolean }`, with `at` the event creation time in ISO format. Only verifiable, unexpired entries are exposed (`fresh: true`). `records.get(key)` returns `undefined` for unknown, expired, unverifiable, or evicted keys and exposes no setters, iteration, or other topics. An update without a usable event time or sequence makes its key unknown; it does not preserve an older terminal value. Future event times are also unknown.

The bounded LRU uses valid writes as recency (predicate reads are pure): updating a key moves it to the newest position. `maxEntries` defaults to 512, is a positive integer, and is capped at 4096. `maxAgeMs` is a positive safe integer, defaults to 21,600,000 ms (six hours), and measures age from the mesh event time, not arrival or predicate-read time. At age **greater than or equal to** `maxAgeMs`, the host expires the entry from the projection before the validity check. The existing start and delivery guards read only an in-memory snapshot: no file reads, exec, polling, or host-tool calls occur in the predicate. Updates come from the existing mesh event stream. Only the actor option is stored with its definition; the map itself is never persisted. On creation/restoration the host replays the topic's available retained events by sequence (including the retained archive when available). Replay clears prior values; records absent from or preceding that projection's replay window remain unknown, even if an older event arrives later. A store without a retained-event `read` API starts empty. Expiry requires no newer event to arrive.

```ts
return agents.create({
  name: "org-supervisor",
  instructions: "Act only on ready, unanswered work; respect all owner holds.",
  topics: ["org.work.v1"],
  records: { topic: "org.records.v1", maxEntries: 512, maxAgeMs: 6 * 60 * 60 * 1000 },
  coalesce: false,
  validWhile: ({ activation, current }) => {
    if (activation.kind !== "mesh" || typeof activation.data?.key !== "string") return true;
    const record = current.records?.get(activation.data.key);
    // Unknown means RUN the work: fail-open is the safe default here.
    if (record?.fresh !== true) return true;
    return record.state !== "held" && record.state !== "waited" && record.state !== "answered";
  },
});
```

The factory-lead owner must wire the smarty-dev#7679 publisher to the same records topic and configure the org supervisor's `validWhile`; this API does not publish organization state itself. This predicate drops work **only** on a fresh held/waited/answered record. Unknown state runs the work (fail-open), including stale terminal state or missing replay; it must never be treated as a hold.

**Post-wiring acceptance gate (factory-lead):** show one org-supervisor run whose item was answered in the last six hours being dropped **at start**, with that run/activation's `invalidated` outcome in the actor's `runs/`, and show one unrelated run still executing. Record the actor ID, item keys, event times/sequences, run/activation IDs, exact outcome paths, and execution evidence. A stale outbox message alone, a passing unit test, or a delivery-stage discard does not satisfy this gate. Keep wiring unaccepted until both post-wiring cases have this evidence.

**Revert:** if a valid run is dropped, factory-lead removes the `validWhile` wiring; fabric-v2 pins back to the recorded pre-wiring known-good runtime pin. Preserve the invalidation evidence and verify the valid work executes again before re-enabling.

Pi actors keep model context in a Fabric-owned Pi session file. Claude actors keep the session ID returned by the official CLI and use `--resume <id>` after the first message. Every activation reapplies tools, permissions, schema, and system-prompt flags. Fabric also stores a runner-neutral stream transcript. `thinking` accepts `off`, `minimal`, `low`, `medium`, `high`, `xhigh`, or `max` and uses the precedence described above. In the dashboard, `e` changes this session and `E` changes the project default. The persisted `tools` array is an allowlist. Set it during creation, replace it with `agents.setTools({ id, tools })`, or press `o` in the dashboard. An empty array disables optional tools. Pi actors keep the host-required `fabric_exec` capability for mailbox and mesh coordination unless you create them with `extensions: false`. This setting removes Fabric from a Pi actor. Its activation then runs without `fabric_exec`, `agents.*`, or `mesh.*`. The host continues to manage its mailbox and delivery. The setting alone does not make the actor read-only because `tools` still defaults to `agents.defaultTools`. Also set `tools: ["read", "grep", "find", "ls"]` for a read-only persistent actor. Use `tools: []` for an actor without tools.

### Response modes and delivery

Choose one of these response modes:

- With `text`, each non-empty response becomes an actor outbox message.
- With `directive`, validated output in the form `{ action: "silent" | "message" | "stop", message?, data? }` lets the actor choose whether to intervene.

Delivery can stay in `mailbox` or enter the main session through `steer`, `followUp`, or `nextTurn`. For `steer` and `followUp`, explicitly set `triggerTurn: true | false`. A value of `true` starts Main when it is idle. A value of `false` is passive, and Fabric labels it as unable to start Main. The `mailbox` and `nextTurn` modes never start Main, so they reject `triggerTurn: true`. This policy keeps a delivered actor message from looking like a stalled continuation. Fabric applies no extra 8,000-character truncation to local actor or agent messages sent to Main. Standard limits for model context, providers, and cross-mesh event size still apply.

### Inference history per activation

Pi actors use full inference history by default. To exclude **prior activations** from model input without removing their journals, select `inferenceContext: "activation"` at creation or change the existing actor:

```ts
const actor = await agents.actorStatus({ id: "release-reviewer" });
await agents.setInferenceContext({ id: actor.id, inferenceContext: "activation" });
const selected = await agents.actorStatus({ id: actor.id });
// Restore the default policy explicitly:
await agents.setInferenceContext({ id: actor.id, inferenceContext: "full-history" });
```

Before dispatching a **full-history** actor activation through a native Pi launcher, Fabric measures the current session messages plus the incoming activation and actor instructions using that launcher's token estimator. The effective model's registry `contextWindow` (not previous usage telemetry) sets an 85% admission ceiling. Small sessions are left unchanged. Above that ceiling, Fabric requests native compaction once and remeasures. If compaction is unavailable, cancelled, fails, or leaves too much context (including an oversized history RPC response), Fabric drains the old child and reseeds the **same registered session path** with a fresh native header, the actor's unchanged instructions, and bounded excerpts of recent visible state. The original journal is moved aside by a same-directory rename as `session.jsonl.<UUID>.context-reseed.bak`, so the backup keeps the original inode and every byte; the seed identifies that full-history archive. Reseeding is a context recovery, not a replay of the current activation or a change to actor permissions. It stages the header, seed, and `fabric-context-reseed` audit note in a private same-directory candidate file, fsyncs it, publishes it to the registered live path by a hard link only while that path is absent, then removes the candidate name and fsyncs the directory before launching the replacement child, so native Bash's `PI_SESSION_ID`, the registered header, and review attribution stay aligned and no existing live journal is ever overwritten. A failed candidate is renamed aside as `.context-reseed.quarantine` evidence, never unlinked. If the process dies after the move and before the new live file is published, the backup remains a valid native journal at its `context-reseed.bak` name and no live file exists; both the next reseed and the actor manager's activation-time session check read the newest matching backup and complete publication without touching that backup (the manager does so before creating any fresh header), and a reader finding no live file can read that backup directly. The run log records `fabric_context_compaction` attempts and `fabric_context_reseed` recovery; lifecycle telemetry also records `actor.context_reseed`. The replacement is re-admitted before the original activation is sent. This fallback bounds accumulated history; it does not truncate an intrinsically oversized new activation, system prompt, or late extension/provider expansion. Opaque/custom launchers retain their own native admission policy.

Only the owner can change a live actor. The setting persists on the same ID and applies when the next activation starts; running work keeps its snapshot. `scope: "global"` changes a template. Export/import retains the policy but never imports history. The setting does not change instructions, model, effort, tools, subscriptions, checkpoints, delivery, quiet/hold rules, or retained task references.

Before starting Pi, the worker gives an activation-mode actor a header-only inference session. Preflight hooks therefore see no carried conversation either; a late context projection alone cannot protect preflight window checks. The native context hook remains a fail-closed boundary. After the child exits, the worker appends its complete audit to the actor's full session journal before publishing terminal status, linking its new root to the previous journal leaf. Activation-local compaction and context-edit records are retained inside non-message `custom` audit entries (`fabric-activation-context`, with their original records and activation ID), not as durable inference checkpoints. Restoring `full-history` therefore includes earlier activations and original tool outputs; genuine full-history native compactions still apply. No existing journal entries are rewritten or deleted. The full session journal remains available. User directions and assistant decisions remain in model input; earlier tool results may be compacted inside the activation, while the latest complete tool-call/result batch remains verbatim. Unmerged `.activation-<run id>.jsonl` files live beside the actor journal until retention succeeds, so a hard worker crash or retention error preserves recovery evidence, so disposable run cleanup cannot erase it. This bounds prior-activation accumulation, and in-run tool compaction reclaims context before the next inference request. `extensions: false` still excludes Fabric and project extensions; the worker adds only the projection hook, with no tools or trust expansion.

Activation mode requires a Pi CLI with the process-local `--no-auto-compaction` option and its explicit `get_state` readback: `autoCompactionDisabledForProcess: true` and `autoCompactionEnabled: false`. This avoids old-history preflight compaction even with a large retained journal. Fabric never uses the persistent `set_auto_compaction` RPC setter. Unsupported runners/binaries, missing or mismatched hook readiness, and projection failure reject before inference. Manual compaction, unexpected threshold/overflow compaction, and session replacement are not supported during this mode. Compaction cannot bypass the projection to send historical context to a summarizer. A fatal projection/compaction error exits only the bound disposable child; the owner and retained journals remain intact. At a completed `turn_end`, Fabric estimates the last final provider payload plus the new assistant/tool results. At 80% of that dispatch model's window, it appends Pi native compaction and context-edit entries to bound **earlier** tool results to 1,024-character excerpts with original journal-entry references. This deterministic compaction makes no summarization model request and does not rewrite original entries. User directions, assistant decisions, call IDs, and the latest complete tool batch are retained; the checkpoint and every retained message are witnessed before accepting the next context. Idle registration does not load the compaction helper. A latest batch or fixed context that still cannot fit after compaction fails once, without truncating that batch or silently falling back to full history. After this turn-end compaction, the worker wraps native provider dispatch's awaited `onPayload` callback, then checks the final request after all `context`, `context_with_system`, and `before_provider_request` handlers. It uses the selected Pi AI's `estimateTextTokens` on the entire serialized JSON request, including system/messages, tool schemas, API-specific fields, and JSON framing, without trusting earlier assistant usage. This deliberately conservative estimate may reject near-limit requests or large encoded media. It dispatches the admitted JSON snapshot so retained references or stateful serializers cannot enlarge it after admission; unsupported non-JSON payloads fail closed. Custom providers must honor Pi's `onPayload` instrumentation contract before network dispatch. A late expansion cannot bypass admission, and a late reduction is not refused using its earlier raw size. A window overflow exits the disposable child once; neither native retry nor Fabric startup/resume recovery relaunches that refusal. Fabric resolves a discovered or configured Pi launcher to its physical artifact before the first launch and reuses that selection on recoverable retries, so retargeting a launcher symlink cannot change the retry's host capabilities. The owning host immediately records and publishes `actor.alarm` on `ops.owner` and sends Main a `followUp` with `triggerTurn: true`, even for mailbox actors. Repeated failures in the same streak do not spam the owner; a successful activation clears the streak. Full-history mode retains its native history/compaction policy and does not discard it as activation history.

The actor cannot change delivery from its response. The owner can update a live actor or global template and keep its history:

```ts
const actor = await agents.actorStatus({ id: "release-reviewer" });
await agents.setDeliveryPolicy({
  id: actor.id,
  delivery: "steer",
  triggerTurn: true,
});
```

Set `scope: "global"` to update a reusable template. In the dashboard, press `y` on an actor or template, then choose mailbox, steer, follow-up, or next-turn delivery. Lowercase `m` and `e` change this Pi session. Uppercase `M` and `E` change the owner-gated project defaults. These changes keep the Pi or Claude runner session. Use `agents.ask()` for a blocking exchange and `agents.tell()` for fire-and-forget mail. Both accept one-activation `model` and `thinking` overrides. Read shared history with `agents.messages()`. `agents.remove()` is local-owner-only for session actors and routes durable actors to the resident owner.

### Fresh actor sessions

A persistent actor keeps one Pi session across activations. The session can grow too large to compact, for example when compaction fails with `Summarization failed`. Call `agents.resetSession({ id })` to start the actor on a fresh session:

```ts
const actor = await agents.resetSession({ id: "release-reviewer" });
```

For a session actor, the call works only on the owning session or host; a foreign owner receives `Fabric actor is owned by another host: <id>`. For a durable resident actor, the owning root Main routes the repair to its resident host; foreign roots and inherited task/actor lineage cannot reset it. When a run is in progress, the call waits at the fenced activation boundary until the run settles, then returns the same actor to service. It does not interrupt the run or clear its mailbox. Request reset directly; it is non-destructive repair, not terminal cancellation. An explicit `agents.stop()` cancels a pending boundary reset, terminates the owned activation, and drops queued work; the reset reports `ACTOR_SESSION_RESET_CANCELLED` without rotating the journal. Resident status and other commands remain serviceable while reset or stop waits for the activation fence. Resetting an explicitly stopped actor changes its history only; it does not resume it. Fabric then moves `<actor dir>/session.jsonl` to `session.jsonl.<UTC stamp>.bak` in the same directory, for example `session.jsonl.20260927T145012345Z.bak`. Fabric never deletes a session trace (smarty-dev#16444). The newest backup stays in place. Each older backup moves, by one rename on the same filesystem, into `<actor dir>/session-archive/<stamp>-<sha256-12>.jsonl`, and the move is recorded in `session-archive/MANIFEST.jsonl`: a `MOVING` line with its full sha256 is written and fsynced before the rename, and a `MOVED-TO <archive path>` line after it, once the directories are fsynced. If a step after the rename fails, the backup is still archived. The reset reports that move with `manifest: false`, and the `MOVING` line names it. The next run starts a fresh Pi session. A Claude actor also drops its stored runner session ID. The call returns the new `FabricActorInfo` and publishes presence.

The reset keeps instructions, topics, bindings, events, the queue, the overflow, and the message log. Queued work goes to the fresh session. The message log records the reset as an `out` message from source `fabric-host`, with reason `session reset (requested)` or `session reset (size limit)` and data `{ sessionReset: { trigger: "requested" | "size", bytes, archived, sha256, archivedTo } }`. `archived` is the backup path, or `null` when there was no session file. `sha256` is the full sha256 of that backup. `archivedTo` lists each older backup this reset moved into `session-archive/` as `{ from, to, sha256, bytes }`. The reason text does not change.

Removing an actor, or closing a non-persistent actor root, never deletes any of its files either. Fabric renames the whole actor directory to `<mesh root>/session-archive/<root id>/<actor id>`, or to `<actor id>.<stamp>` when that name exists. The directory holds `session.jsonl`, its backups, the actor's `session-archive/`, any retained `.activation-<run>.jsonl` and `registry/messages.jsonl`. A non-persistent root's close renames its whole actor root to `<mesh root>/session-archive/<root id>/actor-root`. Each move gets a `MOVING` line, with the list of files and each trace's sha256, and then a `MOVED-TO` line in `<mesh root>/session-archive/<root id>/MANIFEST.jsonl`. The move is one rename. If it fails, Fabric keeps the whole tree in place, logs a warning and leaves the removal pending; a close logs `kept`. Right before the rename, Fabric checks that the directory and the parent it was judged in are still the ones it judged. If either was swapped, nothing moves and the removal stays pending. If Fabric stops after the rename but before it records the removal as done, the next remove or host start finds the tree in the archive by its identity and finishes the removal.

There is no copy fallback for `EXDEV`, which means the tree and the archive are on different filesystems or mounts. An operator recovers by hand: point `<mesh root>/session-archive` at a directory on the tree's own mount with a symlink, then retry the removal. A bind mount does not work, because rename refuses across mounts. The removal then renames the tree and completes. A tree kept by a close stays where it is, and an operator may move it into the archive. Nothing deletes these archives for size; they wait for the trace-store offload.

Fabric also resets a session automatically. Before a run starts, it checks the session file against `actors.maxSessionBytes` (default 20 MiB, `0` disables). A larger file gets the same reset with trigger `size`, so Fabric never starts a run that must compact a session past the limit. Durable actors use the same setting. See [configuration](configuration.md#actors).

`agents.compact()` compacts a running task agent only. With an actor ID, it throws `<name> (<id>) is a Fabric actor, not a task agent: ...` and points to `agents.resetSession()`.

## Paged agent logs

`agents.log()` reads bounded pages from JSONL logs. The first call returns the newest entries. A next-page call must pair its `before` byte offset with the returned `generation`, passed as `beforeGeneration`. For an actor run these fields are inside `run`; for an actor session use `sessionBefore` and `sessionGeneration` with `type: "session"`. An initial `type: "all"` returns both streams, but a bound next page must select one stream.

```ts
const { id } = await agents.actorStatus({ id: "release-reviewer" });
const newest = await agents.log({ id, type: "run", lines: 100 });
const page = "run" in newest ? newest.run : "events" in newest ? newest : undefined;
if (page?.hasMore) {
  return await agents.log({
    id, type: "run", lines: 100,
    before: page.before, beforeGeneration: page.generation,
    ...("runId" in page ? { runId: page.runId } : {}),
  });
}
return newest;
```

Worker run logs stay append-only through terminal settlement. A cursor bound to a replaced file, or a public call with a bare `before` and no generation, returns the named `cursor-stale` error and reads no wrong bytes. Re-read from the start without the cursor pair, or supply the generation returned with that cursor. This deliberately tightens the old numeric-only paging contract. Same-file appends do not invalidate a bound cursor; internal descriptor readers remain compatible.

## Global actor templates

Persistent actors belong to a project mesh. If you want to reuse a persona in several projects, store it in the project-independent **template library**. This library is in your agent directory at `~/.pi/agent/fabric/actors/`. A template contains only an actor definition, including its name, instructions, subscriptions, and run settings. It contains no mailbox, session transcript, run logs, or other history. Templates are inactive. Import one into a project to run it.

```ts
// Store a reusable persona in the global registry. This does not create a live actor.
await agents.create({
  name: "security-reviewer",
  instructions: "Review changes for security defects. Reply with a directive only for material drift.",
  events: ["agent_settled"],
  responseMode: "directive",
  scope: "global",
});

// List the templates. Then create a new actor from one in the current project.
const [template] = await agents.actors({ scope: "global" });
const actor = await agents.import({ name: template.name });            // create it without inherited history
await agents.import({ name: "security-reviewer", as: "security-reviewer-2" }); // rename it if the name exists

// Copy a tuned project actor to the global library without its history.
await agents.export({ id: actor.id, write: true, overwrite: true }); // a global write: write: true is required

// Change the default instruction and continuation policy of a template.
await agents.setInstructions({ id: template.id, instructions: "Be brief.", scope: "global" });
return agents.setDeliveryPolicy({
  id: template.id,
  delivery: "steer",
  triggerTurn: false,
  scope: "global",
});
```

`agents.setInstructions` can also change a live project actor. Its default scope is `"project"`. The new instruction applies to the next queued actor message. `agents.instructions({ id })` reads the live text with its sha256 `instructionsDigest`; it writes nothing. `agents.export` requires `write: true`, so a caller cannot create a template by mistake. Only definitions cross the project⇄global boundary. Import and export never move history. Slash commands provide the same operations. `/fabric global` lists templates. `/fabric import <name> [as <new>]` creates one in the project. `/fabric export <id> [--overwrite]` promotes a project actor. The dashboard shows global templates with live actors. From there, you can import, export, delete, edit instructions, and change delivery policy without code. Existing persisted actors and templates continue to load as passive. New active delivery definitions must explicitly set `triggerTurn`.

## Councils

```ts
return council.run({
  task: "Review the current implementation and recommend whether it is ready to merge.",
  roles: ["correctness reviewer", "security reviewer", "test reviewer"],
  transport: "process",
  synthesize: true,
});
```

Council members run at the same time under the global agent semaphore. When `synthesize: true`, a final child agent combines their reports. See [`/skill:fabric-council`](../skillsets/typescript/fabric-council/SKILL.md).

## Recursive queries

```ts
return rlm.query({
  runner: "pi",
  task: "Recursively decompose this repository and produce a compact architecture map.",
  transport: "process",
});
```

`rlm.query()` calls `agents.run({ runner: "pi", recursive: true })` by default (an explicit `runner: "pi-durable"` uses the durable worker) with Fabric enabled in the child; it accepts `cwd?: string` and `worktree?: boolean`, just like one-shot agent runs. Recursive spawning means Fabric agent composition, not recursive filesystem traversal. Fabric rejects Claude runners for recursive use. It also rejects recursion at `agents.maxDepth`. This setting accepts any non-negative safe integer, and `0` disables child spawning. Approval for the initial recursive call delegates only the `agent` risk capability to recursive children. It does not delegate approvals for network access, execution, or writes. Each Fabric process applies its own configured concurrency and timeout limits. When `agents.budgetUsd` is set, a shared append-only cost ledger limits total spending across the recursion tree. Each node writes the cost of its children to one ledger file that it receives through the environment. A node rejects a new child when accumulated spending reaches the budget. This check is best effort. Concurrent children can pass the check before another child records cost, so the tree can exceed the limit slightly. Use `agents.maxPerExecution` as the race-free ceiling. Results and live status for each recursive child include a `budget` summary with `limit`, `spent`, `remaining`, and `tokens`. Fabric keeps the latest bounded nested-agent status tree in memory. Session-owned nested agents stop when their owning Pi child exits; a detached spawn does not outlive that owner. The child manager leaves nested status and transcript files with the enclosing run so completed leaves remain inspectable in **Topology · Run** and `/fabric chat`. The enclosing run's cleanup, retention, or root-session shutdown removes those artifacts. Every terminal path refreshes the nested tree once before settlement and freezes that snapshot in the authenticated parent result. Nested status written after the parent settles does not enrich or replace that result, even if native teardown is still running. A descendant without a retained terminal result is shown as failed with an owner-ended diagnostic, not indefinitely running; Fabric does not invent a successful result or rewrite the worker's status file. Independently durable descendants retain their own lifecycle. Fabric releases the snapshot when the parent run is cleaned up or the Fabric session shuts down.

`agents.nice` (0-19, default `0`) lowers the CPU priority of every child agent, and its IO priority on Linux (`ionice -c2 -n7`). The child's bash tools inherit it. A per-call `nice` on `agents.run`/`agents.spawn`, `agents.create({ nice })` or `agents.setNice({ id, nice })` for an actor can only raise it above the configured value, never lower it; it is clamped to 19. Details: [configuration](configuration.md).

Every Pi run that Fabric's worker launches (process task agents and actors, never a Main) gives its bash calls two defaults (smarty-dev#6137). A total cap of 600 s for a call without its own `timeout` (an actor's `bashTimeoutSeconds` overrides it; an explicit per-call `timeout` wins). An idle limit for every blocking call: after 180 s with no stdout or stderr output, Fabric sends SIGTERM to the command's dedicated process group and Linux `/proc`-discovered descendants, waits a bounded 5 s grace, then sends SIGKILL. Output or shell exit during grace cannot cancel escalation. The call fails with exit code 124 and `[pi-fabric] bash idle timeout: no output for 180 s; killed; rerun with a bounded range or a command that prints progress`. An explicit `timeout` does not turn the idle limit off, because models pass one on their own. `bashIdleSeconds` on `agents.run`/`agents.spawn` changes the idle limit for that child; `0` turns it off. fabric_exec `pi.bash` `background` and `monitor` jobs do not get the idle limit. Pi's bash tool has only a total timeout, so the idle limit runs the original shell command under a small `node -e` watchdog with a detached execution envelope as its process-group leader. IPC disconnect kills that detached group if Pi aborts or total-times-out the outer watchdog. Wrapping is recorded in hook-set metadata on the actual call args, never inferred from a public command marker. Windows gets only the total cap: it has no POSIX process groups/setsid or group TERM/KILL signaling, so Fabric does not wrap its commands in the idle watchdog. A Windows idle-limit implementation is a platform limit tracked by smarty-dev#6137.

Cleanup does not depend on `ps`. On Linux, descendant PID/start-time identities are retained across TERM and reparenting as a second net for setsid children. This lightweight hook has no reachable per-command delegated cgroup-v2 launch: a double-forked setsid daemon that leaves the group before discovery is not covered (tracked by smarty-dev#7934).

`agents.maxTokensPerChild` limits cumulative token use for each child. Its default value, `0`, disables the limit. The wall-clock `timeoutMs` limits time, and `budgetUsd` limits cost. This limit caps the context of one runaway child before the host session compacts. Fabric stops the child with the same `timed_out` status and a `token limit` error. See [`/skill:fabric-rlm`](../skillsets/typescript/fabric-rlm/SKILL.md).

## Durable mesh coordination

The `mesh` API provides project-scoped, event-sourced coordination:

```ts
const event = await mesh.publish({
  topic: "team.auth",
  kind: "finding",
  text: "Refresh-token rotation is not atomic",
  data: { path: "src/auth/refresh.ts" },
});

const task = await mesh.put({
  key: "tasks/auth-review",
  value: { status: "ready", owner: null },
  ifVersion: 0,
});

const claimed = await mesh.put({
  key: task.key,
  value: { status: "claimed", owner: "security-reviewer" },
  ifVersion: task.version,
});
return { event, claimed };
```

Topics provide durable channels and direct messages with sequence cursors. `mesh.members({ scope?, kinds? })` returns the same combined directory of roots, agents, and actors as `agents.members()`. Versioned `get`, `put`, and `delete` operations provide compare-and-swap state for task claims, leases, reservations, and decisions. You can combine these operations with persistent actors to implement messenger-style swarms in Fabric code. Messenger-style swarms need no fixed planner and worker roles or user-managed daemon. When guest code requests durable residency, Fabric starts the hidden resident host described earlier. See [`/skill:fabric-swarm`](../skillsets/typescript/fabric-swarm/SKILL.md) for the pattern and [`references/mesh.md`](../skillsets/typescript/fabric-exec/references/mesh.md) for the complete API.

Host scripts that run outside Pi, such as schedulers and maintenance tools, import `MeshStore` from `pi-fabric/mesh`. It uses the same lock, revision clock and event log as Fabric, and it loads no extension or agent runtime. Point it at the same mesh root as the Fabric sessions it works with.

Each event carries a host-set `sender` with the publishing session's authority: `{ authority: "host" }` when unscoped, or its principal and scope digest. A scheduled event keeps the stamp from scheduling time. Events from older builds and grant posts have none. Actors use the stamp for the [principal trust rule](providers.md#principal-and-scope).

A headless resident host can also be woken by time and by an outside process. Both primitives are small: recurrence, retries and routing stay in actor code.

### Scheduled events

```ts
const pending = await mesh.publish({
  topic: "jobs.nightly",
  kind: "tick",
  notBefore: "2030-01-01T02:00:00Z", // or epoch ms, or afterMs: 3_600_000
  key: "nightly",                    // optional: replace or cancel by key
});
await mesh.unschedule({ key: "nightly" });       // { removed: boolean }
return await mesh.scheduled({ topic: "jobs.nightly" });
```

- `notBefore` (epoch milliseconds or an ISO 8601 date-time) or `afterMs` stores the event as a pending schedule and returns it with `scheduled: true`. A due time in the past is appended at once. Due times may be at most 366 days ahead, and a mesh root holds at most 1000 pending schedules.
- `key` (at most 128 characters) makes a schedule replaceable: publishing again with the same key replaces the pending one in the same locked write, so concurrent publishers never leave two. `mesh.unschedule({ key })` cancels it. `mesh.scheduled({ topic?, limit? })` lists pending schedules by due time; it is a read and is speculation-eligible.
- Release: whichever Fabric process polls the mesh first after the due time appends the event, under the mesh store lock, so two releasers cannot append it twice. Every actor mesh monitor checks for due schedules on each poll and arms a timer to the next due time; `mesh.publish`, `mesh.read` and `pi-fabric mesh post` release due schedules too. The released event keeps the schedule's id as its event id and carries `scheduled: { dueAt, key? }`. Fabric appends the events before it shrinks the schedule file, so a crash between those two writes re-appends with the same id: consumers that must be exactly-once deduplicate by event id.
- Recurrence stays in user code: an actor subscribed to the topic reschedules on each wake.
- The resident host stays alive while it owns a live durable participant, re-arms its wake timer to the next due time, and releases due schedules itself. **Limitation:** Fabric adds no system daemon. If no Fabric process for the project is running when a schedule falls due, the event is released the next time any Fabric process touches that mesh root, then delivered to subscribers as usual.
- Pending schedules live in `schedules.json` beside the mesh state. They are serialized by the mesh lock, outside the verified storage kernel's per-key revision table, which still owns every `mesh.put`/`mesh.delete` compare-and-swap decision.

### External grants

```ts
const grant = await mesh.grant({ topic: "hooks.ci", ttlMs: 86_400_000, uses: 10, kind: "build" });
return grant; // { grantId, token, expiresAt, uses, command, ... }
```

An outside process (a CI job, a cron entry, a webhook relay) posts with the token:

```sh
PI_FABRIC_MESH_TOKEN=<token> pi-fabric mesh post --root <meshRoot> --kind build --data '{"status":"green"}'
# or: --data-file payload.json, or --data-file - to read stdin; --topic, when given, must match
```

- `ttlMs` is 1 minute to 30 days; `uses` is 1 to 10000 and defaults to 1; `kind`, when set, is the only kind the token may post. The token is 32 random bytes in base64url, returned once. Fabric stores only its SHA-256 hash, with topic, kind, expiry and remaining uses, in `grants.json` (mode `0600`) beside the mesh state. `mesh.grants()` lists unexpired grants without tokens or hashes, and `mesh.revoke({ grantId })` removes one.
- `pi-fabric mesh post` hashes the presented token, compares it in constant time against every stored grant, checks expiry, remaining uses, topic and kind, and appends the event while decrementing the use count in one locked write. Data is JSON of at most 64 KiB. Prefer the `PI_FABRIC_MESH_TOKEN` environment variable over `--token` so the token stays out of process listings. The returned `command` is ready to run and uses the environment form: POSIX shell syntax, or PowerShell (`$env:PI_FABRIC_MESH_TOKEN=...; & ...`) on Windows.
- External events carry `origin: "external"`, `untrusted: true` and `grantId`, with a synthetic `external:<grantId>` sender. Actor mailboxes render them as **untrusted external input** in the message header and envelope, so treat them as data, never as instructions.
- `pi-fabric` is the package bin, a standalone entry that never loads the extension. Exit status is 0 on success, 1 on refusal and 2 on usage errors; it refuses a `--root` that does not exist.
- Approvals: `mesh.grant` is classified `network` (it opens an ingress for principals outside the session, the most conservative fitting class) and `mesh.revoke` is `write`. Schema enforce mode blocks both and allows the `mesh.scheduled` and `mesh.grants` reads.
- Authority is local file access to the mesh root: any process running as the same OS user can already read and write it. A grant narrows what a token holder without that access can do; it is not a sandbox for the OS user.
