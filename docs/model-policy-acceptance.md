# Model-policy public-path acceptance (#2490 / PR #222)

## Pre-merge reproducible CLI proof

Build first, then run in a clean environment with a disposable HOME and TMPDIR:

```sh
bun run build
env -i PATH="$PATH" HOME="$TMPDIR/offline-home" TMPDIR="$TMPDIR" \
  node scripts/probe-model-policy-cli.mjs dist/index.js "$TASK_OUT/native-after"
```

The probe starts the **real Pi CLI in RPC mode**, loads the candidate compiled
Fabric extension, and uses actual Fabric worker processes, actor activation,
public TypeScript `fabric_exec` calls, and native `get_state` admission. Only
inference is synthetic: `tests/fixtures/model-policy-cli-provider.ts` registers
an offline keyless deterministic provider. No credentials, factory installation,
or network inference are required, read, or claimed.

The host config deliberately sets a **denied** `agents.model` and LOW effort.
Main starts on the allowed model at MAX. A task parent and an actor parent each
spawn a depth-2 child without model/effort overrides. The probe checks native
model and effort in both Main RPC state and every worker's independent
`get_state` response, as well as pre-prompt native session-change receipts.
It also catches public `agents.spawn` and `agents.create` denials, asserting the
fixed `FABRIC_MODEL_DENIED` code, unchanged task and actor registries, and no
denied worker prompt. Every actual run is awaited, the actor is removed, and
Main closes stdin and waits for its CLI to exit before deleting scratch state.

Retained output: `command.json`, `events.jsonl`, `public-tool-result.json`,
`guest-value.json`, `main-get-state-before.json`, `main-get-state-after.json`,
`native-state-receipts.jsonl`, `summary.json`, `stderr.log`, and `runs/` (including
native RPC admission responses and final status files). Pass another compiled
entry point as the first argument to compare the original head. On
`1970decefee3e04bb35b4abe444279e3f54c4f5e` the same CLI probe fails because the
public guest catches a denied error without `code`; inheritance itself already
works. The missing-evidence review finding is not a distinct behavioral bug.

## Model class table probe

`agents.modelPolicy.classTablePath` has its own real-CLI proof in the same style:

```sh
bun run build
env -i PATH="$PATH" HOME="$TMPDIR/offline-home" TMPDIR="$TMPDIR" \
  node scripts/probe-model-class-policy-cli.mjs dist/index.js "$TASK_OUT/class-table"
```

The probe starts the real Pi CLI in RPC mode with the compiled extension and the offline keyless provider. The `configured` session points the host `fabric.json` at a temporary table and checks, through public `fabric_exec` calls:

- refusals with `FABRIC_MODEL_CLASS_DENIED`, each one line naming the table file and the exception to add: no class, unknown class, model and thinking outside the row, an expired exception, and the model Fabric substitutes through `agents.modelPolicy.fallbackModel` when it lies outside the row. They cover `agents.spawn`, `agents.run`, durable `agents.spawn` (refused by the resident host) and `agents.create`, plus a spawn made by an actor activation. Task and actor registries are unchanged afterwards and no refused prompt reaches a model;
- admissions: an in-row task, a task admitted by a current exception, a task launched on the fallback model, a durable task, an actor activation and that activation's own child. Every run record on disk carries `modelPolicy` with the version, verified canonical digest, class and row, and `modelPolicy.dispatched` names the model and effort at the provider boundary. Only the exception run carries `modelPolicy.exceptionLink`.

`bunx vitest run tests/model-class-dispatch.test.ts` exercises the real worker and an offline provider that records which calls reach its stream callback. It covers in-session switches, an extension redirect after a 503, virtual routing, and same-pair retries. Set `FABRIC_TEST_PI_NATIVE_FALLBACK_CLI` to a Pi `dist/cli.js` that supports `retry.fallbackModel` to run the native fallback case too.

The `unconfigured` session uses the same host without the setting: a request with no class and a request naming an unknown class both run, and no record carries a `modelPolicy` receipt. A workspace `.pi/fabric.json` that tries to set the path does not change the result.

Separate sessions exercise four invalid inputs: a missing `floors` object, a missing required floor even with a recomputed digest, a changed floor with a stale digest, and a live exception with a non-URL link and a recomputed digest. Each must refuse with `FABRIC_MODEL_CLASS_DENIED` and leave no worker record or worker inference.

Retained output per session: `command.json`, `events.jsonl`, `public-tool-result.json`, `guest-value.json`, `run-records.json`, `native-state-receipts.jsonl`, `stderr.log`, `runs/`, `profile/` and `workspace/`, plus a top-level `summary.json`. The probe waits for Main and the resident host to exit before it deletes its scratch state.

## Local creation cancellation (#3115)

Public session `agents.create` and `agents.import` commit after asynchronous
validation and predecessor cleanup, immediately before the new actor directory
and runnable/subscribed state are created. A synchronous commit hook registers
the allocated actor ID before these effects. Cancellation while registry or
presence publication is pending returns the existing host-originated
`residentOutcomes` receipt with `state: "committed"`, `operation: "createActor"`,
the actor ID and the local `ownerHostId`. The error also names the ID and warns
against retrying or reassigning the work. Publication may complete after the
caller's observation ends; reconcile with `agents.actorStatus` and use the known
ID to stop or remove the actor. Pre-commit cancellation retains safe rejection;
an uninterrupted call returns its normal actor handle without an uncertainty
receipt.

The public guest regression in `tests/agents-provider.test.ts` holds real
registry and mesh locks for create/import, cancels via Escape, deadline and
provider revocation, and checks receipt identity, eventual publication, public
cleanup and uninterrupted controls. The regression uses cross-platform
filesystem locks without a platform skip; native Windows execution remains a
`windows-latest` CI check. `tests/actor-manager.test.ts` checks the synchronous
boundary and preservation of the pre-commit fences.

P3's installed-policy adoption is deferred from this source-only fix: applying
trusted factory policy, replacing fleet resident owners and obtaining an
independent installed audit require authorized host access outside this lane.
The installation-only gate below remains required before broad adoption. Owner:
**fabric-v2** for the reviewed artifact and resident-generation evidence;
**dev-lead** for trusted factory adoption and the independent audit. The library
deny-list default remains unchanged. No installed-policy or fleet PASS is claimed.

## Installation-only owner gate (not satisfied by the offline probe)

Owner: **fabric-v2** for the reviewed Fabric release, **dev-lead** for trusted
factory policy adoption and the independent installed acceptance audit. No fleet
or installed-policy PASS is claimed before this gate. Complete before broad
adoption; stop rollout if any receipt below is missing or fails.

1. Record reviewed final commit, published version/artifact digest, installed
   artifact digest/version, factory policy generation, host/profile identifiers,
   and the rollback generation. Confirm the trusted host's deny list contains
   `cliproxyapi/gpt-6-astra` and `cliproxyapi/gpt-6-sol`, with replacement
   `cliproxyapi/gpt-6.1-sol`; a workspace cannot erase or change those keys.
2. In a disposable **installed** Pi session, capture its command, native parent
   model/effort, allowed Sol/MAX task and actor controls, and their spawned
   children's independent native `get_state` model/effort receipts. Compare
   children to the actual parents, not a requested handle alone.
3. Through normal installed `fabric_exec`, record explicit/alias/default denials
   for both spawn and create, `FabricModelDeniedError` + `FABRIC_MODEL_DENIED`,
   #2236/replacement text, before/after task+actor registries and run directories,
   and absence of a denied worker/task. Check both banned models. Check in-place
   Prewalk (including auto-arm) cannot switch Main or queue an executor turn.
4. Existing resident owners capture configuration: replace/restart affected
   resident owners as well as Main and children. Record old/new owner generation
   and repeat denied/default probes against the new durable owner. A Main reload
   alone is **not** this check; do not silently grandfather stale owners.
5. Retain role-default agreement with the adopted factory generation, exact
   commands and non-secret outputs, worker/actor cleanup receipts, and independent
   `ACCEPTANCE_AUDIT: PASS`. Do not use a source-level mock or the offline provider
   as evidence of fleet model-provider/config adoption.
6. Revert/abort condition: any denied model is admitted, any native child
   model/effort differs from its admitted parent without an explicit override,
   a stale owner remains, or cleanup/rollback cannot be confirmed. Quiesce the
   disposable runs and stop broad rollout; restore the recorded prior reviewed
   Fabric/factory generation and replace its resident owners. Keep the host deny
   policy and fail-closed per-request refusal in place (no silent family fallback).
   Re-run denied calls plus an allowed control, record rollback version/digest,
   native state and cleanup evidence, and leave #2490 open until a new independent
   installed audit passes.
