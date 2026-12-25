# Mesh bridge (v1)

`bin/mesh-bridge` links the Fabric mesh of this host (the hub, Dev1) to the mesh of one remote host
over an ssh stdio transport (smarty-dev#2004). Each host keeps its own mesh; the bridge republishes
existing events and mirrors root presence. The additive publish-receipt hello capability reports destination append timestamps; older peers keep the existing publication RPC.

## What crosses

- `fabric.control.command` and `fabric.control.ack`, well-formed `fleet.work.<name>` topics,
  `ops.owner` with kind `pr.wake`, the session-addressed delivery-age and legacy-baseline
  alarm/recovery events, `bridge.release.alarm`, and the versioned `fabric.alarm.bridge-stall`
  alarm when addressed to a canonical live session on the other side. A legacy peer without an
  acknowledged complete presence baseline is paged after more than two minutes using monotonic
  elapsed time; a transient publish failure is retried after one second, alarm/recovery publishes
  are bounded to 15 seconds, and an acknowledged complete baseline emits recovery. Partial-presence-capable
  peers are not paged; without a configured mesh-alarm recipient the structured mesh-outage journal
  records the episode. A well-formed work topic is at most 128 characters of dot-separated,
  non-empty ASCII segments of `[A-Za-z0-9_-]` (a dot-led repo such as `.github` is the one
  exception), so every work topic that crosses also passes the mesh's and `mesh_answers`' topic
  pattern. `fleet.work.`, `fleet.work..1`, `fleet.work.a..b.1`, a trailing dot, NUL, space,
  lookalike or other non-ASCII character does not cross to anyone.
- For bridged `fabric.control.command` and `fabric.control.ack` events, each direction samples
  origin `createdAt` through the destination's durable append timestamp, plus the destination RPC
  receipt latency. It logs one event-driven line per nonempty minute:
  `bridge delivery-age v1 peer=<peer> minute=<RFC3339-UTC> toRemote count=<n> deliveryP50Ms=<ms|none> deliveryMaxMs=<ms|none> ackP50Ms=<ms|none> ackMaxMs=<ms|none> cursorLagSequences=<n> cursorLagSeconds=<s> toLocal ...`.
  The hub also logs one line per link for each minute with a presence pass:
  `bridge presence-pass v1 peer=<peer> minute=<RFC3339-UTC> passes=<n> ackP50Ms=<ms|none> ackMaxMs=<ms|none> installMaxMs=<ms> ingressOffered=<n> renewed=<n> skippedExpired=<n> retained=<n> failed=<n>`.
  `ackMs` is the remote mirror round trip. `installMaxMs` is the hub's own install, from its call
  (after the remote presence read and the pass's planning) to its completion. `renewed` and
  `skippedExpired` count the hub's own lease effects (lease files written, and expired renewals
  skipped). `ingressOffered` counts the leases offered to the ingress lane, not confirmed writes.
  `retained` counts the remote ACKs that reported an elided renewal.
  A pass that straddles a minute boundary can count its ACK, install and settle in different minutes, so a
  line can show `passes=0` alongside an ACK or install.
  An `ackMaxMs` over 7.5 s is the early warning that a disk is too slow for the 15 s freshness; the
  lease alarm fires only after 45 s.
  Cursor lag is sampled from the source head minus that direction's persisted cursor, with age in
  seconds from the oldest sampled event. A delivery age over 30 seconds, an RPC receipt latency
  over 30 seconds, or a command appended after its `deadlineAt` emits one `ops.owner` alarm per
  directional episode and one recovery event after timely traffic resumes. This signal does not
  set bridge stall state, withhold `WATCHDOG=1`, close the link, or exit. Peers that advertise the
  additive `publishReceipts` hello capability provide exact append timestamps; older peers retain
  their original publish response shape and the bridge uses receipt time as the append-time fallback.
- From the remote to the hub only: a work topic of the exact form `fleet.work.<repo>.<n>` (a
  non-empty repo of `[A-Za-z0-9._-]`, not `.` or `..`, and a decimal number with no sign or leading
  zero) and the allow-listed `ops.owner` kinds, addressed to the hub factory's role, the exact
  string `to: "factory"` (smarty-dev#9352). The factory on the hub reads these by topic; the event
  lands on the hub's mesh on the same topic with `to` unchanged. `fleet.work.`, `fleet.work.<repo>`,
  `fleet.work.inbox-receipts`, `factory-lead`, `factory` with a NUL or space, and a non-string `to`
  do not cross. No other recipient name, no other topic, and nothing from the hub to the remote is
  widened. `mesh.publish` accepts this literal role address for those topics on any host even
  though it is not a participant: the hub factory reads it locally, and a spoke's bridge carries
  it to the hub. Other unknown targets still fail before publication.
- From the remote to the hub only: unaddressed `wait` and `eta` records on a parsed
  `fleet.work.<repo>.<n>` topic also reach the factory (smarty-dev#9349). The hub copy gains
  `to: "factory"` to keep the existing bridge wire format. Public `mesh.publish` argument preparation
  keeps its existing optional-null behavior: `to: null` means omission, just like leaving out `to`.
  Non-null malformed recipients still fail public schema validation. The raw bridge publication
  wire has no argument repair: `to: null` or another non-string recipient is invalid and is not
  converted into the unaddressed route. Unaddressed `progress`, acknowledgments and other chatter
  stay local; an explicit unrelated recipient does not gain this exception.
- These factory events are rate bound per link, in events and in bytes: a token bucket
  of 30 events a minute, burst 60 (`--factory-rate PER_MINUTE`, `--factory-burst N`), and one of
  512 KiB a minute, burst 1 MiB, of the events as published (`--factory-bytes BYTES_PER_MINUTE`,
  `--factory-byte-burst BYTES`). An event bigger than the byte burst waits for a full bucket and
  leaves a debt, so it is never stuck. Events to a hub-native recipient spend from neither. Over the bound nothing is dropped: the inbound drain stops at that event with the
  cursor before it (the link's later inbound events wait behind it, in order), no pass rereads the
  remote until the next token is due, and one timer then retries it. A line at most once a minute
  reports it: `toLocal: factory rate bound (30/min, burst 60; 524288 bytes/min, burst 1048576): N
  deferrals; waiting at <topic> <id>, retry in N ms; nothing dropped`.
- Presence: each side's live native hosts and root participants go into the other side's state at
  the same keys, with `remoteHost: <side name>` and the source identity as `updatedBy`. A mirrored
  lease carries the native renewal and expiry plus the source clock at which they were read
  (`mirror.sourceUpdatedAt`, `sourceExpiresAt`, `sourceObservedAt`). Its local `observedAt` is
  captured before the mirror's dispatch/write wait, not when a delayed write committed. Source lease
  age is judged on the source clock; bridge freshness lasts 15 s on the receiving clock. A
  root is lease-stale only when that host's bridge observation is fresh and its sampled native
  lease is old: routing refuses it immediately, naming that remote host, without waiting or
  publishing. A stale bridge, missing required observation, or expired translated authority
  instead leaves the source lease unconfirmed. Before publication, routing waits once, at most
  15 s, for a fresh same-owner renewal; without one it returns retryable `FABRIC_PEER_LEASE_STALE`,
  naming the host, and publishes nothing. After publication, `FABRIC_BRIDGE_STALE` retains the
  unknown-delivery warning; it never claims that the remote Main's lease lapsed. New projections advertise `mirrorLease: 1` and
  require matching identity/incarnation metadata; missing or malformed metadata cannot fall
  back to an old state expiry. Older projections without the `mirrorLease` marker retain their
  bounded compatibility expiry: an unexpired projection still routes, while an expired one takes
  the same single renewal wait. Remove this exception once every bridge runs a release that writes
  `mirrorLease`.
  Presence is refreshed on every bridge (re)connect before startup completes, then on store notifications
  and actual lease deadlines, not a periodic poll. Each pass reads the current native records, including file-only roots in
  `participants/`, and does not replay a saved projection set. While an outbound mirror is
  pending, a capable stdio peer can serve one coalesced, read-only ingress sample on a separate
  lane. After a complete inbound install, this can renew due lease files for unchanged direct
  owners; it cannot install membership, withdraw a root, or hand off authority. Partial or changed
  membership still requires the serialized full pass. The lease clock starts before the request,
  and the current owner, custody, and exact-version checks still apply at install. Older peers
  keep the serialized path. In the CLI link and agent processes, a mirror pass yields one event-loop
  turn whenever 25 ms of synchronous lease work has passed (after each lease effect, once its gate is
  released, and between the gate acquisitions and between the gate releases of a custody sweep), so
  on a slow disk the agent's one thread still answers that sample within milliseconds, while the
  pass is still running.
  Yields move no deadline and skip no work.
  Within a pass, lease-only renewals of unchanged rows run most urgent first (missing file, then
  earliest translated deadline, read once before the pass's state transaction). Such a renewal
  writes nothing in two cases, decided on a strict read of the current file, and only when the file
  already holds the supersession history the write would merge: its new sample's translated
  deadline has already passed and the file, the same incarnation of the same link, already reads
  stale (as the ingress lane already skips one); or, only when the hub asked for it, the file is
  the same incarnation, link and bridge process, reads live with at least 6 s left, and the new
  sample would move its deadline later by less than 2.5 s without moving any source clock back. Both deadlines are
  `min(expiresAt, observedAt + min(15 s, sourceExpiresAt - sourceObservedAt))`, so an inflated disk
  image is never kept. A skip writes nothing and keeps the whole older, earlier-expiring sample; it
  never makes a lease fresher. A later sample with the same source clocks as an elided one (a
  replay), or as a distinct one skipped as expired, keeps that sample's observation, as it would had
  it been written. The agent holds these in memory only while the lease file is still the same
  incarnation, and drops them on the next write or removal, or on the next complete pass that commits
  through the state transaction (a pass that only renews leases does not reconcile them; one that drops
  a host always commits), once they no longer match; a restart of the agent forgets them. Known
  limit: a replay of a skipped sample that arrives after a restart is anchored at its own, later
  observation, so that lease can read live for up to one lease period (at most 15 s) longer than a
  written sample's would have. Row
  changes, first installs, recovery and replay, partial passes, withdrawal, and unsampled or
  tokenless input (whose incarnation comes from the held row) always write. Agents advertise the
  additive hello capability `retainedRenewals: true`; only then may the hub ask that agent's mirror
  to elide, and its ACK carries `retained: true` when it did. The hub then runs its next pass by
  the request's start + 5 s; a later retained pass never moves that recheck later, and any
  successful pass that retained nothing clears it (a partial pass never elides). After a failed or
  late pass the next one asks for no elision. The hub's own install never elides: the hub takes
  its ingress schedule and its membership deadlines from each pass's sample, so its lease files
  hold that sample. Manual `step()`, legacy polling and an older agent never elide. Freshness stays
  15 s on the receiving clock.
  Deployment: the yields that keep a slow spoke answering run in the agent, so deploy the agents
  with or before the hub. An older agent behind a hub of this release gets no yields and is never
  asked to elide; its slow passes can still let the hub's view of its roots lapse. An agent of
  this release behind an older hub yields, but is never asked to elide.
  Limit: every mirrored lease still needs its own write within its translated span. A spoke whose
  disk takes more than about span / N per renewal (for 300 leases on SQLite, roughly 7 ms per
  journaled operation) still sees the hub's other roots go stale. The skips end such a pass after
  about one span, and the yields make other hosts' view of that spoke much less likely to lapse in
  the cases measured, but they do not guarantee it, and neither keeps that spoke's own view fresh.
  A lapsed mirror is refreshed and revalidated once before an event is refused. A source that stops renewing can remain mirrored
  for at most twice its TTL from its last renewal (at most one extra capped TTL after the last live
  observation). Without a fresh bridge sample, roots remain discoverable with `bridgeStale: true`
  for a precise routing error, but do not authorize bridged traffic. Traffic retains its stricter
  translated TTL and reobserves short-lease origins before forwarding. Clean stop or transport
  failure leaves persisted projections in place to expire by their lease TTL. A later fresh snapshot
  reconciles origins that no longer report a live native lease.
- Nothing else crosses beyond the routes above. This excludes `github.*`, actor output, state and
  cache keys, and agent and actor participants.

## Rules

- Each bridged event keeps its `kind` and `text`, and its `to` except for the unaddressed factory
  records above. An event from the hub keeps its `from`. An
  event from the remote carries, as `from`, its sender's identity (name, kind, session id) from
  the presence record this link admitted it by, never the one its body claims; under the commit
  lock the hub also refuses one whose identity is not that sender's mirrored record (pi-fabric#876). It carries
  `data.bridge = {from: <side>, id: <original event id>}`, and an event with a `bridge` field is
  never forwarded again.
- Per direction the cursor records the last handled source sequence plus a generation-tagged
  byte offset. Change notifications trigger tails from that offset without depending on shared
  sequence-read hints. Event notifications retain their source: a local append wakes only
  `toRemote`, a remote append only `toLocal`. Each source has one fixed 100 ms burst window;
  later hints join it without sliding the deadline. Presence/lease changes release retained
  membership work, not idle log readers; verified reconnects still wake both directions.
  An empty notification-capable bridge has no recurring timer, event read or checkpoint write.
  Before resolving page membership, the bridge excludes impossible topics/recipients and outbound
  canonical recipients whose current host row reserves them natively or on another link. Any handoff
  record disables that reservation shortcut. Unknown canonical addresses, lapsed mirrors, inbound
  factory routes, ACK returns and cross-spoke controls retain their existing full authority path;
  neither a negative cache nor peer claims authorize delivery.
  Offsets checkpoint only a fully handled page; each forwarded event still checkpoints
  its source sequence and destination mark. Notification-driven discard-only pages share one
  pending, non-sliding one-second checkpoint flush; they do not write once per append. Long
  discard pages still save their consumed prefix every 64 events or one elapsed second.
  Another receipt/progress checkpoint also flushes that prefix and cancels the pending timer.
  A crash or stop before the pending flush can reread the unsaved discard-only suffix on restart;
  it cannot skip an unread event or remove a forwarded event's synchronous receipt checkpoint.
  Explicit manual `step()` calls keep their immediate durable page checkpoint. On restart the bridge skips ids already bridged after
  that mark, so a crash does not forward an event twice. Old sequence-only cursor files migrate
  on first use; explicit manual `step()` calls can still read old v1 agents without tail support.
  Continuous `run()` negotiates change notifications. A new-to-new pair does not poll; when a
  remote agent explicitly reports pre-capability protocol v1, only that peer's legacy path retains
  the existing 250 ms poll and logs the compatibility mode once. Protocol v2 requires `changes:true`:
  a v2 peer that omits or denies it is refused, never silently downgraded. New clients request v2 in
  `hello`; unversioned old clients still receive a v1-compatible reply from new agents, without
  unsolicited frames unless requested. The reported version is pinned for that transport. This is a
  transitional host-by-host rollout path, to remove after the fleet-wide install under
  https://github.com/Smarty-Pants-Inc/smarty-dev/issues/7886.
  A rewritten log invalidates the offset generation and reconciles by sequence (from the archive
  when available) before returning to byte tails.
- The mirrored-lease alarm still reuses the existing `host-leases/<host-hash>.json` observation
  (`mirror.observedAt`). With mirrored roots, existing source/lease deadlines can renew that
  observation without event traffic. The owner's committed presence-maintenance pass checks
  for more than three missed 15 s freshness intervals while the locally recorded bridge process
  is still the same live incarnation on this machine and boot. It publishes one `ops.owner`
  `bridge.lease.alarm` naming the physical link and lease-lapse age; a fresh lease clears/re-arms
  that episode and emits `bridge.lease.recovered`. Both use the existing mesh-health session
  recipient (`PI_FABRIC_MESH_ALARM_TO`, otherwise `SMARTY_LEAD_SESSION`); without one the
  existing structured mesh-outage journal sink carries the alarm. This owner sweep never
  refreshes a lease, probes a link or restarts a unit. A link with no mirrored roots has no
  lease to lose and keeps the empty-idle contract. Historical leases without local
  bridge-process evidence are not monitored until that link completes a new mirror pass.
  **This lease alarm does not prove the event path is healthy:** a one-way event-stream stall
  can leave presence/mirror RPCs working, renewing `mirror.observedAt` and keeping the lease
  alarm quiet. If the whole peer stops answering presence/mirror calls, the observation stops
  renewing and the existing lease alarm can fire after its freshness deadline.
- The bridge process probes the peer every 15 s (remote probe deadline 5 s). Agents advertising
  `responsivePing: true` answer from memory, independently of their store worker; this liveness
  reply permits `/usr/bin/systemd-notify WATCHDOG=1` but never counts as a delivery receipt or a
  current remote head. Known pending work, including a busy tail, retains its directional progress
  deadline. Older peers retain both-head probes, which permit watchdog notifications when at least
  one direction is current or has recent cursor progress. If the peer probe stops answering for
  30 s, or a legacy both-head probe finds neither direction current/progressing for that long,
  the bridge emits one `fabric.alarm.bridge-stall` event and stops notifying systemd. A direction
  with no acknowledged
  (`toRemote`) or received/handled (`toLocal`) cursor progress for 180 s while the other direction
  remains current/progressing emits the same alarm once and exits with status 1. The event is
  addressed only to the configured mesh-alarm session recipient.
- Nothing notifies systemd before the link is up. A first pass refused as busy (another link's
  pass holds a shared custody gate) backs off and starts again. It logs the first refusal, each
  change of refusal type, and once a minute. A start still refused 60 s after the bridge began
  linking (two thirds of `WATCHDOG_USEC` when systemd sets a shorter watchdog) exits with
  status 1. Its one `mesh-bridge: stopped: Bridge start still refused after ...` line on stderr
  names the last refusal, before the watchdog would kill the bridge without a reason.

  The versioned alarm contract is `topic: "fabric.alarm.bridge-stall"`, `kind: "bridge-stall"`,
  with typed `data` exactly `{ v: 1, host: string, peer: string,
  direction: "toRemote" | "toLocal" | "both", lastOkToRemote: string | null,
  lastOkToLocal: string | null, stallId: string, reason: string, at: string }`. The last-ok
  `host` is the local `--name`; `peer` is the configured remote name. The last-ok values and
  `at` are RFC3339 UTC; last-ok is `null` before that direction has a successful observation.
  `stallId` is a decimal `process.hrtime.bigint()` monotonic-clock value, guarded
  strictly increasing within the running process (monotonic across service restarts on the same
  host boot). `direction` names the stalled direction, or `both` when a complete probe/path has
  stalled.

  Before notifications stop or a directional exit, the bridge writes one reason line to stderr
  and atomically overwrites the per-peer reason file. Its absolute path is the absolute cursor
  path plus `.last-stall-reason`: for a cursor at `/absolute/state/<peer>.cursor.json`, use
  `/absolute/state/<peer>.cursor.json.last-stall-reason`. The single-line format
  is `mesh-bridge: stall v1 host=<host> peer=<peer> direction=<toRemote|toLocal|both>
  at=<RFC3339-UTC> lastOkToRemote=<RFC3339-UTC|never>
  lastOkToLocal=<RFC3339-UTC|never> stallId=<monotonic-decimal> reason=<one-line-reason>
  restartCount=unknown`. Each overwrite writes the complete line to a unique same-directory
  temporary file, fsyncs it, atomically replaces the reason file and syncs the containing directory
  where supported; recovery/start replaces the old reason with an empty file. The bridge cannot know systemd's
  restart count; `ExecStopPost` can read `$SERVICE_RESULT` (`watchdog` or `exit-code`) and this file to page. The operator must keep the
  service type unchanged and use this drop-in:

  ```ini
  [Service]
  NotifyAccess=all
  WatchdogSec=90
  TimeoutStopSec=10
  ```

  `NotifyAccess=all` is required because the notifier is a child process. A requested SIGTERM or
  SIGINT stops sync and forwarding, fences local mirror writes, ends remote stdin cleanly, and exits
  with status 0 within five seconds. If the SSH transport has not exited two seconds after stdin
  closes, the bridge terminates it; a second signal forces an immediate status-0 exit. Keep the
  service type unchanged. After installing the drop-in and the operator-owned `ExecStopPost` hook,
  run `systemctl daemon-reload`, restart that peer's bridge unit, and verify effective
  `NotifyAccess`, `WatchdogUSec`, and `TimeoutStopUSec` with `systemctl show`.
  The service cgroup must contain both the bridge and its SSH transport. The hook pages based on
  `$SERVICE_RESULT` (`watchdog` or `exit-code`) and reads the reason file. If no alarm session is
  configured, the bridge cannot safely address a mesh event; the stderr/reason-file signal remains
  available to the hook. Directional-stall exits rely on the installed systemd `Restart=` policy;
  unit restart configuration belongs to ops-lead under smarty-dev#13620, and the two-exits-in-30-minutes
  alarm belongs in the alarm router, not this bridge.
- The remote is not trusted. An event from it crosses only when all of these are true:
  - its sender is a live native participant or host identity of the remote;
  - no hub record, live or not, uses that id;
  - its recipient is native to the hub, or it is a `fleet.work.*` or allow-listed `ops.owner`
    event addressed exactly to `factory`, or an unaddressed `wait`/`eta` issue record on a parsed
    `fleet.work.<repo>.<n>` topic. The session-addressed `fabric.alarm.bridge-stall` event can
    also cross to its native hub recipient; the sender checks, commit-time ownership fence and
    frame budget still apply.
- A remote identity is bound to the one link that mirrored it first (the `remoteHost` on its record).
  Each link reserves every id it did not mirror: native records (live or not) and other links'
  mirrors. It reserves host ids, identity ids, root ids, participant ids and session ids, but not
  labels, which each mesh mints and which collide by design. It also reserves every native
  participant name. A remote root must have a canonical id (`session:<session id>`). A native
  Main never accepts a `session:` name other than its own id (RootInbox), so native name delivery
  and bridged ids are disjoint by construction.
- The one exception is a hub handoff (smarty-dev#9074, below): a Main moved off the hub keeps its
  session id, and its own dead native records would reserve that id forever. A handoff in force
  waives that identity's own ids (id, session id, name) on exactly the link it names, and reserves
  them on every other link. Every other reservation is unchanged.
- Authority comes from ownership after the mirror step, not from the peer's claims: for each page it
  forwards, the bridge rereads the records this link holds now and checks them against the current
  reservations. A claim refused or lost in the same pass (to another link or to a new native) gets no
  traffic, and its events are dropped. Each event is checked again at commit. An inbound event is
  published only if, under the mesh lock that commits it, its sender (and an ack's target) is
  still a live mirror of this link. An outbound event is sent only while this link still holds its
  recipient. While a backlog is forwarded, presence and leases are renewed when due. A remote event whose sender, or an ack whose `targetId`, is
  not bound to this link is dropped. Before refusing a lapsed mirror (including expiry while
  waiting for publication), one bounded, single-flight presence pass refreshes and revalidates
  authority. During notification-driven `run()`, traffic with live committed ownership does not
  join an already-running presence pass merely because a preemptive refresh is due. This also
  applies after the mirror deadline while an open transport retains that mirror's response slot
  and has negotiated `independentRpc`: the failed pass may have settled, but live committed
  traffic still uses the independent lane. Page, batch and relay checks still reread canonical
  ownership; a missing/new or expired member and a commit-time ownership refusal still take the
  existing blocking refresh and revalidation path, even while that slot remains pending. If
  that explicit refresh joins a pass already in flight, it settles that pass and requests or
  joins one new snapshot before revalidating: an older sample cannot establish
  fresh absence for a newly observed event. The same bound applies to retained-membership
  retries: at most the old pass plus one new pass, with no polling or deadline increase.
  Manual `step()`, startup and shutdown keep their blocking presence behavior. This is
  scheduling isolation, not permission to forward from an uncommitted presence claim.
  It never substitutes peer claims for ownership or changes a captured destination.
- The hub routes to the remote only by canonical ids: host id, identity id, participant id and root
  id. Labels, session ids and names are never addresses across.
- A mirror never replaces a native record or another bridge's mirror. It writes by
  compare-and-swap only. Each reconciliation compares property-order-independent content
  digests against the destination's current records under its mesh lock: unchanged participant
  records do not rewrite shared state. Expired/pruned projections can still be restored even when
  the source set is unchanged. Host file leases renew separately; compatibility state lease
  checkpoints remain bounded to their existing cadence.
- Each remote call has a deadline (`--call-timeout-ms`, default 30 s). A missed mirror answer
  degrades that link and keeps the bridge open. One mirror response slot stays in flight;
  the bridge queues no additional mirror or presence RPCs behind it and retries with 1 s to
  30 s exponential backoff. New agents advertise the additive hello capability
  `independentRpc: true` (with either hello mode/version). Once negotiated, traffic/read RPCs
  may proceed while a mirror remains pending, including after its deadline. A peer without
  that capability retains the old global pending-mirror gate for every RPC. Hello/subscription
  requests are also refused while that slot is occupied, because they share the topology lane.
  A late answer opens the gate for a new presence snapshot; it does not renew the old snapshot's
  freshness. The agent stamps mirror arrival time before either lane's dispatch wait.
  Non-mirror timeouts, transport/watch failures and permanent late mirror rejections remain
  fatal. On stop, the bridge fences future local mirror writes and ends remote stdin cleanly.
  Persisted mirrors expire by lease TTL. The hub reaps a transport
  child after clean EOF grace (SIGTERM after 2 s, then SIGKILL 500 ms later if needed).
- An allow-listed event that is not addressed across (its recipient is not on the other side) is
  not forwarded. Each filter miss is still a debug line (`--log-level debug`). At INFO, the bridge
  combines 60 s of misses into a single `bridge: N events not addressed across` line with
  counts by direction, stage and reason, up to five body-free samples, and the number of additional samples
  suppressed. `to factory` still counts remote events addressed to `factory` that did not cross.
  The bridge tracks up to 32 direction-and-topic entries for work-topic refusals. It reports
  refusals beyond that limit as `work refusals for other topics`, with one count per direction
  in the same summary or on its own line when there are no misses. Only a nonempty window arms
  a flush; a clean stop reports any pending counts.
- Drain and delivery-age telemetry skip idle windows and report changes or a reminder after 600 s
  for unchanged active values. Presence INFO also reports changes or an unchanged reminder, using
  renewal health. Increasing age alone does not trigger a line. Partial-sync, capture-deferred, and
  tracked work-topic `not allowed` warnings report the first occurrence. Continued repeats get a
  count every 600 s. A warning that occurred more than once also gets a final tally when the
  episode ends or on clean shutdown. Capture warnings stay open until 60 s after a successful
  retry; another deferral cancels that quiet window. Work warnings end after 600 s of quiet.
  Partial-sync reminders show the current drop count. A change in that count keeps the episode
  open until both mirrors complete a full sync. A shutdown tally does not imply recovery.
  This does not throttle alarm or link lifecycle lines.
- A read page stays under 8 MiB of events, so it always fits one 16 MiB frame. An event that alone
  is over the budget is skipped and logged with its id and sequence, and the cursor moves on.
  Presence snapshots (both the replies and the mirror requests) hold whole hosts with their roots
  up to the same budget. Hosts past the budget are not mirrored, so they lapse, and the bridge logs
  the count. A `bridgedIds` reply holds at most 50,000 ids per page.
- Local mirror writes run one at a time behind a fence. On explicit withdrawal, the bridge fences
  first, waits for a write in flight, then deletes, so no record or lease comes back after withdrawal.
- The bridge checks its arguments and opens the local mesh before it starts the transport. From the
  spawn on, one `finally` fences local mirror writes and reaps the child; it leaves persisted mirrors
  to expire by lease TTL. A transport that cannot start (a missing or non-executable ssh) fails the
  bridge with a named error and exit status 1.
- The agent (the remote end) serves only the bridge operations. It applies the allow-list and
  stamps its pinned `--peer` name on everything it writes, whatever the hub sends.
- The hub and agent watch the mesh directory and bind watches for `participants/` and
  `host-leases/`, including their creation and atomic replacement. SQLite WAL updates are
  notifications too. Watchers are installed before snapshots, and changes during a pass are
  latched for the next drain. Notifications are hints: canonical reads and ownership fences
  still decide delivery. A watch failure on a notification-capable link stops it, so it never
  silently drops events. Remote change frames are negotiated with `hello` and do not occupy
  either agent request lane; there is no hanging wait request in front of a publish.
- The agent has two independent serial RPC lanes, extending the independent-direction
  scheduling in smarty-dev#9751: hello/subscription, presence and mirror share the topology
  lane; all reads, recovery queries and publications share the traffic lane. Hello installs
  watches before any later topology snapshot. A held topology service cannot by itself hold
  traffic behind it; publications still retain FIFO order, including for the same target.
  Both lanes retain the same dispatch validation, mesh locks and ownership fences, so actual
  store contention can still delay traffic. In `mesh-bridge agent`, one worker owns the store,
  both lanes, directory watches and topology scans. The stdio thread never opens the store: it
  answers `ping` from memory with a `busy` flag, and serves a bounded, exact-cursor tail mailbox.
  A hub opts into busy-tail replies with `busyTail: true` in hello; a successful negotiation
  advertises the same capability. Without that opt-in, tails return ordinary completed pages
  from the worker, never an unexpected busy page. For opted-in hubs, a tail admitted while
  worker work is pending replies immediately with `busy: true` and unchanged sequence/offset.
  An idle admission gives the worker 50 ms to return its page in that same RPC; if still pending,
  it returns busy and retains the read. A completed retained read wakes the drain when ready.
  Busy pages are not caught-up or delivery evidence; the hub uses notifications and a bounded
  safety retry without advancing its durable cursor. Publication receipts still wait for durable writes, and their existing fatal
  30 s default deadline is unchanged. Mirror arrival time is captured before the worker queue.
  Input shutdown disposes watches and skips queued work; after a two-second cleanup grace the
  stdio owner requests worker termination. A native SQLite call can delay actual termination,
  promise settlement and process exit until that call returns; the grace is not a hard shutdown
  bound. Debug RPC timing is opt-in, contains no event bodies, and reports `queueDepth` as the
  number of earlier requests in that request's worker lane at
  admission, including its in-service request, not work in the independent lane.

## Control deadlines and retention

Commands addressed to a validated remote participant use `mesh.bridgeControlTimeoutMs` (default
30,000 ms, configurable from 30,000 to 300,000), or a longer requested timeout. A pre-publication
freshness wait is separate: one notification-driven renewal wait of at most 15 s, pinned to the
selected host, identity, root and bridge link. A renewal revalidates the route; a different owner
or link cannot redirect the attempt. A fresh source-expired sample skips that wait and refuses
immediately. No renewal produces `FABRIC_PEER_LEASE_STALE` (`retryable: true`), with no publication.
The control deadline is stamped at publication commit and includes outbound bridge queueing. Senders allow an additional
15 s for the ACK return leg; mirrored steer/followUp admission waits are bounded by that same
window plus grace, even if publication blocks or the lease renews. Cancellation uses the bridge
window too. Native commands keep their existing timeout. A missing ACK or a lapsed mirror cannot
prove non-delivery: errors say the outcome is unknown and a retry may deliver twice. This also
covers a publication already handed to the store whose result is still pending: it may commit
after the local request settles, so the sender retains its captured destination and issues the
existing best-effort cancellation, never a lookup replay. Only an authenticated owner's explicit
`notRun` rejection permits the existing bounded message retry.

The live `events.jsonl` already compacts after a publish takes it past 64 MiB, retaining up to
16 MiB of complete recent lines and incrementing `generation`. This is not an age-based sweep:
without a new publish an oversized legacy file remains unchanged. Before compacting the live log,
the store makes sure every event it would remove is in the mesh archive. If no `event-archive.json`
is set, it enables the default `wake-archive` directory inside the mesh root and archives the live
log first. If the archive cannot be checked to cover every removed event, the rewrite is skipped
and the live log stays whole. Stores with `event-archive.json` also keep append-only per-topic/day
archives; those have no total size or retention bound here. Slow bridges can reconcile removed
live events only when that archive is enabled. A proposed
future archive bound (not implemented) is a minimum acknowledged sequence across registered bridge
cursors, plus an outage/retention safety margin: delete only sealed segments entirely below that
floor, and never reset event sequences or log generations. Age/size deletion alone would break
lagging cursor recovery. A hard byte quota also needs backpressure: if pinned segments prevent
reclamation, reject new publishes and do not delete unread history. A permanently offline
link requires explicit retirement, not silent cursor invalidation.

## Running it

On the remote, pin the agent to the bridge's dedicated key in `~/.ssh/authorized_keys`:

    command="node /path/to/pi-fabric/bin/mesh-bridge agent --mesh /path/to/project/.pi/fabric/mesh --peer hub-a",restrict ssh-ed25519 AAAA... mesh-bridge@hub-a

On the hub, run one bridge per remote host as the fleet user, under the service manager:

    mesh-bridge run --mesh ~/proj/.pi/fabric/mesh --name hub-a --remote peer-b \
      --cursor ~/.local/state/mesh-bridge/peer-b.cursor.json --ssh peer-b --ssh-key ~/.ssh/mesh-bridge

A command between two remote hosts passes from one hub bridge to the other through a local relay.
On Linux, bridges using the same Node executable can relay in both directions from sibling
40-character lowercase hex release directories under the same releases root when both support
sibling releases and share a relay protocol version. The first upgrade from the old exact-path
check requires a coordinated restart of all hub bridges: old and new bridges refuse relay in
both directions. The relay does not negotiate versions, so a later one-sided protocol version
bump blocks cross-version relay until all bridges run the new version.

Both modes accept `--max-state-bytes BYTES` for meshes larger than the default 32 MiB
shared-state read ceiling. Set it explicitly on each side that needs the larger capacity;
it must be a safe integer of at least 524,288 bytes. This changes only the state read ceiling,
not event/frame limits or the default. For example, `--max-state-bytes 67108864` admits a
50 MiB `state.json` while retaining a 64 MiB barrier.

`--ssh-port` and `--ssh-known-hosts FILE` (which also sets `StrictHostKeyChecking=yes`) reach a
host without a global `~/.ssh/config` entry.

### Checking the remote agent's release

The agent's `hello` reports the 40-character lowercase hex SHA of the physical Fabric release
it runs from, not the hub's release or an environment override. On a mismatch, the hub prints
one `WARN` per link start: `remote agent release X differs from hub release Y`. A hub with a
known release also warns when the agent does not report a usable SHA (for example, an older
agent). An agent installed outside `<releases>/<sha>` always appears as `unknown` to the hub.
A hub with a known release warns and attempts to raise an alarm on every such link start.

The hub publishes the warning to its mesh as an `ops.owner` event of kind `bridge.release.alarm`,
addressed through `PI_FABRIC_MESH_ALARM_TO` with `SMARTY_LEAD_SESSION` as the fallback.
The dedupe key is `bridge-release:<local>:<remote>:<hub>:<agent>:<to>`, where `<hub>` and
`<agent>` are release SHAs (`unknown` for an unversioned agent) and `<to>` is the recipient.
A new Main gets its own alarm on the next link start. Dedupe receipts expire after seven days
by default. If the same drift clears and returns within that window, the same Main gets no
repeat alarm, but the hub still logs the warning.
A live Main on a spoke can receive this alarm just like a delivery-age alarm. If an older agent
does not accept this event kind, the warning and alarm remain on the hub and the link continues
forwarding other traffic. Without a configured recipient, the warning is still logged.

Use the same cursor path as `run` to inspect the most recent compatible handshake:

    mesh-bridge status --cursor ~/.local/state/mesh-bridge/peer-b.cursor.json

The command reads `<cursor>.status.json` and prints JSON including `hubRelease`, `agentRelease`
(`null` when unknown), `releaseComparison` (`match`, `mismatch`, or `unknown`), `agentProtocol`,
and `observedAt` (UTC). This is a record of the last handshake, not a liveness check; verify the
time after a restart. Release identity is diagnostic only. A different or unknown release does
not block a compatible link, and the existing bridge and local relay protocol checks are unchanged.

### Rolling releases on a Linux hub

For direct spoke-to-spoke relay, start each hub link from its physical
`<releasesRoot>/<40-character lowercase hex SHA>/bin/mesh-bridge` path, not through a `current`
symlink. A link outside that layout can still handle hub-local traffic, but does not register a relay.
Links in sibling releases of the same installation can relay when both releases support sibling
identity and use the same relay protocol version. The first upgrade from a release with the old
exact-path check still needs a coordinated restart: an old process will not accept a sibling even
if its wire version matches.

The sender checks the version in `READY` before serializing a command. The receiver checks the
`DELIVER` version before dispatch, and the sender checks the receipt version before reporting success.
The sending link logs `Bridge relay protocol version mismatch` without logging command data. The
caller keeps the infrastructure refusal; in particular, a mismatched or lost receipt is not proof
that a command did not run. The registration format and stale-slot cleanup rules are unchanged.

| Threat | How the relay rejects it |
| --- | --- |
| An unrelated or lookalike entry point, including a matching token only in transport arguments | The kernel-reported peer process must use the expected Node executable and run the exact `bin/mesh-bridge` entry as its main script, under a full SHA directory of the same pinned releases root. A copy in another installation does not qualify. |
| Symlink, traversal, or pathname replacement that makes software outside the installation look like a release | The releases root is anchored at the running CLI's own installed path. Directory components and the script are opened without following symlinks; the resolved path and inode must agree with the pinned path. The path must be controlled by the relay UID or root, not writable by other users (root-owned sticky ancestors such as `/tmp` are permitted). |
| Wrong UID, mesh, link, boot, recycled PID, or stale or fabricated registration | Kernel credentials, process birth and arguments, canonical mesh root, link names, and the boot-bound registration still have to agree. The recorded script path must match that peer's inspected path, not the sender's release. |
| Replaced socket or a live slot mistaken for stale | The private socket and registration checks still bind the socket inode and peer process. Cleanup still refuses unknown, live, or other-release slots. |
| Incompatible frame or receipt mistaken for a successful relay | Both sides enforce the explicit relay protocol version, independent of the release SHA. A mismatch never counts as a confirmed delivery. |

The SHA directory name is not a content signature. Installing another release grants it the same
relay trust as the existing releases. A compromised relay UID, root, or release installer is outside
this boundary.

When a bridge stops providing fresh observations, its authority expires within 15 s. A retained
root is not proof that the Main ended. Before publication, routing waits once for renewal and
then returns `FABRIC_PEER_LEASE_STALE` if freshness remains unknown; the attempt was not published.
After publication, `FABRIC_BRIDGE_STALE` preserves the unknown-outcome warning because a delayed
command or ACK may still arrive; it must not trigger a lookup retry or automatic replay. Only a
fresh source observation of an old native lease can report a lease lapse immediately. The command's
published admission/ACK budget is unchanged.
The dead-root activation filter follows the same distinction: a stale bridge or a live source
sample is doubt/alive, not owner death. Only a fresh observation of a source-expired root,
past its existing ten-minute grace and without live native participant evidence, permits a
skip. Required but missing/malformed mirror metadata fails open.

## Moving a Main off the hub (handoff)

A Main that moves from the hub to a remote host keeps its session id. Its native records on the
hub (host record, root participant, left-over agents) reserve that id, live or not, so the hub's
bridge refuses the moved Main ("sender claims a hub identity") until the host reaper removes them
hours later. After the hub's Pi for that session has stopped, run on the hub, with the hub
bridge's mesh root, `--lock-protocol` and environment:

    mesh-bridge handoff --mesh ~/proj/.pi/fabric/mesh --session <session id> --link <remote name> [--operator NAME]

It refuses, writing nothing, while the hub still holds the identity: a live host lease, Main
session lease or reload lease; a recorded Main or lease-writer process that is not proven gone from
this host; or another link holding a live mirror of it. Otherwise it removes the dead native's host
record and root participant (record and file), and in the same state commit writes the handoff
record `topology/handoffs/<sha256(id)>` with the link, time, operator and hub host. Output is one
JSON object (`ok`, `message`, the record, what it retired and what it observed); exit 0 handed off,
1 refused, 2 usage. A usage error (a missing or malformed flag, a path that is not a mesh root, a
bad session id) writes nothing and is one JSON object too: `ok: false`, `message: "usage: ..."`
and the command's synopsis in `usage`. `handoff-list` shows every handoff and whether it is in
force; `handoff-revoke` removes one.

The handoff is the only authority: local write access to the hub's mesh. The bridge writes only
mirror records and bridged events there, and agents cannot write `topology/` keys through the
mesh provider, so no remote party can write one. A native that answers to the id again (any
native host or participant record, live or not, or a live native lease) voids the handoff at once,
and the next mirror pass of any hub bridge deletes it; a later move needs a new handoff.

The bridge exits with status 1 when the transport closes. The service manager restarts it, and it
resumes from the cursor file. `-- COMMAND...` replaces ssh with any stdio transport (tests use a
local agent process).
