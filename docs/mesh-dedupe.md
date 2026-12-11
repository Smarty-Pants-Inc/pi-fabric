# Exact mesh publication dedupe

`MeshStore.publish({ dedupeKey })` uses a durable per-key intent, not a search
window. Dedupe keys and receipts remain host-only. Trusted extension components
may now supply keys through the mesh provider; model-authored programs cannot.
Receipt names are the SHA-256 of the final, host-namespaced key.

## Provider publication: trusted host versus public guest

Trusted Pi extension components call `context.call("mesh.publish", args)` or
`context.call("mesh.publishBatch", { events })` after declaring those exact refs
in `requires`. Fabric captures their component instance ID in a private host
invocation token. A component-looking tool-call ID, event data, principal, or
caller-supplied trust field cannot grant this access.

- Host `mesh.publish` accepts an optional `dedupeKey`.
- Host `mesh.publishBatch` accepts `events` (1..256), each with the same publication
  fields (`topic`, optional `kind`, `to`, `text`, `data`, and `dedupeKey`). Both
  schemas retain `additionalProperties: false`; host store controls such as
  `from`, `principal`, `durable`, `admit`, and `fence` are not accepted.
- Each supplied key must be a **string of 1..512 UTF-8 bytes**. Null, empty,
  non-string, and overlong keys fail before any event in that request is appended.
  The provider prefixes it with the stable component ID, length-framed as
  `component:<UTF-8 ID byte length>:<component ID>:<raw key>`. This prevents
  collisions between component instances, including delimiter-containing IDs.
  The raw-key limit excludes the host prefix. The stored/returned event contains
  the namespaced key; component reloads and process restarts retain that namespace.
- The public catalog, QuickJS proxy, and guest declarations are unchanged:
  `mesh.publish` has no `dedupeKey` property and `publishBatch` is not exposed.
  A generic untrusted call supplying `dedupeKey` (even null) or requesting the
  host-only batch action fails with `MeshHostPublishError`, code
  `FABRIC_MESH_HOST_PUBLISH_REQUIRED`, `retryable: false`. The fixed error metadata
  survives the QuickJS boundary. A `data.dedupeKey` is ordinary payload, not a
  publication receipt key.

```ts host
// In a trusted extension component declaring both mesh publication requirements:
const events = [
  { topic: "github.delivery", kind: "delivery", dedupeKey: "delivery-1", data: first },
  { topic: "github.delivery", kind: "delivery", dedupeKey: "delivery-2", data: second },
];
const committed = await context.call("mesh.publishBatch", { events });
// If this reply is lost, retry the same keyed request, not fresh keys.
```

Each batch event uses the existing durable intent/receipt protocol independently,
on both file and SQLite mesh configurations (event receipts remain in the durable
file event log; SQLite selects the keyed-state backend). Batches commit a bounded
**prefix**, not an all-or-nothing transaction: the existing 50 ms/retained-tail work
bounds can return fewer events than requested. Results preserve input order and
include the **original events, IDs, and sequences** for already-committed keys;
only new keys append. Checkpoint the returned prefix and continue the remaining
suffix. After an uncertain reply, retrying the entire keyed batch safely recovers
its committed prefix and admits the suffix, subject to those same bounds. Returned
originals need not be at the current log head. No provider-side automatic batch
retry is performed. Unkeyed events retain ordinary at-least-once retry behavior.

One key means one publication across topics within that component: reusing it with
a changed payload/topic returns the first event, not an update or a new append.
Choose a stable key covering the source store ID, route, delivery ID, and topic;
key reuse for unrelated deliveries suppresses them. This is publication dedupe,
not exactly-once arbitrary consumer or external side effects.

## Durability barrier before an external cursor (smarty-dev#9313)

A producer that keeps its own cursor or delivered mark outside the mesh (an
fsynced JSON file, a mailbox state file) must not let that record survive an OS
crash that drops the mesh events or state it covers. A plain `publish` does not
fsync the live log (only a keyed, `durable` or batch publication does), and
SQLite state commits with `synchronous=NORMAL`. The barrier is:

- `MeshStore.sync(budgetMs = 1000)` resolves once every event **and** every
  keyed-state write made on the root before the call, by any process, is on
  disk. Events: the same group-committed fsync of `events.jsonl` and its
  namespace as a durable publish, after `.lock` is released (archived events are
  already fdatasynced per publish). SQLite state: the store's PASSIVE checkpoint
  barrier (no copy or fsync under SQLite's writer lock, smarty-dev#6100), retried
  within `budgetMs`. File state: an fsync of `state.json` and its namespace.
  On Windows there is no directory fsync, so every namespace step of the
  barrier fails closed before any I/O: the event log rejects with
  `MeshEventsNotDurableError` (`FABRIC_MESH_EVENTS_NOT_DURABLE`), which
  `mesh.sync` therefore surfaces on Windows whatever the state backend, and
  file state rejects with `MeshStateFileNotDurableError`
  (`FABRIC_MESH_STATE_FILE_NOT_DURABLE`). All refusals are one shape,
  `MeshSyncNotDurableError` (`code` per backend, `retryable: false`): not durable.
  Shadow state syncs its authority, `state.json`, and so rejects the same way. NATS state resolves at once
  when the server reported `sync_always` at open; a backend opened with
  `acceptPeriodicSync` cannot confirm durability, so the barrier rejects with
  `MeshStateNatsNotDurableError` (`FABRIC_MESH_STATE_NATS_NOT_DURABLE`). It
  throws otherwise.
- Host `mesh.sync` (`{ budgetMs?: 0..60000 }`) is the provider action for
  trusted components that have no `MeshStore` of their own. It is in the same
  trust class as `dedupeKey` and `publishBatch`: declare `mesh.sync` in
  `requires`; public catalogs, QuickJS guests and forged contexts get
  `MeshHostPublishError` (`FABRIC_MESH_HOST_PUBLISH_REQUIRED`). It returns
  `{ synced: true, through }`; `MeshStore.sync()` resolves with `{ through }`.
- `through` is the highest sequence committed to the log (a complete line)
  before the barrier's fsync, so every live event at or below it is on disk.
  It is absent (`undefined`) when the log changed size while it was read: the
  barrier ran, the sequence is unknown, so keep the cursor and sync again.
  Advance an event cursor only to `through`. It is never `latestSequence()`:
  that includes the reservation counter, which a publisher advances under
  `.lock` before its append, so a cursor fsynced past `through` could skip an
  event after a crash (pi-fabric#894).

```ts host
await context.call("mesh.publish", { topic: "github.delivery", data });
await context.call("mesh.put", { key: `${cursorKey}/failed/${seq}`, value: record });
await context.call("mesh.sync", {});   // throws: leave the cursor where it was
writeCursorDurably(cursorFile, next);  // only now
```

A failed fsync is never retried inside the barrier (its dirty pages may already
be gone); only a concurrent rename seen by the namespace check is retried.

## Locked protocol

Admission, append, recovery, and compaction hold the existing mesh lock. Without
an archive, the live-file barrier runs after unlock; receipt installation then
reacquires the lock and compare-and-sets the intent identity (`dedupeKey`,
`eventId`, `reservedSequence`). An already settled, evicted, or replaced intent
makes that finalizer a no-op. Single and batch publication await this finalizer.
Receipt durability and pending-file cleanup remain inside that CAS lock hold,
so a delayed finalizer cannot resurrect an evicted receipt outside the cap.
An existing/late receipt is first confirmed off-lock. If its matching intent still
exists, cleanup opens the receipt once under the CAS lock and validates its
`dev`/`ino`, size, and event identity on that same descriptor. It rechecks the
receipt's bytes and pathname before and after fsync, then closes the descriptor.
Immediately before removal, cleanup re-lstats the intent and compares its checked
`dev`/`ino` (as well as its bytes). A missing/replaced receipt or intent, an in-place
receipt rewrite, or a failed barrier retains the intent; cleanup never rewrites,
recreates, or fsyncs a replacement receipt. The receipt-file barrier is portable even
on Windows, where directory fsync is unsupported. Windows unlink namespace
persistence remains subject to that existing platform limitation: if an intent
reappears after a crash, the authoritative receipt settles it without re-appending.
Unkeyed publication does not enter this receipt/intent path.

Single publishes and batches with any keyed event prepare the complete
`event-receipts` namespace **before acquiring the mesh lock**. A batch shares one
preparation, but every intent install, receipt install, and intent unlink still
pays a fresh leaf-directory fsync under its existing lock. The namespace identity
is checked before and after that barrier; replacement or a changed ancestor uses
the complete original barrier instead. A preparation I/O failure appends nothing.
This does not extend single-publish archive/live shared-prefix reuse to batches.

1. Read `event-receipts/<hash>.json`. A valid receipt is authoritative; confirm
   its file/namespace barriers, finish any pending-file cleanup, and return it.
2. If `event-receipts/<hash>.pending.json` exists, repair the live tail and finish
   the existing archive BOOT check and full reboot promotion **before settling
   the intent**, under the same lock. This restores all earlier synced archived
   events in sequence order, not just the retried key. In the same boot, this
   recovery pass defers pending cutback so the intent's archive evidence survives.
   Then read **one line at its recorded live byte offset** and match
   `reservedSequence`, `eventId`, and `dedupeKey`. If the line no longer matches (including after an old compactor
   rewrites the live tail), directly read
   `sequence-index/<floor(sequence/1024)>/<sequence>.json` in the archive, then
   seek exactly its segment/file offset and read the one recorded line.
   A matching archived event counts as committed, regardless of `committed: false`:
   if the live log has not reached its sequence, first append its exact bytes to live
   (durably update the intent offset first). Otherwise do not append behind the live
   sequence. Confirm its sidecar, finish any matching archive pending commit without
   sealing scans, write the durable receipt, and return the original event. A durable
   `{ sequence, absent: true }`, a positive exact-id abort, a different event at that
   sequence/address, or the day file ending at/before the indexed offset proves
   absence. Only then may a retry abandon the intent and publish a fresh sequence.
   A missing/corrupt/unreadable sidecar or missing/torn/corrupt segment is
   **unavailable**, not absent: retain the intent and return retryable
   `MeshDedupeRecoveryError`, never publish.
   The captured `archiveDir` also fences removal/change of archive configuration.
   Same-boot pending cleanup remains deferred until settlement, so it cannot
   cut back the exact archive-only reservation being retried.
3. Neither file means **new**, not "search history". Repair the live tail and
   finish ordinary archive recovery, check the hard receipt/intent capacity (evict
   non-protected receipts if necessary), then reserve a sequence and install a durable
   negative sequence sidecar in the archive. Create
   `{ dedupeKey, reservedSequence, eventId, liveOffset, archiveDir? }` atomically
   with file/namespace fsync **before** either event append.
4. The archive append syncs the event line, then durably replaces the sidecar
   with `{ sequence, id, file, offset, length, committed: false }` for keyed events
   in that same append operation (the confirmation is advisory),
   before the event can go live. A rollback installs the explicit negative record.
   Append live, commit archive metadata, confirm the live file, durably write
   the receipt, and only then unlink/sync the intent. Ordinary commit does not
   rewrite the advisory sidecar to `committed: true`: the durable exact address,
   live-file confirmation, and durable receipt still supply the same evidence.
   Explicit intent/reboot recovery may confirm or rebuild the sidecar.

Archive lookup never scans a segment, index log, receipt directory, or day tree.
It is one sequence-addressed sidecar read and one positioned event-line read.
The archive is day/topic segmented, so the direct index preserves exact offsets
without backfilling or scanning historical segments. Old writers ignore the
sidecars but do not rewrite committed archive lines. An old pending cutback can
leave an obsolete sidecar at EOF or at a replacement event; direct lookup handles
those positive absence proofs. New compaction still settles
all pending intents before pruning receipts or rewriting and durably writes retained bytes/rename.
Tail repair only removes incomplete appends. An abandoned sequence is not reused.

Normal new-key publish work is independent of event-history size. The ordinary
fixed-size tail/sequence/archive-append metadata reads still happen. No
`MeshStore.read`, `MeshArchive.readAfter`, or full live-log read is used to decide
whether a new key has already published. New-key admission enforces hard capacity
across writers under the lock: from the census (below) when it is known,
otherwise by enumerating the receipt/intent directory once; that listing's work
depends on the bounded dedupe population, not event history.
Below capacity it reads no receipt payloads. At capacity it reads/sorts only
non-protected settled receipts for eviction, once per low-water batch. Actual compaction enumerates the
directory to settle pending files; reboot recovery/archive catch-up/day sealing
retain their existing non-constant work. These operations are not claimed O(1).

## Recovery decision table (round-five F1)

Readers within the newest **actual live sequence** treat archived bytes as published
unless the day file has a **positive `ABORTED.json` mark for that exact event id**.
Neither `committed: false`, a negative sidecar, nor stale `PENDING.json` alone hides
archived bytes. Events beyond the live horizon remain invisible until promoted.

| Direct evidence on a key retry | Decision | Live-tail reader | Archive `nextEventAfter` reader |
| --- | --- | --- | --- |
| Valid receipt | Return it; finish intent cleanup | No append/replay | Original archived identity |
| Exact live event at saved offset | Confirm live/archive, receipt same id/sequence | Already-live event once; no retry append | Original event, even with false marker or stale PENDING |
| Exact archived id/sequence, no positive abort; live end below sequence | Append original bytes first; confirm and receipt | Original event now goes live once | Original event once within updated live horizon |
| Exact archived id/sequence, no positive abort; live has reached/passed sequence | Confirm and receipt original; **never abort or republish** | No retry append. A reader present before old compaction saw the original; a later live-only reader cannot recover compacted bytes | Original event once for a cursor not already beyond its sequence |
| Same as above, but event never went live and was overtaken | Same conservative decision: ambiguous with old compaction; prefer one archive delivery over loss | No original event and no replay/fresh id; live-only reader sees the later event(s) | Original archived event once for a cursor not already beyond it (including compacted `read({ after })` fallback) |
| No exact live match **and** positive archive absence: negative sidecar, positive abort, different exact event, or day EOF at/before indexed offset after old cutback | Abandon absent reservation; publish/receipt one fresh sequence. Never abort another archived identity | Fresh event once; original never appended on this evidence | Fresh event; any positively aborted original remains hidden |
| No exact live match and unavailable archive/config evidence | Retryable error; retain intent; no publication | No new event | No manufactured abort |

A cursor already beyond the ambiguous old sequence cannot be rewound safely;
this does not claim delivery of compacted or never-live bytes to a live-only tail.
The deliberate preference is duplicate-free archive delivery over destructive loss,
not replaying an old sequence at the tail. False markers are advisory: ordinary
publishes now leave them false, and old recovery may leave them stale. Neither is
proof of non-publication.

## Bounded receipt retention and expiry

Host-owned `MeshStoreOptions` (also accepted by `EventLogOptions`) configure:

- `dedupeReceiptTtlMs`: **7 days** by default (`604800000` ms), covering the
  forwarder restart-duplicate window of smarty-dev#7892. Age is measured from the
  receipt event's persisted `createdAt`, not file mtime or recovery time.
- `maxDedupeReceipts`: **100,000** by default, a **hard capacity on distinct
  receipt plus pending-intent keys**, not just settled receipts. A key with both
  files consumes one slot, and a same-key retry consumes no additional slot.

Both options must be positive safe integers. Before a **new dedupe-keyed** event
reserves a sequence, creates an intent, or appends live/archive bytes, admission
checks capacity **under the mesh lock**. If a new slot would exceed the cap,
remove expired non-protected receipts first, then the oldest remaining settled
receipts (including younger-than-TTL receipts). Count eviction does not stop at
one free slot: it continues down to a **low-water mark of 95% of the cap** (it
frees one twentieth of the cap, rounded up, and always at least the one slot), so
the full receipt scan is paid once per batch of new keys, and the other new keys
published at the cap skip it. A cap of 20 or fewer still evicts exactly one key.
Equal publication times are ordered by sequence, then receipt filename. Removals are
namespace-synced before admitting the new event. Pending intents and any receipt
with the same key are protected and never evicted to make room.

If protected pending intents fill the capacity and eviction cannot make room,
reject the new keyed publication with exported `MeshDedupeStoreFullError`, code
`FABRIC_MESH_DEDUPE_STORE_FULL`, `retryable: true`, without a new intent, sequence
reservation, or event append. Resolve/retry the existing intents (or repair
unavailable durability/archive evidence) before retrying new keys. A failed
byte-triggered compaction cannot admit additional keyed appends past capacity.
Unkeyed publication has no dedupe-capacity admission check and retains its
existing compaction/error behavior. Batches use the same per-event admission
check and retain their bounded-prefix contract. Cooperating writers must share
these host-owned limits; older writers are not retroactively constrained. Any
inherited over-cap protected population is preserved, but admits no new keys.

The **existing byte-triggered compaction pass** still first settles all pending
intents, then expires receipts at or beyond their TTL and prunes count pressure.
Failed settlement blocks compaction/pruning, not protection. After settlement,
those receipts are eligible for eviction and new keyed publications can resume.
No maintenance timer or event-history lookup is added.

### Census: admission without a listing

Above the off-lock grant line (`count + keys + 10,000 >= maxDedupeReceipts`) every
new key listed the whole receipt directory under the mesh lock, and below it most
did too once writers ran concurrently; a store that lives at its cap paid that on
every keyed publish (smarty-dev#23287). The locked listing now leaves a
**census** in `dedupe-census.json` beside `event-receipts`:
`{ format, boot, keys, sequence }`, its exact key count (after eviction) and the
reservation high-water at that moment. An intent-aware publisher (this build,
and d44b76c24 before it) reserves one sequence for each event it appends, before
it writes that event's intent, and writes a receipt only for a key whose intent
exists; so among such writers the keys now are at most `keys` plus the sequences
reserved since. Under the lock a new key that is about to reserve
sequence `s` is admitted without a listing while

    1 <= s - sequence <= 256   and   keys + (s - sequence) <= maxDedupeReceipts

- Otherwise the listing runs as before (and evicts, or refuses with
  `MeshDedupeStoreFullError`), and leaves the next census. The check that a key's
  receipt or intent is already present runs first and is unchanged: the census
  only replaces the count.
- A census is never updated between listings, only replaced by the next one. A
  process death at any point leaves a whole older or newer file, and an older
  census is still a true bound: evictions only lower the count. Unkeyed events
  reserve sequences too, which makes the bound larger, never smaller.
- One listing pays for at most 256 reserved sequences, the admission that listed
  included, and for fewer when the count is within 256 of the cap; then the
  listing counts again.
  A store whose protected intents leave room for one key lists on every
  admission, and a store full of protected intents on every refusal, as before.
- The census is bound to the kernel's boot id (the counter and the census are
  not synced; receipts and intents are). If the boot id cannot be read, every
  new key takes the locked listing.
- The `sequence` counter must be readable and at least as high as the last live
  sequence, the highest reservation this store has seen, and the census's
  recorded high-water. If the counter is missing, unreadable, malformed, or
  below any of those marks, the store withdraws the census before reserving a
  sequence. A new key then takes the locked listing without leaving a census.
  An append that cannot withdraw the census fails with `MeshDedupeRecoveryError`.
  This check does not change how the next sequence is chosen: a lost or rolled
  back counter can still cause a reservation to be repeated. The reboot promotion
  of archived events, the only other writer of the counter, withdraws the census
  first as well.

The census cannot see keys that arrive without a reservation: receipts or intents
copied into the directory by something other than a publisher (not a supported
operation, see the rollout contract below), or a receipt that the pre-intent
build of 2026-10-04 backfills for an old event. After such a change at most 256
further keys are admitted before the next listing counts everything (255 when
the admission that listed has already reserved its sequence), so publishers can
take a store that such a copy filled at most 256 keys over its cap, until that
listing evicts or refuses. The bound assumes one boot and a reservation
high-water that does not go back. A rollback that stays at or above every
high-water known to the current store can go undetected, for example when a
previous process reserved a sequence and failed before it reached the live log.

`dedupe-census.json` is trusted like the rest of the mesh store root. The store
creates the root with owner-only permissions (`0700`) and the census file with
mode `0600`. Any OS user who can write the root can forge the census; the mesh
lock does not enforce who can write the file.

The census is used on Linux. There the off-lock grant is not used: admission is
decided under the lock, by the census or by the listing, and no publish lists the
directory off-lock first. On other platforms, and in a process with
`PI_FABRIC_DEDUPE_CENSUS=0` (or `off`/`false`/`no`), admission is the grant and
the locked listing exactly as before, with that grant's own blind spot: keys
copied in between its off-lock names count and its lock hold are not counted for
that hold. Such a writer leaves no census; if it is intent-aware, its keys are
counted by their reservations. An ordinary unkeyed publish can withdraw a census
on a counter mismatch so the next new key lists; byte-triggered compaction,
keyed or not, runs the listing and can leave a fresh census.

**Expiry is maintenance-driven, not a wall-clock timer:** below capacity, a
receipt remains authoritative until compaction removes it. At admission pressure,
expiry/count eviction may remove it before byte-triggered compaction. Once
removed, that key is **NEW** on its next publication: it gets a new event ID and
sequence, even if the original event still exists in the live log or archive.
There is no historical search or stale-finalizer receipt resurrection. Choose
limits large enough for the producer's uncertain-reply/restart retry window;
count pressure can shorten it below seven days, and a store that stays at the
cap retains between 95% and 100% of `maxDedupeReceipts` keys. Durable intent recovery remains
protected while unresolved, without allowing fresh keyed events past the cap.

## Consumer and rollout contract

On an archived mesh, old writers/compactors may continue to rewrite the live log:
new pending intents remain recoverable through their exact sequence sidecars.
The archive must remain available and its append-only segment offsets and
sequence sidecars must be retained. Missing/corrupt sidecars never authorize a
second publish; they fail closed until repaired. A mesh without an archive
cannot recover bytes discarded by an old compactor and still requires
intent-aware compaction. Receipts have bounded retention as described above. Manual
deletion or rollback of receipts/archive evidence is not a supported recovery action.

The #460 callers (`src/topology/stall-alarms.ts`) publish only:

- `ops.owner` / `root.presence.alarm`: a presence notification;
- `ops.owner` / `inbox.age.alarm`: an age notification;
- `fleet.work.inbox-receipts` / `rerouted` or `undeliverable`: a disposition
  notification about a message already moved under durable inbox custody.

**None is an executable control command.** The reroute executes through
`MainInboxMaintenance`'s permanent per-message route claim and
`MainAgentController.receiveInboxItem`, not by consuming the disposition event.
The control plane executes only `fabric.control.command`; no current publisher
there supplies `dedupeKey`. RC2 (`e7bc3f24`) had no dedupe-keyed publications.

As defense in depth, RootInbox includes the mesh-wide host-only `dedupeKey` in its
existing confirmed session/inbox receipts. A replay with a different event id
but the same key does not cause another delivery/model execution once the
recipient has confirmed delivery. Queued/unconfirmed delivery is still
recoverable at least once; this does not claim exactly-once arbitrary external
side effects. Recipient-scoped receipt caching keeps its existing bounds and
horizon; canonical session receipts are checked too. Bridged disposition
notifications also already carry their original `data.messageId` identity.

## Only migration residual

The pre-intent `81c0f9f0` implementation, deployed from **2026-10-04 22:30Z until
this fix** (the approximately one-hour incident window), could append a
#460-era dedupe-keyed event and crash before its receipt write **inside that one
lock hold**. Such an event has neither receipt nor intent. A retry cannot be
distinguished from a new key without a historical migration/index, so one
duplicate notification is possible for that legacy case. This fix intentionally
does not search any live tail or the 687 MB archive to guess. Successfully
receipted legacy publishes are still exact; RC2 events have no dedupe keys.
New-protocol crashes are covered by intents regardless of event age or
compaction. This residual does not replay a control command or reroute the
original inbox carrier again.

## Acceptance and evidence

- New key: spy on `MeshArchive.readAfter`, `MeshStore.read`, the full live-log
  read: zero history reads/scans. New-key admission performs at most one bounded
  receipt/intent directory enumeration for capacity (none while the census proves
  room), not historical dedupe lookup.
- Crash after intent/before append: restart, abandon the reservation, publish
  one event, and repeat the retry; with and without the archive.
- Crash after append/before receipt: restart, recover exactly the original id
  and sequence with no history read; with and without the archive.
- Deep-history intent: direct seek remains exact with 10,000 newer events,
  exceeding the old 4096-event bound.
- Crash followed by unrelated byte-bounded compaction: the event leaves the
  live log only after its receipt is durable; retry still returns the event,
  with and without the archive. A failed receipt barrier prevents compaction.
- Actual RC3 (`81c0f9f0`) mixed-version regression: build the old commit in a
  scratch worktree, seed event 1, and SIGKILL the new keyed publisher at sequence 2
  **after live append/before archive commit**, leaving `committed: false`. The old
  writer's real recovery/publish of event 3 must leave that marker untouched, while
  a new normal cursor returns 2 then 3. Let that old writer compact event 2 away:
  retries return exactly event 2, with one archived publication, no abort/new
  sequence/live replay/history scan. The same probe preserves the earlier
  after-commit/before-receipt regression and adds actual old-writer pre-live
  cutback tests (same-topic replacement and other-topic exact EOF).
  Run `nice -n 19 node scripts/verify-mixed-version-dedupe.mjs`
  after building this head.
- Direct archive recovery: one exact sidecar plus one positioned event-line read,
  zero archive directory enumeration/history scans. Missing/corrupt/unreadable
  sidecar or missing/torn/corrupt segment preserves the intent and returns a
  retryable `MeshDedupeRecoveryError`; explicit negative reservation, positive
  abort, different exact event, or EOF at/before the indexed address permits
  publication only after the live anchor does not match.
- Reboot with live `[1]` and synced archive `[1, 2, 3]`, where ordinary event 2
  was acknowledged and keyed event 3 retains its intent/positive sidecar: retry
  key 3 as the first operation. `read({ after: 1 })` and the real paged RootInbox
  cursor both deliver 2 then 3; repeated retries do not append 3 again. Repeat
  with an unrelated ordinary publication first.
- Consumer replay: a different event id with the same dedupe key does not
  re-deliver after recipient reload, including a new maintenance sender; unrelated
  publication keys remain deliverable.
- Fill hard capacity with unresolved intents, force byte-triggered settlement
  failure, and reject repeated distinct keyed publications with the typed full
  error and identical live bytes/sequence. Same-key retry recovers the original;
  settlement plus compaction lets new keyed publication resume, with/without archive.
- An intent and receipt for one protected key count once; admission evicts only
  non-protected settled receipts. Unkeyed publication still bypasses capacity.
- Census (`tests/mesh-dedupe-census.test.ts`): one locked listing, then new keys
  without it, with and without the archive, single and batch, across stores, and
  never an off-lock listing; the listing returns at the bound and after 256
  reserved sequences; a protected full store still throws and a present key is
  still one event; a writer that leaves no census is counted by its reservations;
  keys copied in without a reservation are counted by the next listing, after at
  most the remaining credit; another boot, no boot id, another format, a torn
  file, an unreadable counter and a failed census write each force the listing.
  The rollback guard checks a per-process reservation high-water: a process
  that has seen a reservation above the counter forces the listing. A fresh
  process can miss an out-of-protocol, counter-only rollback to the live tail
  if the counter is still at or above the census's recorded high-water. It can
  then admit up to the remaining census credit, taking the store at most 256
  keys over the cap until its next listing.
- Delay a no-archive finalizer at its live barrier; another store compacts,
  settles, and expires its receipt. Releasing the finalizer does not resurrect it
  or overwrite/remove a new intent that has since reused the same key.
- The legacy no-intent residual is an explicit regression test, not silently
  treated as exact recovery.

Reproduce the lock-hold probe in isolated temporary roots:

```sh
nice -n 19 bun scripts/benchmark-mesh-dedupe.ts
```

It seeds both live and archived history with 10,000 vs 200,000 events, interleaves
25 measured new-key publishes per case, measures **owner publication to lock
release** (not acquisition wait), and checks that metadata read work is identical
and history reads are zero, with at most one bounded capacity enumeration per new key.
Timing is evidence, not a flaky millisecond CI assertion.
