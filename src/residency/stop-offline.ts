/** Owner-side terminal stop of a config-mismatched residency. Never construct a host or actor manager. */
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { ActorRegistryStore } from "../actors/registry-store.js";
import { claimDeadResidentFence, fencedOperatorCheck, residentLockHasWaiter, validMainStoppedAudit, type MainStoppedAudit } from "../actors/remove-offline.js";
import { commitStoppedQueue, prepareStoppedQueue, STOP_RECORDS_NAME, type StoppedQueueEntry } from "../actors/stopped-queue.js";
import { syncDirectoryChain, writeFileAtomic, writeJsonAtomic } from "../core/atomic-write.js";
import { resolveOfflineMeshStateBackend } from "../mesh/backend-fence.js";
import { meshStateDocumentProblem } from "../mesh/state-file.js";
import { MeshStore } from "../mesh/store.js";
import { processAlive } from "../storage/scratch.js";
import { runTreeExitVeto } from "../storage/retention.js";
import { acquireMainPublicationFence, mainPublicationFencePath } from "../topology/main-publication-fence.js";
import { kernelFenceAvailable, lockFile } from "./file-lock.js";
import { assertResidentOperatorConfirmed, assertRootParticipantQuiet, readResidentOperatorEvidence } from "./operator-safety.js";
import { residentActorRoots, residentHostId, residentRoot, type ResidentHostConfig } from "./protocol.js";
import { canonicalResidentWakeConfig, residentWakeConfigMatches } from "./wake-index.js";
import { assertNoOfflineStopPending, assertNoWatchdogCustody, offlineStopPendingPath } from "./watchdog-custody.js";

const statAt = (file: string) => fs.lstatSync(file, { throwIfNoEntry: false });
function valid(ok: unknown, file: string): asserts ok {
  if (!ok) throw new Error(`Invalid or uncertain offline stop record: ${file}`);
}
const object = (value: unknown): value is Record<string, unknown> => !!value && typeof value === "object" && !Array.isArray(value);
const nonempty = (value: unknown): value is string => typeof value === "string" && value.length > 0;
const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");
const ownedDirectory = (directory: string) => {
  const stat = fs.lstatSync(directory);
  valid(stat.isDirectory() && stat.uid === process.getuid!() && fs.realpathSync(directory) === directory, directory);
  return stat;
};
const utf8 = new TextDecoder("utf-8", { fatal: true });
const read = (file: string): string => {
  const fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
  try {
    const stat = fs.fstatSync(fd);
    valid(stat.isFile() && stat.nlink === 1 && stat.uid === process.getuid!(), file);
    return utf8.decode(fs.readFileSync(fd));
  } finally { fs.closeSync(fd); }
};
const parse = (text: string, file: string): Record<string, unknown> => {
  let value: unknown;
  try { value = JSON.parse(text); } catch { throw new Error(`Unreadable offline stop record: ${file}`); }
  valid(object(value), file);
  return value;
};
const json = (file: string) => parse(read(file), file);
const jsonl = (text: string, file: string) => text.split("\n").filter(Boolean).map(line => parse(line, file));
const fieldArray = (record: Record<string, unknown>, key: string, file: string): unknown[] => {
  if (!Object.hasOwn(record, key)) return [];
  const value = record[key];
  valid(Array.isArray(value), file);
  return value;
};
const actorStatuses = ["dormant", "idle", "queued", "preparing", "waiting", "running", "stopped", "failed", "failing-preparation"];
type Rewrite = { file: string; before: string; after: string };
const rewrite = (file: string, before: string, after: string): Rewrite => ({ file, before, after });

function planActor(directory: string, actor: { id: string; name: string; rootId: string; project?: string }, stoppedAt: number) {
  const rewrites: Rewrite[] = [], lines: StoppedQueueEntry[] = [];
  if (statAt(directory)) {
    ownedDirectory(directory);
    for (const name of fs.readdirSync(directory).sort()) {
      const file = path.join(directory, name);
      if (/^queue-.*\.json$/.test(name)) {
        const text = read(file), queue = parse(text, file);
        valid(/^queue-[0-9a-f]{16}\.json$/.test(name) && queue.format === 1 && Array.isArray(queue.items), file);
        const windows = fieldArray(queue, "settledWindows", file);
        // Do not give replay authority to records that may have been cancelled or terminally failed.
        valid(fieldArray(queue, "pendingDeliveryOutcomes", file).length === 0 &&
          (queue.cancelled === undefined || queue.cancelled === false || (queue.cancelled === true && !queue.items.length && !windows.length)) &&
          fieldArray(queue, "cancelledPredecessors", file).every(name =>
            typeof name === "string" && /^queue-[0-9a-f]{16}\.json$/.test(name) && !statAt(path.join(directory, name))), file);
        const placements = queue.placements;
        valid(placements === undefined || object(placements), file);
        const ids = new Set<string>();
        for (const item of queue.items) {
          valid(object(item) && nonempty(item.id) && nonempty(item.source) && typeof item.createdAt === "number" &&
            Number.isFinite(item.createdAt) && object(item.activation) && nonempty(item.activation.kind) &&
            item.terminalFailed === undefined && item.caller === undefined && !ids.has(item.id), file);
          ids.add(item.id);
          // Older checkpoints merged every placement. Retain the exact record;
          // don't guess which entries were previously in overflow.
          const placement = placements && Object.hasOwn(placements, item.id) ? placements[item.id] : "queued";
          valid(placement === "queued" || placement === "overflow" || placement === "parked" || placement === "in-flight", file);
          lines.push({ kind: placement, item });
        }
        valid(!placements || Object.keys(placements).every(id => ids.has(id)), file);
        for (const window of windows) {
          valid(object(window) && nonempty(window.sourceId) && object(window.pending), file);
          const pending = window.pending;
          valid(nonempty(pending.sourceRootId) && Number.isSafeInteger(pending.observedAt) && Array.isArray(pending.images) &&
            pending.images.every(image => object(image) && image.type === "image" && typeof image.data === "string" &&
              typeof image.mimeType === "string") && (pending.deliveryId === undefined || nonempty(pending.deliveryId)), file);
          lines.push({ kind: "settled", item: { id: pending.deliveryId ?? randomUUID(), source: "host:agent_settled",
            payload: pending.payload, createdAt: pending.observedAt, ...(pending.images.length ? { images: pending.images } : {}),
            settledWindow: { sourceId: window.sourceId, sourceRootId: pending.sourceRootId } } });
        }
        if (queue.items.length || windows.length) {
          const { settledWindows: _windows, placements: _placements, ...rest } = queue;
          rewrites.push(rewrite(file, text, JSON.stringify({ ...rest, items: [] })));
        }
      } else if (name === "dead-letter.jsonl") {
        const text = read(file);
        for (const entry of jsonl(text, file)) {
          valid(nonempty(entry.source) && object(entry.event) && nonempty(entry.event.id), file);
          lines.push({ kind: "dead-letter", entry });
        }
        if (text) rewrites.push(rewrite(file, text, ""));
      } else if (name === "runs") {
        ownedDirectory(file);
        for (const name of fs.readdirSync(file)) {
          const run = path.join(file, name);
          ownedDirectory(run);
          const veto = runTreeExitVeto(run, 0, undefined, true, true);
          if (veto) throw new Error(`Offline stop refused: run ${run} has unresolved custody (${veto})`);
        }
      }
    }
  }
  const archives = path.join(directory, "stopped-queues"), records = path.join(archives, STOP_RECORDS_NAME);
  if (statAt(archives)) {
    ownedDirectory(archives);
    if (statAt(records)) {
      const text = read(records);
      valid((!text || text.endsWith("\n")) && jsonl(text, records).every(record => record.format === 1 && record.kind === "MOVED-TO" &&
        record.actorId === actor.id && nonempty(record.archive) && typeof record.sha256 === "string" && /^[0-9a-f]{64}$/.test(record.sha256)), records);
    }
  }
  const archive = lines.length ? prepareStoppedQueue(archives, actor, stoppedAt, lines) : undefined;
  if (archive) valid(!statAt(archive.stoppedQueue.archive), archive.stoppedQueue.archive);
  return { rewrites, archive };
}

function assertHolders(directory: string, hostId: string, rootId: string) {
  const dead = (value: Record<string, unknown>, file: string) => {
    valid(typeof value.pid === "number" && Number.isSafeInteger(value.pid) && value.pid > 0, file);
    if (processAlive(value.pid)) throw new Error(`Live process in ${file}; use the normal stop for a live resident`);
  };
  for (const name of ["host.lock", "owner.json", "main-generation.json", "handover.json"]) {
    const file = path.join(directory, name);
    if (name !== "host.lock" && !statAt(file)) continue;
    const value = json(file);
    if (name === "handover.json") {
      valid(value.phase === "complete" || value.phase === "fallback" || value.phase === "cancelled", file);
      continue;
    }
    dead(value, file);
    if (name === "main-generation.json") valid(value.rootId === rootId, file);
    if (name === "owner.json") {
      valid(value.format === 1 && value.hostId === hostId, file);
      if (value.handover !== undefined) {
        valid(object(value.handover) && object(value.handover.launcher), file);
        dead(value.handover.launcher, file);
      }
    }
  }
  assertNoWatchdogCustody(directory);
  assertNoOfflineStopPending(directory);
}

/** Check the restart guard with strictly read inputs: a corrupt/missing config or snapshot is not a proven mismatch. */
export async function stopResidencyOffline(directory: string, meshRoot: string, confirmation: string, audit: MainStoppedAudit) {
  if (!kernelFenceAvailable()) throw new Error("Offline resident stop needs Linux flock/setpriv");
  if (!validMainStoppedAudit(audit, confirmation)) throw new Error("Offline resident stop requires a Main-stopped attestation for this root");
  meshRoot = fs.realpathSync(meshRoot);
  ownedDirectory(meshRoot);
  ownedDirectory(path.join(meshRoot, "residency"));
  const pin = ownedDirectory(directory);
  const configFile = path.join(directory, "config.json"), routesFile = path.join(directory, "wake-routes.json");
  const configText = read(configFile);
  const config = parse(configText, configFile) as unknown as ResidentHostConfig;
  const rootId = config.rootId, hostId = residentHostId(confirmation);
  const topology = (candidate: ResidentHostConfig): string[] => {
    valid(object(candidate) && candidate.format === 1 && candidate.rootId === confirmation &&
      nonempty(candidate.sessionId) && path.basename(candidate.sessionId) === candidate.sessionId &&
      nonempty(candidate.residencyRoot) && nonempty(candidate.actorRoot) && nonempty(candidate.meshRoot) &&
      object(candidate.mesh) && (candidate.mesh.transport === undefined || candidate.mesh.transport === "file") &&
      (candidate.mesh.actorScope === "project" || candidate.mesh.actorScope === "session") &&
      (candidate.sessionActorRoot === undefined || nonempty(candidate.sessionActorRoot)), configFile);
    valid(fs.realpathSync(candidate.meshRoot) === meshRoot && fs.realpathSync(candidate.residencyRoot) === directory &&
      residentRoot(meshRoot, confirmation) === directory, configFile);
    return Object.values(residentActorRoots(candidate)).map(root => {
      const relative = path.relative(path.resolve(candidate.meshRoot), path.resolve(root));
      valid(relative !== "" && !relative.startsWith("..") && !path.isAbsolute(relative), configFile);
      return path.join(meshRoot, relative);
    });
  };
  const roots = topology(config);
  assertHolders(directory, hostId, rootId);
  const routesText = read(routesFile), routes = parse(routesText, routesFile);
  valid(routes.format === 1 && routes.rootId === rootId && routes.hostId === hostId && nonempty(routes.configJson) && Array.isArray(routes.actors), routesFile);
  const retained = parse(routes.configJson, routesFile) as unknown as ResidentHostConfig;
  valid(canonicalResidentWakeConfig(retained) === routes.configJson && retained.sessionId === config.sessionId &&
    JSON.stringify(topology(retained)) === JSON.stringify(roots), routesFile);
  if (residentWakeConfigMatches(config, retained)) throw new Error("Offline stop requires a retained wake config mismatch; this config matches");

  const held: Array<{ file: string; fd: number }> = [];
  let mesh: MeshStore | undefined, releaseMain: (() => void) | undefined;
  try {
    for (const name of ["wake.lock", "host-fence-establish.lock", "host.lock", "handover.lock", "wake-intent.lock"]) {
      const file = path.join(directory, name);
      const fd = name === "host.lock" ? await claimDeadResidentFence(directory) : await lockFile(file, 0, true);
      held.push({ file, fd });
    }
    const assertFences = () => {
      const current = ownedDirectory(directory);
      valid(current.dev === pin.dev && current.ino === pin.ino, directory);
      for (const { file, fd } of held) {
        const named = fs.lstatSync(file, { bigint: true }), locked = fs.fstatSync(fd, { bigint: true });
        valid(named.isFile() && named.dev === locked.dev && named.ino === locked.ino && !residentLockHasWaiter(fd), file);
        if (path.basename(file) === "host.lock") {
          const provenanceFile = path.join(directory, "host-fence.json"), provenance = json(provenanceFile);
          valid(provenance.format === 1 && provenance.ino === String(locked.ino) && provenance.dev === String(locked.dev), provenanceFile);
        }
      }
      assertHolders(directory, hostId, rootId);
      valid(read(configFile) === configText && read(routesFile) === routesText, configFile);
    };
    assertFences();
    const canonicalConfig = { ...config, meshRoot };
    const backend = resolveOfflineMeshStateBackend(meshRoot, meshStateDocumentProblem);
    const store = mesh = new MeshStore(meshRoot, config.mesh.maxEventBytes, config.mesh.maxReadEvents,
      { lockProtocol: config.mesh.lockProtocol, stateBackend: backend });
    const checkMain = (get: MeshStore["get"]) => {
      assertRootParticipantQuiet(canonicalConfig, { get });
      const evidence = readResidentOperatorEvidence(canonicalConfig, { get });
      assertResidentOperatorConfirmed(evidence, confirmation);
      return evidence;
    };
    checkMain(store.get.bind(store));
    const publicationDir = path.dirname(mainPublicationFencePath(meshRoot, rootId));
    if (statAt(publicationDir)) ownedDirectory(publicationDir);
    releaseMain = await acquireMainPublicationFence(meshRoot, rootId);
    // Do not create missing actor roots. Native publishers of this root are already fenced out.
    const actorRoots = [...new Set(roots)].filter(root => !!statAt(root));
    for (const root of actorRoots) ownedDirectory(root);
    return await ActorRegistryStore.withLocks(actorRoots.map(root => new ActorRegistryStore(root)), async () => {
      const at = Date.now(), ids = new Set<string>();
      const plans: Array<ReturnType<typeof planActor>> = [], registries: Rewrite[] = [];
      for (const root of actorRoots) {
        ownedDirectory(root);
        const file = path.join(root, "actors.json");
        if (!statAt(file)) continue;
        const text = read(file), registry = parse(text, file);
        valid(registry.format === 1 && Array.isArray(registry.actors), file);
        const registryIds = new Set<string>();
        const rows = registry.actors.map((row: unknown) => {
          valid(object(row) && nonempty(row.rootId) && typeof row.id === "string" && /^[A-Za-z0-9_-]+$/.test(row.id) && !registryIds.has(row.id), file);
          registryIds.add(row.id);
          if (row.rootId !== rootId) return row;
          valid(row.residency === "durable" || row.residency === "session" || row.residency === undefined, file);
          if (row.residency !== "durable") return row;
          valid(nonempty(row.name) && typeof row.status === "string" && actorStatuses.includes(row.status) && !ids.has(row.id) &&
            (row.project === undefined || nonempty(row.project)) && row.inFlightRun === undefined && row.preparing === undefined && row.removal === undefined &&
            !statAt(path.join(root, `removal-${row.id}.json`)) && !statAt(path.join(root, `offline-removal-${row.id}.json`)), file);
          ids.add(row.id);
          plans.push(planActor(path.join(root, row.id), { id: row.id, name: row.name, rootId,
            ...(row.project === undefined ? {} : { project: row.project }) }, at));
          const { sessionOrphan: _orphan, ...rest } = row;
          for (const key of ["queued", "parked", "overflow", "deadLetter"]) {
            if (Object.hasOwn(rest, key)) { valid(Number.isSafeInteger(rest[key]) && Number(rest[key]) >= 0, file); rest[key] = 0; }
          }
          return { ...rest, status: "stopped", stopReason: "explicit", updatedAt: at,
            stoppedAt: Number.isSafeInteger(row.stoppedAt) && row.status === "stopped" ? row.stoppedAt : at };
        });
        if (rows.some((row, i) => row !== (registry.actors as unknown[])[i])) registries.push(rewrite(file, text, JSON.stringify({ ...registry, actors: rows })));
      }
      for (const route of routes.actors as unknown[]) {
        valid(object(route) && nonempty(route.id) && ids.has(route.id) && nonempty(route.name) &&
          Array.isArray(route.topics) && route.topics.every(nonempty), routesFile);
      }
      const archives = plans.flatMap(plan => plan.archive ? [plan.archive] : []);
      const rewrites = [...registries, ...plans.flatMap(plan => plan.rewrites),
        rewrite(routesFile, routesText, JSON.stringify({ ...routes, actors: [] }))];
      const receiptFile = path.join(directory, `offline-stop-${at}-${randomUUID()}.json`);
      const pendingFile = offlineStopPendingPath(directory);
      let operatorEvidence: ReturnType<typeof readResidentOperatorEvidence> | undefined;
      await fencedOperatorCheck(store, { id: hostId, name: "fabric-actors stop-offline", kind: "agent" }, rootId,
        get => { operatorEvidence = checkMain(get); });
      assertFences();
      for (const { file, before } of rewrites) valid(read(file) === before, file);
      const manifest = { format: 1, rootId, stoppedAt: at, operator: audit, operatorEvidence, receiptFile,
        actorIds: [...ids], archives: archives.map(archive => archive.record), rewritePaths: rewrites.map(change => change.file) };
      // A crash after starting can leave partial state, but the new host must not consume it.
      // Keep this durable latch on any error; never "repair" the config or clear it in a finally.
      try {
        writeJsonAtomic(pendingFile, manifest, { durable: true });
        for (const archive of archives) commitStoppedQueue(archive);
        let archived = 0;
        for (const { text, stoppedQueue, record, directory } of archives) {
          const bytes = read(stoppedQueue.archive);
          valid(bytes === text && sha256(bytes) === stoppedQueue.sha256 &&
            read(path.join(directory, STOP_RECORDS_NAME)).split("\n").includes(JSON.stringify(record)), stoppedQueue.archive);
          archived += jsonl(bytes, stoppedQueue.archive).length - 1;
        }
        // All work has verified replay records BEFORE we replace any original checkpoint.
        for (const { file, after } of rewrites) writeFileAtomic(file, after, { durable: true });
        for (const { file, after } of rewrites) valid(read(file) === after, file);
        const live = registries.flatMap(({ file }) => fieldArray(json(file), "actors", file)).filter(row =>
          object(row) && row.rootId === rootId && row.residency === "durable" && row.status !== "stopped").length;
        valid(live === 0, receiptFile);
        const receipt = { ...manifest, completedAt: Date.now(), live, archived };
        writeJsonAtomic(receiptFile, receipt, { durable: true });
        valid(read(receiptFile) === JSON.stringify(receipt), receiptFile);
        fs.unlinkSync(pendingFile); // metadata only; archive and audit both survive
        syncDirectoryChain(directory);
        return receipt;
      } catch (error) {
        throw new Error(`Offline stop incomplete; do not launch this resident. Inspect ${pendingFile}: ${error instanceof Error ? error.message : String(error)}`);
      }
    }, "offline-resident-stop");
  } finally {
    try { mesh?.closeState(); } finally {
      try { releaseMain?.(); } finally { for (const { fd } of held.reverse()) fs.closeSync(fd); }
    }
  }
}
