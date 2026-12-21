import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { createHash } from "node:crypto";
import { ResidentActorClient } from "./residency/actor-client.js";
import { RESIDENT_DRAIN_ABI, residentDrainReceiptPath, type ResidentDrainIntent, type ResidentDrainResumeIntent, type ResidentDrainReceipt as EndpointDrainReceipt } from "./residency/drain.js";
import { assertHandoverTopology, mainGenerationCurrent, mainGenerationPath, residentLaunchSpec,
  type ResidentMainGeneration, type ResidentLaunchSpec } from "./residency/handover.js";
import { hostLeasePath, readHostLeaseCurrent } from "./topology/host-leases.js";
import type { FabricParticipantRecord } from "./topology/types.js";
import type { MeshStateEntry } from "./mesh/store.js";
import { assertResidentChannelOwned, resolveResidentDirectory, type ResidentChannelOwnerProbe } from "./actors-cli.js";
import { residentHostId, residentRoot, type ResidentHostConfig, type ResidentHostOwner } from "./residency/protocol.js";
import { processStartTime, residentProcessAlive } from "./residency/process-identity.js";
import { ContainmentUnavailableError, type AttemptLaunchReceipt } from "./residency/attempt-containment-contract.js";
import { readResidentLaunchAttestation } from "./residency/launch-attestation.js";
import { residentGenerationExitPath, residentGenerationsPath, type ResidentGenerationExit } from "./residency/generation-exit.js";

const usage = "Usage: fabric-resident-drain --resident <id-or-prefix-or-directory> --mesh-root <DIR> --expected-release <REAL_OLD_ROOT> --target-release <REAL_NEW_ROOT> [--exit | --resume [--drain <ID>]]";
const help = `${usage}

Fail-closed cooperative drain; this command cannot switch a resident.
A loaded host must advertise fabric-resident-drain-1 and releaseDrain. With a
healthy immutable launch snapshot and the existing live owning Main attestation,
the default asks A to hold/checkpoint/resume, then waits for its durable receipt.
Without --exit, containment is unavailable: A remains serving, B is never launched,
and the result is nonzero containment-unavailable, not release success.
With --exit, an idle compatible host checkpoints, keeps admission held and closes
gracefully. Success requires its exact correlated exited receipt, host-written
stopped generation record and observed process exit. In-flight work refuses exit.
This is a manual operator stop, not complete attempt containment or handover.
Before --exit, reload the active owning Main onto the target release and confirm
config.json selects it. --target-release does not update desired config. The
CLI does not launch or verify the target; the active Main's ordinary recovery or
a later ensureHost/wake uses the desired release through the existing launch path.
With --resume, restore admission on the same still-live resident A only when its
durable receipt is terminal needs-operator with admissionHeld:true, owner.json
still matches the receipt's resident pid/process birth/token/host and launcher,
and no successor generation owns the residency. The result is a correlated
"resumed" receipt with admissionHeld:false; otherwise a typed refusal leaves the
hold intact. --resume does not start or signal any process. --expected-release,
--target-release and --drain are optional with --resume; when supplied they must
match the receipt/owner, and --drain selects one receipt ID instead of the latest
eligible terminal hold. --resume and --exit are mutually exclusive.
All four flags are required without --resume. No environment or live-mesh default is used.
Release roots must be absolute, canonical, existing directories (no symlink aliases).
The expected release is checked against immutable owner.json launch fields, never
against the desired release in mutable config.json. Legacy owners without releaseRoot,
configDigest and a birth-bound handover launcher identity lack launch attestation.
Legacy attested hosts are refused with DRAIN_ADMISSION_PROTOCOL_UNAVAILABLE:
no current legacy request closes admission and checkpoints accepted work.
setActivationFilter skips/consumes input rather than holding it; internal
pauseForRelease is unavailable externally; releaseChange is unconditionally deferred.
There is no unsafe bypass: no actor stop/control, external shutdown, signals,
custody-marker removal, ensureHost, reensure or target launch is attempted. Unsupported preflight
never writes the resident root; negotiated control uses only the request channel.
A scan, free lock, absent owner or empty process group is not a drain/exit proof.
unchanged:true means this command did not mutate state, not that the concurrent
service is frozen. transitionAttempted:false means no transition was attempted.
Observed fields are a read-time snapshot, not a concurrency fence. Legacy
configDigest is checked for structural shape only. Negotiated drain recomputes it
from launch-<digest>.json and the loaded old artifacts, never desired config.json.
When owner.json advertises launchAttestation, its exact launcher-written private
record must match before dispatch and throughout receipt observation. An absent
advertisement preserves cooperative uncontained hold/checkpoint/resume and legacy
refusal; a file alone never grants containment or remote custody. The CLI has no
native host IPC and cannot certify handshake, membership or whole-attempt exit.
After dispatch, uncertainty is needs-operator, never unchanged or release success.
Public JSON paths are relative to the explicit mesh root. Authentication tokens,
Main nonces and private config are never printed; tokens use SHA-256 fingerprints.`;

const options = ["--resident", "--mesh-root", "--expected-release", "--target-release"] as const;
type Option = typeof options[number];

export interface ResidentDrainReceipt {
  ok: boolean;
  phase: "preflight" | EndpointDrainReceipt["phase"];
  outcome: "refused" | "help" | EndpointDrainReceipt["outcome"];
  code: string;
  reason: string;
  resident: string | null;
  expected: string | null;
  target: string | null;
  /** This command did not mutate state; concurrent service activity is not frozen. */
  unchanged: boolean;
  transitionAttempted: boolean;
  drain?: ResidentDrainPublicEvidence;
  /** Read-time owner/config observations, not a lock or complete launch validation. */
  observed?: {
    rootId: string | null;
    hostId: string | null;
    pid: number | null;
    processStartTime: string | null;
    tokenFingerprint: string | null;
    loadedRelease: { releaseRoot: string | null; fabricExtensionPath: string | null };
  };
  rollback: { status: "not-needed" | "not-attempted"; reason: string };
  elapsedMs: number;
  help?: string;
}

export interface ResidentDrainPublicEvidence {
  id: string;
  rootId: string;
  owner: { pid: number; processStartTime: string; hostId: string; tokenFingerprint: string };
  launcher: { pid: number; processStartTime: string; tokenFingerprint: string };
  previous: { releaseRoot: string; configDigest: string };
  target: { releaseRoot: string; configDigest: string };
  terminal: boolean;
  admissionHeld: boolean;
  checkpointReadback: boolean;
  at: number;
  deadlineAt: number;
  resumedAt?: number;
  hostExit?: { pid: number; reason: "stopped"; at: number; processExited: true };
}

const fingerprint = (token: string): string => `sha256:${createHash("sha256").update(token).digest("hex").slice(0, 16)}`;

class Refusal extends Error {
  constructor(readonly code: string, reason: string) { super(reason); }
}

function refuse(code: string, reason: string): never { throw new Refusal(code, reason); }
function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }

function realReleaseRoot(value: string, flag: string): string {
  try {
    if (!path.isAbsolute(value) || value !== fs.realpathSync(value) || !fs.statSync(value).isDirectory()) {
      refuse("INVALID_RELEASE_ROOT", `${flag} must name an absolute, canonical, existing release directory: ${value}`);
    }
    return value;
  } catch (error) {
    if (error instanceof Refusal) throw error;
    return refuse("INVALID_RELEASE_ROOT", `Cannot verify ${flag}: ${message(error)}`);
  }
}

function exactBirth(pid: unknown, birth: unknown): boolean {
  return typeof pid === "number" && Number.isSafeInteger(pid) && pid > 0 &&
    typeof birth === "string" && /^\d+$/.test(birth) &&
    processStartTime(pid) === birth && residentProcessAlive(pid, birth);
}

function realFile(file: unknown): file is string {
  return typeof file === "string" && path.isAbsolute(file) &&
    file === fs.realpathSync(file) && fs.statSync(file).isFile();
}

const DRAIN_TIMEOUT_MS = 120_000;
const REQUEST_TIMEOUT_MS = 30_000;
const RECEIPT_GRACE_MS = 1_000;

/** Explicit in-process test seam; no CLI flag or environment can replace authority. */
export interface ResidentDrainDependencies {
  client?: (meshRoot: string, rootId: string, timeoutMs: number) =>
    Pick<ResidentActorClient, "releaseDrain"> & Partial<Pick<ResidentActorClient, "resumeDrain">>;
  timeoutMs?: number;
}

function readOwnedJson<T>(file: string, probe?: ResidentChannelOwnerProbe): T {
  assertResidentChannelOwned([file], probe);
  if (!fs.lstatSync(file).isFile()) throw new Error(`Not a regular resident identity file: ${file}`);
  return JSON.parse(fs.readFileSync(file, "utf8")) as T;
}

function owningMain(meshRoot: string, root: string, previous: ResidentLaunchSpec, target: string,
  probe?: ResidentChannelOwnerProbe): { main: ResidentMainGeneration; caller: ResidentDrainIntent["caller"]; watch: string[] } {
  const main = readOwnedJson<ResidentMainGeneration>(mainGenerationPath(root), probe);
  if (!main || typeof main.nonce !== "string" || !main.nonce.trim() || main.nonce.startsWith("closed:") ||
      main.rootId !== previous.config.rootId || main.sessionId !== previous.config.sessionId ||
      ![previous.releaseRoot, target].includes(main.releaseRoot) || !exactBirth(main.pid, main.processStartTime) || !mainGenerationCurrent(root, main)) {
    throw new Error("No current birth-bound owning Main generation for this target release");
  }
  const hash = createHash("sha256").update(main.rootId).digest("hex");
  const participants = path.join(meshRoot, "participants");
  // Native records only. Reading MeshStore would register a writer census and
  // violate the refusal/no-effects contract; missing native authority refuses.
  assertResidentChannelOwned([meshRoot, participants], probe);
  const entry = readOwnedJson<MeshStateEntry & { format: number }>(path.join(participants, `${hash}.json`), probe);
  const participant = entry?.value as FabricParticipantRecord | undefined;
  const identity = entry?.updatedBy;
  if (entry?.format !== 1 || entry.key !== `topology/participants/${hash}` ||
      !Number.isFinite(entry.updatedAt) || entry.updatedAt > Date.now() ||
      !participant || participant.format !== 1 || participant.kind !== "root" || participant.remoteHost !== undefined ||
      participant.id !== main.rootId || participant.rootId !== main.rootId || participant.sessionId !== main.sessionId ||
      participant.ownerIdentityId !== main.rootId || typeof participant.ownerHostId !== "string" || !participant.ownerHostId ||
      !["idle", "running"].includes(participant.status) ||
      participant.mainProcess?.host !== os.hostname() || participant.mainProcess.pid !== main.pid ||
      participant.mainProcess.startTime !== main.processStartTime ||
      !identity || identity.id !== main.rootId || identity.kind !== "main" || identity.sessionId !== main.sessionId ||
      identity.verified !== undefined || typeof identity.name !== "string" || !identity.name.trim()) {
    throw new Error("No verified local owning Main root participant identity");
  }
  const leasePath = hostLeasePath(meshRoot, participant.ownerHostId);
  assertResidentChannelOwned([path.dirname(leasePath), leasePath], probe);
  const lease = readHostLeaseCurrent(meshRoot, participant.ownerHostId);
  const now = Date.now();
  if (!lease || lease.id !== participant.ownerHostId || lease.rootId !== main.rootId || lease.identityId !== main.rootId ||
      lease.expiresAt <= now || lease.session?.id !== main.sessionId || lease.session.expiresAt <= now ||
      lease.reloadUntil !== undefined) {
    throw new Error("Owning Main participant has no current matching session lease");
  }
  return { main, caller: { identity: structuredClone(identity), hostId: participant.ownerHostId },
    watch: [participants, path.dirname(leasePath)] };
}

function sameOwner(root: string, owner: ResidentHostOwner, intent: ResidentDrainIntent,
  launchAttestation: AttemptLaunchReceipt | undefined, requireLive = true): boolean {
  // Compare with the initially pinned observation as well as the private record;
  // swapping both owner and record cannot silently replace the negotiated attempt.
  if (launchAttestation === undefined ? owner.launchAttestation !== undefined :
      owner.launchAttestation === undefined ||
      Object.entries(launchAttestation).some(([key, value]) => owner.launchAttestation![key as keyof AttemptLaunchReceipt] !== value)) return false;
  if (owner.launchAttestation !== undefined) readResidentLaunchAttestation(root, owner.launchAttestation);
  return !!owner && owner.releaseRoot === intent.expected.releaseRoot && owner.configDigest === intent.expected.configDigest &&
    owner.fabricExtensionPath === path.join(intent.expected.releaseRoot, "dist/index.js") &&
    owner.pid === intent.expected.owner.pid && owner.processStartTime === intent.expected.owner.processStartTime &&
    owner.token === intent.expected.owner.token && owner.hostId === intent.expected.owner.hostId &&
    owner.handover?.abi === "fabric-resident-1" &&
    ["pid", "processStartTime", "token", "entry", "runtime"].every(key =>
      owner.handover!.launcher[key as keyof typeof intent.expected.launcher] === intent.expected.launcher[key as keyof typeof intent.expected.launcher]) &&
    (!requireLive || (exactBirth(owner.pid, owner.processStartTime) && exactBirth(intent.expected.launcher.pid, intent.expected.launcher.processStartTime)));
}

/** Only ESRCH or a positively observed different birth proves this process gone. */
function processExited(pid: number, birth: string): boolean {
  const current = processStartTime(pid);
  return current !== undefined ? current !== birth : !residentProcessAlive(pid, birth);
}

function stoppedHost(root: string, intent: ResidentDrainIntent, started: number,
  probe?: ResidentChannelOwnerProbe): ResidentGenerationExit | undefined {
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(intent.expected.owner.token)) {
    throw new Error("Resident owner token cannot identify a native generation exit record");
  }
  const file = residentGenerationExitPath(root, intent.expected.owner.token);
  let record: ResidentGenerationExit;
  try { record = readOwnedJson<ResidentGenerationExit>(file, probe); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined; throw error; }
  if (record?.format !== 1 || record.generation !== intent.expected.owner.token || record.writer !== "host" ||
      record.reason !== "stopped" || record.pid !== intent.expected.owner.pid || !Number.isSafeInteger(record.at) ||
      record.at < started || record.at > Date.now() || record.diagnostic !== undefined ||
      (record.code !== undefined && record.code !== 0) || (record.signal !== undefined && record.signal !== null)) {
    throw new Error("Host stopped generation record does not match the exact negotiated owner");
  }
  return record;
}

function checkDrain(receipt: EndpointDrainReceipt, id: string, intent: ResidentDrainIntent, previous: ResidentLaunchSpec, started: number): void {
  if (!receipt || receipt.abi !== RESIDENT_DRAIN_ABI || receipt.id !== id || receipt.rootId !== intent.main.rootId ||
      !receipt.owner || Object.entries(intent.expected.owner).some(([key, value]) => receipt.owner[key as keyof typeof receipt.owner] !== value) ||
      !receipt.launcher || ["pid", "processStartTime", "token", "entry", "runtime"].some(key =>
        receipt.launcher[key as keyof typeof receipt.launcher] !== intent.expected.launcher[key as keyof typeof receipt.launcher]) ||
      JSON.stringify(receipt.previous) !== JSON.stringify(previous) || JSON.stringify(receipt.target) !== JSON.stringify(intent.target) ||
      JSON.stringify(receipt.main) !== JSON.stringify(intent.main) ||
      !Number.isSafeInteger(receipt.at) || receipt.at < started || receipt.at > Date.now() || !Number.isSafeInteger(receipt.deadlineAt) ||
      receipt.deadlineAt < started || (receipt.terminal !== true && receipt.deadlineAt < receipt.at) || typeof receipt.admissionHeld !== "boolean" ||
      typeof receipt.code !== "string" || !/^[A-Z][A-Z0-9_]{0,79}$/.test(receipt.code) || typeof receipt.reason !== "string" || !receipt.reason) {
    throw new Error("Drain receipt correlation/owner/launch/Main evidence is uncertain");
  }
}

/** Legacy refusal is read-only; only an attested cooperative endpoint may hold admission. */
export async function main(argv: string[], io: { out: (text: string) => void } = {
  out: text => process.stdout.write(text),
}, ownerProbe?: ResidentChannelOwnerProbe, dependencies: ResidentDrainDependencies = {}): Promise<number> {
  const started = Date.now();
  const values: Partial<Record<Option, string>> = {};
  let resident: string | null = null;
  let expected: string | null = null;
  let target: string | null = null;
  let observed: ResidentDrainReceipt["observed"];
  let dispatched = false;
  let exitRequested = false;
  let resumeRequested = false;
  let drainSelector: string | undefined;
  const privateTokens = new Set<string>();
  const publicPath = (file: string | null): string | null => file === null ? null :
    path.relative(path.resolve(values["--mesh-root"] ?? process.cwd()), path.resolve(file)) || ".";
  const publicText = (text: string): string => {
    for (const token of privateTokens) text = text.split(token).join("[redacted]");
    // Error paths are diagnostic data too. Never expose an absolute filesystem
    // path embedded in an fs/launch validation error's free-form message.
    return text.replace(/(?<![\w./-])\/(?:[^\s\"'`,;()[\]{}<>:]+\/)*[^\s\"'`,;()[\]{}<>:]+/g, file => publicPath(file)!);
  };
  const emit = (result: ResidentDrainReceipt): void => {
    const safe = { ...result, resident: publicPath(result.resident), expected: publicPath(result.expected), target: publicPath(result.target),
      code: publicText(result.code), reason: publicText(result.reason),
      ...(result.observed ? { observed: { ...result.observed, loadedRelease: {
        releaseRoot: publicPath(result.observed.loadedRelease.releaseRoot),
        fabricExtensionPath: publicPath(result.observed.loadedRelease.fabricExtensionPath) } } } : {}) };
    io.out(JSON.stringify(safe, (_key, value: unknown) => typeof value === "string" ? publicText(value) : value) + "\n");
  };
  const publicDrain = (drain: EndpointDrainReceipt): ResidentDrainPublicEvidence => ({
    id: drain.id, rootId: drain.rootId,
    owner: { pid: drain.owner.pid, processStartTime: drain.owner.processStartTime, hostId: drain.owner.hostId,
      tokenFingerprint: fingerprint(drain.owner.token) },
    launcher: { pid: drain.launcher.pid, processStartTime: drain.launcher.processStartTime,
      tokenFingerprint: fingerprint(drain.launcher.token) },
    previous: { releaseRoot: publicPath(drain.previous.releaseRoot)!, configDigest: drain.previous.digest },
    target: { releaseRoot: publicPath(drain.target.releaseRoot)!, configDigest: drain.target.digest },
    terminal: drain.terminal === true, admissionHeld: drain.admissionHeld, checkpointReadback: drain.checkpointReadback === true,
    at: drain.at, deadlineAt: drain.deadlineAt, ...(drain.resumedAt === undefined ? {} : { resumedAt: drain.resumedAt }),
  });
  const receipt = (ok: boolean, code: string, reason: string): ResidentDrainReceipt => ({
    ok, phase: "preflight", outcome: ok ? "help" : "refused", code, reason,
    resident: resident ?? values["--resident"] ?? null,
    expected: expected ?? values["--expected-release"] ?? null,
    target: target ?? values["--target-release"] ?? null,
    unchanged: true, transitionAttempted: false, ...(observed ? { observed } : {}),
    rollback: { status: "not-needed", reason: "no-transition-attempted" },
    elapsedMs: Math.max(0, Date.now() - started),
  });
  try {
    if (argv.length === 1 && (argv[0] === "--help" || argv[0] === "-h")) {
      emit({ ...receipt(true, "HELP", "Cooperative drain with fail-closed legacy preflight; no target launch is available"), help });
      return 0;
    }
    for (let index = 0; index < argv.length; index++) {
      if (argv[index] === "--exit") {
        if (exitRequested || resumeRequested) refuse("INVALID_ARGUMENTS", `--exit cannot be repeated or combined with --resume. ${usage}`);
        exitRequested = true;
        continue;
      }
      if (argv[index] === "--resume") {
        if (resumeRequested || exitRequested) refuse("INVALID_ARGUMENTS", `--resume cannot be repeated or combined with --exit. ${usage}`);
        resumeRequested = true;
        continue;
      }
      if (argv[index] === "--drain") {
        const id = argv[index + 1];
        if (drainSelector !== undefined || !id?.trim() || id.startsWith("-") ||
            !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(id)) {
          refuse("INVALID_ARGUMENTS", `--drain requires one drain operation ID. ${usage}`);
        }
        drainSelector = id;
        index++;
        continue;
      }
      const option = argv[index] as Option;
      const value = argv[index + 1];
      if (!options.includes(option) || values[option] !== undefined || !value?.trim() || value.startsWith("-")) {
        refuse("INVALID_ARGUMENTS", usage);
      }
      values[option] = value;
      index++;
    }
    if (drainSelector !== undefined && !resumeRequested) refuse("INVALID_ARGUMENTS", `--drain is only valid with --resume. ${usage}`);
    if (resumeRequested) {
      if (values["--resident"] === undefined || values["--mesh-root"] === undefined) {
        refuse("INVALID_ARGUMENTS", `--resume requires --resident and --mesh-root. ${usage}`);
      }
    } else if (options.some(option => values[option] === undefined)) {
      refuse("INVALID_ARGUMENTS", `All four flags are required. ${usage}`);
    }
    if (values["--expected-release"] !== undefined) expected = realReleaseRoot(values["--expected-release"], "--expected-release");
    if (values["--target-release"] !== undefined) target = realReleaseRoot(values["--target-release"], "--target-release");
    if (process.platform !== "linux") refuse("PROCESS_IDENTITY_UNAVAILABLE", "Drain preflight requires birth-bound Linux process identity");
    let meshRoot: string;
    try { meshRoot = fs.realpathSync(values["--mesh-root"]!); }
    catch (error) { return refuse("INVALID_MESH_ROOT", `Cannot resolve explicit --mesh-root: ${message(error)}`); }
    try { resident = resolveResidentDirectory(values["--resident"]!, meshRoot); }
    catch (error) { return refuse("RESIDENT_SELECTOR_INVALID", message(error)); }
    try {
      assertResidentChannelOwned([resident, path.join(resident, "config.json"), path.join(resident, "owner.json"),
        path.join(resident, "requests"), path.join(resident, "responses"),
        ...(exitRequested ? [residentGenerationsPath(resident)] : [])], ownerProbe);
    } catch (error) { return refuse("RESIDENT_CHANNEL_UNOWNED", message(error)); }
    let config: ResidentHostConfig;
    let owner: ResidentHostOwner;
    try {
      config = JSON.parse(fs.readFileSync(path.join(resident, "config.json"), "utf8")) as ResidentHostConfig;
      owner = JSON.parse(fs.readFileSync(path.join(resident, "owner.json"), "utf8")) as ResidentHostOwner;
      if (!config || typeof config !== "object" || !owner || typeof owner !== "object") throw new Error("Config and owner must be objects");
    } catch { return refuse("RESIDENT_STATE_INVALID", "Cannot read resident identity: config/owner state is unavailable or invalid"); }
    for (const token of [owner.token, owner.handover?.launcher?.token]) {
      if (typeof token === "string" && token) privateTokens.add(token);
    }
    // Record only fields actually read from config/owner, never desired release
    // selectors. These observations do not freeze or attest concurrent service.
    observed = {
      rootId: typeof config.rootId === "string" ? config.rootId : null,
      hostId: typeof owner.hostId === "string" ? owner.hostId : null,
      pid: typeof owner.pid === "number" ? owner.pid : null,
      processStartTime: typeof owner.processStartTime === "string" ? owner.processStartTime : null,
      tokenFingerprint: typeof owner.token === "string" ? fingerprint(owner.token) : null,
      loadedRelease: {
        releaseRoot: typeof owner.releaseRoot === "string" ? owner.releaseRoot : null,
        fabricExtensionPath: typeof owner.fabricExtensionPath === "string" ? owner.fabricExtensionPath : null,
      },
    };
    try {
      if (config.format !== 1 || owner.format !== 1 || typeof config.rootId !== "string" || !config.rootId.trim() ||
          typeof config.meshRoot !== "string" || typeof config.residencyRoot !== "string" ||
          owner.hostId !== residentHostId(config.rootId) || typeof owner.token !== "string" || !owner.token.trim() ||
          fs.realpathSync(config.meshRoot) !== meshRoot || fs.realpathSync(config.residencyRoot) !== resident ||
          fs.realpathSync(residentRoot(meshRoot, config.rootId)) !== resident) {
        refuse("RESIDENT_IDENTITY_MISMATCH", "Resident directory/config/owner/explicit mesh binding mismatch");
      }
    } catch (error) {
      if (error instanceof Refusal) throw error;
      return refuse("RESIDENT_IDENTITY_MISMATCH", `Cannot verify resident mesh binding: ${message(error)}`);
    }
    if (resumeRequested) {
      const shape = (r: EndpointDrainReceipt | undefined): r is EndpointDrainReceipt => {
        if (!r || typeof r !== "object" || r.abi !== RESIDENT_DRAIN_ABI || typeof r.id !== "string" ||
            !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(r.id) ||
            r.rootId !== config.rootId || !r.owner || typeof r.owner.pid !== "number" ||
            typeof r.owner.processStartTime !== "string" || typeof r.owner.token !== "string" ||
            typeof r.owner.hostId !== "string" || !r.launcher ||
            typeof r.launcher.pid !== "number" || typeof r.launcher.processStartTime !== "string" ||
            typeof r.launcher.token !== "string" || typeof r.launcher.entry !== "string" ||
            typeof r.launcher.runtime !== "string" || !r.previous ||
            typeof r.previous.releaseRoot !== "string" || typeof r.previous.digest !== "string" ||
            !r.target || typeof r.target.releaseRoot !== "string" || typeof r.target.digest !== "string" ||
            !r.main || typeof r.main.rootId !== "string" || typeof r.main.sessionId !== "string" ||
            typeof r.phase !== "string" || typeof r.outcome !== "string" ||
            typeof r.code !== "string" || typeof r.reason !== "string" ||
            typeof r.terminal !== "boolean" || typeof r.admissionHeld !== "boolean" ||
            !Number.isSafeInteger(r.at) || !Number.isSafeInteger(r.deadlineAt)) return false;
        return true;
      };
      const eligible = (r: EndpointDrainReceipt): boolean => r.terminal === true &&
        r.phase === "needs-operator" && r.outcome === "needs-operator" && r.admissionHeld === true;
      const readReceipt = (id: string): EndpointDrainReceipt | undefined => {
        const file = residentDrainReceiptPath(resident!, id);
        try { return readOwnedJson<EndpointDrainReceipt>(file, ownerProbe); }
        catch (error) {
          if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
          throw error;
        }
      };
      let selected: EndpointDrainReceipt | undefined;
      if (drainSelector !== undefined) {
        let candidate: EndpointDrainReceipt | undefined;
        try { candidate = readReceipt(drainSelector); }
        catch { return refuse("DRAIN_RECEIPT_INVALID", "Selected drain receipt is unreadable or not exclusively owned"); }
        if (!candidate) return refuse("DRAIN_RECEIPT_NOT_FOUND", "Selected drain receipt does not exist");
        if (!shape(candidate)) return refuse("DRAIN_RECEIPT_INVALID", "Selected drain receipt is malformed");
        if (candidate.id !== drainSelector) return refuse("DRAIN_RECEIPT_MISMATCH", "Selected drain receipt ID does not match the --drain selector");
        if (!eligible(candidate)) return refuse("DRAIN_RESUME_NOT_ELIGIBLE", "Selected receipt is not a terminal needs-operator hold with admissionHeld:true");
        selected = candidate;
      } else {
        let files: string[] = [];
        try { files = fs.readdirSync(resident).filter(name => /^drain-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.json$/i.test(name)); }
        catch (error) { return refuse("DRAIN_RECEIPT_INVALID", `Cannot scan resident drain receipts: ${message(error)}`); }
        let sawReceipt = false;
        for (const file of files) {
          const id = file.slice("drain-".length, -".json".length);
          let candidate: EndpointDrainReceipt | undefined;
          try { candidate = readReceipt(id); } catch { continue; }
          if (!shape(candidate)) continue;
          if (candidate.id !== id) return refuse("DRAIN_RECEIPT_MISMATCH", "A resident drain receipt is misfiled under a different drain ID");
          sawReceipt = true;
          if (eligible(candidate) && (!selected || candidate.at > selected.at)) selected = candidate;
        }
        if (!selected) {
          return refuse(sawReceipt ? "DRAIN_RESUME_NOT_ELIGIBLE" : "DRAIN_RECEIPT_NOT_FOUND",
            sawReceipt ? "No durable terminal needs-operator hold with admissionHeld:true is available to resume"
              : "No durable resident drain receipt exists to resume");
        }
      }
      const heldReceipt: EndpointDrainReceipt = selected;
      const sameOwnerFields = (current: ResidentHostOwner, receipt: EndpointDrainReceipt): boolean =>
        current.pid === receipt.owner.pid && current.processStartTime === receipt.owner.processStartTime &&
        current.token === receipt.owner.token && current.hostId === receipt.owner.hostId;
      if (!sameOwnerFields(owner, heldReceipt)) {
        const liveSuccessor = typeof owner.pid === "number" && typeof owner.processStartTime === "string" &&
          exactBirth(owner.pid, owner.processStartTime) &&
          (owner.pid !== heldReceipt.owner.pid || owner.processStartTime !== heldReceipt.owner.processStartTime);
        return refuse(liveSuccessor ? "SUCCESSOR_GENERATION_PRESENT" : "RESIDENT_OWNER_MISMATCH",
          liveSuccessor ? "A different live resident generation owns the residency; the former resident is not resumed"
            : "Current owner identity does not match the terminal drain receipt; the former resident is not resumed");
      }
      const launchAttestation = owner.launchAttestation === undefined ? undefined :
        readResidentLaunchAttestation(resident, owner.launchAttestation);
      const launcher = owner.handover?.launcher;
      if (!owner.releaseRoot || !owner.fabricExtensionPath || !owner.configDigest || !launcher) {
        return refuse("MISSING_LAUNCH_ATTESTATION", "Missing immutable releaseRoot, fabricExtensionPath, configDigest or handover launcher identity");
      }
      if (typeof owner.processStartTime !== "string" || !/^\d+$/.test(owner.processStartTime)) {
        return refuse("RESIDENT_BIRTH_MISSING", "Resident owner has no valid Linux process birth; PID-only identity is insufficient");
      }
      if (!exactBirth(owner.pid, owner.processStartTime)) {
        return refuse("RESIDENT_OWNER_MISMATCH", "Resident PID is not the exact live process recorded by owner.json");
      }
      if (owner.handover?.abi !== "fabric-resident-1" || !/^[0-9a-f]{64}$/.test(owner.configDigest) ||
          typeof launcher.token !== "string" || !launcher.token.trim() ||
          typeof launcher.processStartTime !== "string" || !/^\d+$/.test(launcher.processStartTime) ||
          !Number.isSafeInteger(launcher.pid) || launcher.pid <= 0 ||
          launcher.entry !== path.join(owner.releaseRoot, "dist/residency/pi-entry.js") ||
          owner.fabricExtensionPath !== path.join(owner.releaseRoot, "dist/index.js") ||
          typeof launcher.runtime !== "string" || !launcher.runtime) {
        return refuse("MISSING_LAUNCH_ATTESTATION", "Malformed configDigest or handover launcher identity");
      }
      if (!exactBirth(launcher.pid, launcher.processStartTime)) {
        return refuse("LAUNCHER_BIRTH_MISMATCH", "Handover launcher PID is not its exact recorded live Linux birth");
      }
      try {
        if (!realFile(owner.fabricExtensionPath) || !realFile(launcher.entry) || !realFile(launcher.runtime)) {
          return refuse("MISSING_LAUNCH_ATTESTATION", "Immutable launch entry/extension/runtime must be canonical existing files");
        }
      } catch (error) {
        if (error instanceof Refusal) throw error;
        return refuse("MISSING_LAUNCH_ATTESTATION", `Cannot verify immutable launch files: ${message(error)}`);
      }
      if (owner.drain?.abi !== RESIDENT_DRAIN_ABI || !Array.isArray(owner.commands) ||
          !owner.commands.includes("releaseDrain") || !owner.commands.includes("resumeDrain") || owner.requestFence !== 1) {
        return refuse("DRAIN_ADMISSION_PROTOCOL_UNAVAILABLE",
          "Loaded resident does not advertise the resumeDrain capability; no admission was changed");
      }
      const launcherMatches = (candidate: ResidentHostOwner["handover"] extends { launcher: infer L } | undefined ? L : never): boolean =>
        ["pid", "processStartTime", "token", "entry", "runtime"].every(key =>
          (candidate as unknown as Record<string, unknown>)[key] ===
          (launcher as unknown as Record<string, unknown>)[key]);
      if (!heldReceipt.launcher || !launcherMatches(heldReceipt.launcher as unknown as NonNullable<ResidentHostOwner["handover"]>["launcher"])) {
        return refuse("DRAIN_RECEIPT_MISMATCH", "Terminal receipt launcher identity does not match the current owner launcher");
      }
      let previous: ResidentLaunchSpec;
      try {
        const loaded = readOwnedJson<ResidentHostConfig>(path.join(resident, `launch-${owner.configDigest}.json`), ownerProbe);
        previous = residentLaunchSpec(loaded, launcher.entry, launcher.runtime);
        if (previous.digest !== owner.configDigest || previous.releaseRoot !== owner.releaseRoot ||
            loaded.rootId !== config.rootId || loaded.meshRoot !== meshRoot || loaded.residencyRoot !== resident) {
          throw new Error("Immutable loaded snapshot does not match owner/config/topology");
        }
      } catch { return refuse("LOADED_SNAPSHOT_INVALID", "Immutable loaded launch snapshot/artifact cannot be verified against the owner digest"); }
      if ((expected !== null && expected !== previous.releaseRoot) ||
          (target !== null && target !== heldReceipt.target.releaseRoot) ||
          JSON.stringify(heldReceipt.previous) !== JSON.stringify(previous) ||
          heldReceipt.rootId !== config.rootId ||
          heldReceipt.main.rootId !== config.rootId || heldReceipt.main.sessionId !== config.sessionId) {
        return refuse("DRAIN_RECEIPT_MISMATCH", "Terminal receipt does not correlate with the current owner, loaded snapshot and selectors");
      }
      expected = previous.releaseRoot;
      target = heldReceipt.target.releaseRoot;
      let authority: ReturnType<typeof owningMain>;
      try { authority = owningMain(meshRoot, resident, previous, target, ownerProbe); }
      catch { return refuse("MAIN_AUTHORITY_UNAVAILABLE", "No current birth-bound local owning Main generation, root participant and session lease"); }
      const liveOwnerMatches = (current: ResidentHostOwner | undefined): boolean => {
        if (!current || current.releaseRoot !== previous.releaseRoot || current.configDigest !== previous.digest ||
            current.fabricExtensionPath !== owner.fabricExtensionPath || !sameOwnerFields(current, heldReceipt) ||
            current.handover?.abi !== "fabric-resident-1" || !launcherMatches(current.handover.launcher) ||
            JSON.stringify(current.launchAttestation) !== JSON.stringify(owner.launchAttestation) ||
            exactBirth(owner.pid, owner.processStartTime!) !== true ||
            exactBirth(launcher.pid, launcher.processStartTime) !== true ||
            current.requestFence !== 1 || current.drain?.abi !== RESIDENT_DRAIN_ABI) return false;
        return Array.isArray(current.commands) && current.commands.includes("resumeDrain");
      };
      const intent: ResidentDrainResumeIntent = { caller: authority.caller, drainId: heldReceipt.id,
        expected: { releaseRoot: previous.releaseRoot, configDigest: previous.digest,
          owner: { pid: owner.pid, processStartTime: owner.processStartTime, token: owner.token, hostId: owner.hostId },
          launcher } };
      const timeoutMs = dependencies.timeoutMs ?? DRAIN_TIMEOUT_MS;
      if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > DRAIN_TIMEOUT_MS) {
        return refuse("INVALID_ARGUMENTS", "Resume deadline must be finite and bounded");
      }
      const requestTimeoutMs = Math.min(timeoutMs, REQUEST_TIMEOUT_MS);
      const currentOwner = readOwnedJson<ResidentHostOwner>(path.join(resident, "owner.json"), ownerProbe);
      if (!liveOwnerMatches(currentOwner)) {
        return refuse("RESIDENT_IDENTITY_MISMATCH", "Resident owner/capability changed before resume dispatch; no request was sent");
      }
      const currentMain = owningMain(meshRoot, resident, previous, target, ownerProbe);
      if (JSON.stringify(currentMain.caller) !== JSON.stringify(authority.caller)) {
        return refuse("MAIN_AUTHORITY_UNAVAILABLE", "Owning Main changed before resume dispatch; no request was sent");
      }
      const correlated = (receipt: EndpointDrainReceipt | undefined): receipt is EndpointDrainReceipt =>
        shape(receipt) && receipt.id === heldReceipt.id && receipt.rootId === heldReceipt.rootId &&
        receipt.owner.pid === heldReceipt.owner.pid && receipt.owner.processStartTime === heldReceipt.owner.processStartTime &&
        receipt.owner.token === heldReceipt.owner.token && receipt.owner.hostId === heldReceipt.owner.hostId &&
        receipt.launcher.pid === heldReceipt.launcher.pid && receipt.launcher.processStartTime === heldReceipt.launcher.processStartTime &&
        receipt.launcher.token === heldReceipt.launcher.token && receipt.launcher.entry === heldReceipt.launcher.entry &&
        receipt.launcher.runtime === heldReceipt.launcher.runtime &&
        JSON.stringify(receipt.previous) === JSON.stringify(heldReceipt.previous) &&
        JSON.stringify(receipt.target) === JSON.stringify(heldReceipt.target) &&
        JSON.stringify(receipt.main) === JSON.stringify(heldReceipt.main);
      const abort = new AbortController();
      const timer = setTimeout(() => abort.abort(), requestTimeoutMs);
      try {
        const client = dependencies.client?.(meshRoot, config.rootId, requestTimeoutMs) ??
          new ResidentActorClient(meshRoot, config.rootId, requestTimeoutMs);
        if (typeof client.resumeDrain !== "function") {
          return refuse("DRAIN_ADMISSION_PROTOCOL_UNAVAILABLE", "Client does not implement resumeDrain; no request was sent");
        }
        dispatched = true;
        const response = await client.resumeDrain(intent, abort.signal);
        const drain = response.drain;
        if (!correlated(drain) || typeof drain.code !== "string" || !drain.reason.trim()) {
          throw new Error("Resident returned no correlated resume receipt");
        }
        if (drain.terminal === true && drain.phase === "refused" && drain.outcome === "refused") {
          const after = readOwnedJson<ResidentHostOwner>(path.join(resident, "owner.json"), ownerProbe);
          if (!liveOwnerMatches(after)) throw new Error("Resident owner changed while refusing operator resume");
          const admissionHeld = drain.admissionHeld === true;
          emit({ ...receipt(false, drain.code, admissionHeld
            ? "Resident refused to resume admission; the terminal hold remains in place."
            : "Resident refused to resume admission; admission is not held, so no terminal hold remains."),
            phase: "refused", outcome: "refused", unchanged: false, transitionAttempted: true,
            drain: publicDrain(drain), rollback: { status: "not-attempted", reason: admissionHeld ? "terminal-hold-retained" : "admission-not-held" } });
          return 1;
        }
        if (drain.terminal === true && drain.phase === "needs-operator" && drain.outcome === "needs-operator" &&
            drain.code === "DRAIN_RESUME_UNCERTAIN" && drain.admissionHeld === true) {
          const after = readOwnedJson<ResidentHostOwner>(path.join(resident, "owner.json"), ownerProbe);
          if (!liveOwnerMatches(after)) throw new Error("Resident owner changed while reporting resume uncertainty");
          emit({ ...receipt(false, drain.code, "Resident admission state is uncertain after resume; inspect the durable receipt before retrying."),
            phase: "needs-operator", outcome: "needs-operator", unchanged: false, transitionAttempted: true,
            drain: publicDrain(drain), rollback: { status: "not-attempted", reason: "resumed-receipt-unconfirmed" } });
          return 1;
        }
        if (!response.ok) throw new Error("Resident rejected resume without a correlated terminal refusal");
        if (drain.phase !== "resumed" || drain.outcome !== "resumed" || drain.terminal !== true ||
            drain.admissionHeld !== false || !Number.isSafeInteger(drain.resumedAt) ||
            drain.resumedAt! < started || drain.resumedAt! > Date.now() || !/^[A-Z][A-Z0-9_]{0,79}$/.test(drain.code)) {
          throw new Error("Unexpected or incomplete resumed receipt");
        }
        let durable: EndpointDrainReceipt;
        try { durable = readOwnedJson<EndpointDrainReceipt>(residentDrainReceiptPath(resident, heldReceipt.id), ownerProbe); }
        catch { throw new Error("Resumed receipt durable readback is unavailable"); }
        if (!correlated(durable) || JSON.stringify(durable) !== JSON.stringify(drain)) {
          throw new Error("Resumed receipt durable readback differs from the host response");
        }
        const after = readOwnedJson<ResidentHostOwner>(path.join(resident, "owner.json"), ownerProbe);
        if (!liveOwnerMatches(after)) throw new Error("Resident owner changed during resume; no successor generation is authorized");
        emit({ ...receipt(true, drain.code, "Resident admission restored on the same live resident; no target launch was authorized."),
          phase: "resumed", outcome: "resumed", unchanged: false, transitionAttempted: true,
          drain: publicDrain(durable), rollback: { status: "not-attempted", reason: "same-resident-admission-restored" } });
        return 0;
      } finally { clearTimeout(timer); }
    }
    if (expected === null || target === null) return refuse("INVALID_ARGUMENTS", `All four flags are required. ${usage}`);
    // Check both immutable loaded-path fields before the capability check so a
    // legacy owner can still prove a mismatch. Never use config.fabricExtensionPath.
    if (!resumeRequested && ((owner.releaseRoot !== undefined && owner.releaseRoot !== expected) ||
        (owner.fabricExtensionPath !== undefined && owner.fabricExtensionPath !== path.join(expected!, "dist/index.js")))) {
      refuse("EXPECTED_RELEASE_MISMATCH", "Immutable owner releaseRoot/fabricExtensionPath does not match --expected-release");
    }
    // Optional only for existing uncontained cooperative hosts. An advertised
    // receipt must have an authentic private launcher record; never reconstruct it
    // from owner paths/timestamps or treat an orphan record as native custody.
    const launchAttestation = owner.launchAttestation === undefined ? undefined :
      readResidentLaunchAttestation(resident, owner.launchAttestation);
    const launcher = owner.handover?.launcher;
    if (!owner.releaseRoot || !owner.fabricExtensionPath || !owner.configDigest || !launcher) {
      refuse("MISSING_LAUNCH_ATTESTATION", "Missing immutable releaseRoot, fabricExtensionPath, configDigest or handover launcher identity; legacy loaded paths alone cannot authorize drain");
    }
    if (typeof owner.processStartTime !== "string" || !/^\d+$/.test(owner.processStartTime)) {
      refuse("RESIDENT_BIRTH_MISSING", "Resident owner has no valid Linux process birth; PID-only identity is insufficient");
    }
    if (!exactBirth(owner.pid, owner.processStartTime)) {
      refuse("RESIDENT_BIRTH_MISMATCH", "Resident PID is not the exact live process recorded by owner.json (birth unavailable or mismatched)");
    }
    if (owner.handover?.abi !== "fabric-resident-1" || !/^[0-9a-f]{64}$/.test(owner.configDigest) ||
        typeof launcher.token !== "string" || !launcher.token.trim() ||
        typeof launcher.processStartTime !== "string" || !/^\d+$/.test(launcher.processStartTime) ||
        !Number.isSafeInteger(launcher.pid) || launcher.pid <= 0 ||
        launcher.entry !== path.join(expected, "dist/residency/pi-entry.js") ||
        typeof launcher.runtime !== "string" || !launcher.runtime) {
      refuse("MISSING_LAUNCH_ATTESTATION", "Malformed configDigest or handover launcher identity; complete immutable launch attestation is required");
    }
    if (!exactBirth(launcher.pid, launcher.processStartTime)) {
      refuse("LAUNCHER_BIRTH_MISMATCH", "Handover launcher PID is not its exact recorded live Linux birth");
    }
    try {
      if (!realFile(owner.fabricExtensionPath) || !realFile(launcher.entry) || !realFile(launcher.runtime)) {
        refuse("MISSING_LAUNCH_ATTESTATION", "Immutable launch entry/extension/runtime must be canonical existing files");
      }
    } catch (error) {
      if (error instanceof Refusal) throw error;
      return refuse("MISSING_LAUNCH_ATTESTATION", `Cannot verify immutable launch files: ${message(error)}`);
    }
    if (owner.drain?.abi !== RESIDENT_DRAIN_ABI || !Array.isArray(owner.commands) ||
        !owner.commands.includes("releaseDrain") || owner.requestFence !== 1) {
      refuse("DRAIN_ADMISSION_PROTOCOL_UNAVAILABLE", "Structural launch identity is available (configDigest shape only, digest not recomputed/validated). No current legacy request closes admission and checkpoints accepted work. setActivationFilter skips/consumes rather than holds; pauseForRelease is internal and unavailable externally; releaseChange is unconditionally deferred. No safe drain/exit proof or unsafe bypass is available; no transition attempted.");
    }
    let previous: ResidentLaunchSpec;
    try {
      const loaded = readOwnedJson<ResidentHostConfig>(path.join(resident, `launch-${owner.configDigest}.json`), ownerProbe);
      previous = residentLaunchSpec(loaded, launcher.entry, launcher.runtime);
      if (previous.digest !== owner.configDigest || previous.releaseRoot !== expected || loaded.rootId !== config.rootId ||
          loaded.meshRoot !== meshRoot || loaded.residencyRoot !== resident || expected === target) {
        throw new Error("Immutable loaded snapshot does not match owner/config/topology or target equals current release");
      }
    } catch { return refuse("LOADED_SNAPSHOT_INVALID", "Immutable loaded launch snapshot/artifact cannot be verified against the owner digest"); }
    let targetSpec: ResidentLaunchSpec;
    try {
      targetSpec = residentLaunchSpec({ ...structuredClone(previous.config),
        fabricExtensionPath: path.join(target, "dist/index.js"), workerPath: path.join(target, "dist/worker.js") },
      path.join(target, "dist/residency/pi-entry.js"), previous.runtime);
      assertHandoverTopology(previous, targetSpec);
    } catch { return refuse("TARGET_SNAPSHOT_INVALID", "Target artifact/config cannot be pinned without changing the loaded topology"); }
    if (exitRequested) {
      if (config.fabricExtensionPath !== path.join(target, "dist/index.js") || config.workerPath !== path.join(target, "dist/worker.js")) {
        refuse("CONFIG_RELEASE_MISMATCH", "Before --exit, reload the active Main onto the target release and confirm config.json selects it; --target-release does not update desired config");
      }
      try { assertHandoverTopology(previous, { ...targetSpec, config }); }
      catch { return refuse("CONFIG_RELEASE_MISMATCH", "Desired target config must retain the loaded actor/session/mesh topology"); }
    }
    let authority: ReturnType<typeof owningMain>;
    try { authority = owningMain(meshRoot, resident, previous, target, ownerProbe); }
    catch { return refuse("MAIN_AUTHORITY_UNAVAILABLE", "No current birth-bound local owning Main generation, root participant and session lease"); }
    if (exitRequested && authority.main.releaseRoot !== target) {
      refuse("ACTIVE_RELEASE_MISMATCH", "Before --exit, reload the current owning Main onto the target release so ordinary recovery cannot restart the old release");
    }
    const timeoutMs = dependencies.timeoutMs ?? DRAIN_TIMEOUT_MS;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > DRAIN_TIMEOUT_MS) refuse("INVALID_ARGUMENTS", "Drain deadline must be finite and bounded");
    const intent: ResidentDrainIntent = { caller: authority.caller, main: authority.main, target: targetSpec,
      expected: { releaseRoot: expected, configDigest: previous.digest,
        owner: { pid: owner.pid, processStartTime: owner.processStartTime!, token: owner.token, hostId: owner.hostId }, launcher }, timeoutMs,
      ...(exitRequested ? { exit: true } : {}) };
    const requestStarted = Date.now();
    const requestTimeoutMs = Math.min(timeoutMs, REQUEST_TIMEOUT_MS);
    let deadline = requestStarted + requestTimeoutMs;
    const abort = new AbortController();
    let dirty = true;
    let wake: (() => void) | undefined;
    let watchError: Error | undefined;
    const notify = (): void => { dirty = true; wake?.(); };
    const watchers: fs.FSWatcher[] = [];
    let timer = setTimeout(() => { abort.abort(); notify(); }, requestTimeoutMs);
    let exitGrace: ReturnType<typeof setTimeout> | undefined;
    try {
      // Subscribe before dispatch and read after every event: no lost-receipt
      // window, no polling, and a ref'd deadline for the standalone CLI.
      for (const directory of [resident, ...authority.watch, ...(exitRequested ? [residentGenerationsPath(resident)] : [])]) {
        const watcher = fs.watch(directory, { persistent: false }, notify);
        watcher.on("error", error => { watchError = error; notify(); });
        watchers.push(watcher);
      }
      const current = readOwnedJson<ResidentHostOwner>(path.join(resident, "owner.json"), ownerProbe);
      if (!sameOwner(resident, current, intent, launchAttestation) || current.drain?.abi !== RESIDENT_DRAIN_ABI ||
          !current.commands?.includes("releaseDrain") || current.requestFence !== 1) {
        refuse("RESIDENT_IDENTITY_MISMATCH", "Resident owner/capability changed before dispatch; no request was sent");
      }
      const currentMain = owningMain(meshRoot, resident, previous, target, ownerProbe);
      if (JSON.stringify(currentMain.main) !== JSON.stringify(intent.main) ||
          JSON.stringify(currentMain.caller) !== JSON.stringify(intent.caller)) {
        refuse("MAIN_AUTHORITY_UNAVAILABLE", "Owning Main changed before dispatch; no request was sent");
      }
      const client = dependencies.client?.(meshRoot, config.rootId, requestTimeoutMs) ??
        new ResidentActorClient(meshRoot, config.rootId, requestTimeoutMs);
      dispatched = true;
      const response = await client.releaseDrain(intent, abort.signal);
      const initial = response.drain;
      if (!initial || typeof initial.id !== "string" ||
          !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(initial.id)) {
        throw new Error("Resident returned no correlated cooperative drain receipt");
      }
      checkDrain(initial, initial.id, intent, previous, requestStarted);
      // A precommit refusal is returned on the fenced request exchange, not a
      // committed drain file. Require complete correlation before reporting it.
      if (initial.terminal === true && initial.phase === "refused" && initial.outcome === "refused" && !initial.admissionHeld) {
        if (!sameOwner(resident, readOwnedJson<ResidentHostOwner>(path.join(resident, "owner.json"), ownerProbe), intent, launchAttestation)) {
          throw new Error("Resident owner changed while refusing operator drain");
        }
        emit({ ...receipt(false, initial.code, "Resident refused cooperative drain; no target launch was authorized."),
          phase: "refused", outcome: "refused", unchanged: false, transitionAttempted: true, drain: publicDrain(initial),
          rollback: { status: "not-attempted", reason: "no-target-launch-authorized" } });
        return 1;
      }
      if (!response.ok) throw new Error("Resident rejected drain without a correlated terminal refusal");
      if (abort.signal.aborted || initial.deadlineAt > requestStarted + requestTimeoutMs + timeoutMs ||
          initial.deadlineAt > Date.now() + timeoutMs) throw new Error("Unbounded or expired drain handshake");
      // The resident starts its finite drain clock on pickup, not publication.
      // Keep the handshake budget separate, then allow one bounded receipt grace
      // for the resident's natural timeout/resume receipt to reach durable disk.
      clearTimeout(timer);
      deadline = initial.deadlineAt + RECEIPT_GRACE_MS;
      timer = setTimeout(notify, Math.max(0, deadline - Date.now()));
      const receiptPath = residentDrainReceiptPath(resident, initial.id);
      const expired = (): void => {
        if (Date.now() >= deadline) throw new Error("Finite drain deadline expired; A resume/terminal state is unconfirmed");
      };
      for (;;) {
        if (watchError) throw watchError;
        if (!dirty && Date.now() >= deadline) dirty = true;
        if (!dirty) {
          await new Promise<void>(resolve => { wake = resolve; if (dirty) resolve(); });
          wake = undefined;
          continue;
        }
        dirty = false;
        let currentOwner: ResidentHostOwner | undefined;
        try {
          currentOwner = readOwnedJson<ResidentHostOwner>(path.join(resident, "owner.json"), ownerProbe);
          if (!currentOwner || typeof currentOwner !== "object") throw new Error("Resident owner is not a valid identity record");
        }
        catch (error) { if (!exitRequested || (error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
        if (exitRequested
          ? currentOwner?.token === intent.expected.owner.token && !sameOwner(resident, currentOwner, intent, launchAttestation, false)
          : !currentOwner || !sameOwner(resident, currentOwner, intent, launchAttestation)) {
          throw new Error("Exact resident owner changed or exited during drain; no successor is authorized by this CLI");
        }
        const currentMain = owningMain(meshRoot, resident, previous, target, ownerProbe);
        if (JSON.stringify(currentMain.main) !== JSON.stringify(intent.main) ||
            JSON.stringify(currentMain.caller) !== JSON.stringify(intent.caller)) throw new Error("Owning Main authority changed during drain");
        let durable: EndpointDrainReceipt;
        try { durable = readOwnedJson<EndpointDrainReceipt>(receiptPath, ownerProbe); }
        catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") { expired(); continue; } throw error; }
        checkDrain(durable, initial.id, intent, previous, requestStarted);
        if (durable.deadlineAt !== initial.deadlineAt || durable.at < initial.at) throw new Error("Drain receipt deadline/sequence changed");
        if (durable.phase === "exited" || durable.outcome === "exited") {
          if (!exitRequested || durable.phase !== "exited" || durable.outcome !== "exited" || durable.terminal !== true ||
              durable.admissionHeld !== true || durable.checkpointReadback !== true || durable.resumedAt !== undefined) {
            throw new Error("Unexpected or incomplete operator exit receipt");
          }
          const stopped = stoppedHost(resident, intent, requestStarted, ownerProbe);
          if (!stopped || currentOwner?.token === intent.expected.owner.token || !processExited(intent.expected.owner.pid, intent.expected.owner.processStartTime)) {
            // Native exit is not an fs.watch event for this non-parent CLI. Owner
            // withdrawal/generation publication normally wake us; one short,
            // non-recurring grace read covers publication just before process exit.
            // The existing finite deadline remains the final safety-net read.
            exitGrace ??= setTimeout(notify, RECEIPT_GRACE_MS);
            expired();
            continue;
          }
          emit({ ...receipt(true, durable.code, "Resident host exited after checkpoint; target was not launched or verified serving by this CLI. Ordinary recovery is a separate launch path."),
            phase: "exited", outcome: "exited", unchanged: false, transitionAttempted: true,
            drain: { ...publicDrain(durable), hostExit: { pid: stopped.pid, reason: "stopped", at: stopped.at, processExited: true } },
            rollback: { status: "not-attempted", reason: "no-target-launch-authorized" } });
          return 0;
        }
        if (!currentOwner || !sameOwner(resident, currentOwner, intent, launchAttestation)) {
          throw new Error("Exact resident owner exited without a correlated operator exit receipt");
        }
        // Always inspect durable terminal evidence once at the deadline before
        // reporting uncertainty; a same-turn timer must not hide a resume.
        if (!durable.terminal && ["held", "checkpointed"].includes(durable.phase) && ["held", "checkpointed"].includes(durable.outcome)) { expired(); continue; }
        if (durable.terminal !== true || !(["refused", "held", "checkpointed", "needs-operator", "rolled-back"].includes(durable.phase)) ||
            !["containment-unavailable", "resumed", "refused", "needs-operator"].includes(durable.outcome) ||
            (durable.outcome === "needs-operator" && durable.phase !== "needs-operator") ||
            (durable.outcome === "refused" && (durable.phase !== "refused" || durable.admissionHeld)) ||
            (["resumed", "containment-unavailable"].includes(durable.outcome) && (durable.admissionHeld ||
              !Number.isSafeInteger(durable.resumedAt) || durable.resumedAt! < requestStarted || durable.resumedAt! > Date.now())) ||
            (durable.outcome === "containment-unavailable" && (durable.phase !== "checkpointed" || durable.checkpointReadback !== true))) {
          throw new Error("Unexpected or still-held terminal drain state; release success/resume cannot be claimed");
        }
        emit({ ...receipt(false, durable.code, `Cooperative drain returned ${durable.outcome}; no target launch was authorized.`),
          phase: durable.phase, outcome: durable.outcome, unchanged: false, transitionAttempted: true, drain: publicDrain(durable),
          rollback: { status: "not-attempted", reason: "no-target-launch-authorized" } });
        return 1;
      }
    } finally {
      clearTimeout(timer);
      if (exitGrace !== undefined) clearTimeout(exitGrace);
      for (const watcher of watchers) watcher.close();
    }
  } catch (error) {
    const result = receipt(false, error instanceof Refusal || error instanceof ContainmentUnavailableError ? error.code : "PREFLIGHT_READ_FAILED", message(error));
    emit(dispatched ? { ...result, phase: "needs-operator", outcome: "needs-operator", code: "DRAIN_OUTCOME_UNKNOWN",
      reason: "Finite drain deadline expired or terminal evidence is uncertain; inspect the private resident receipt. No target launch was authorized.",
      unchanged: false, transitionAttempted: true, rollback: { status: "not-attempted", reason: "terminal-state-unconfirmed" } } : result);
    return 1;
  }
}
