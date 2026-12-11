import { randomUUID } from "node:crypto";
import { parseWorkItem, readWorkItem } from "../agents/work-item.js";
import { parseAgentNice } from "../agents/priority.js";
import { PARTICIPANT_NAME_PATTERN as ACTOR_NAME_PATTERN } from "../topology/participant-name.js";
import fs from "node:fs";
import path from "node:path";
import type { FabricCapabilityRequirement } from "../components/types.js";
import { writeJsonAtomic } from "../core/atomic-write.js";
import type { FabricAgentTransport, FabricPythonRuntime } from "../config.js";
import { isFabricThinking, type FabricThinking } from "../thinking.js";
import { resolveActorDeliveryPolicy } from "./delivery-policy.js";
import { FABRIC_ACTOR_HOST_EVENTS, MAX_ACTOR_BATCH_EVENTS, normalizeDeadLetterReplayMaxAgeMs, normalizeActorActivation, normalizeActorBatching, parseEventsStartAt, validateActorCoalesceKey, validateActorDedupeKey, validateActorInferenceContext } from "./types.js";
import { normalizeActorActivationFilter, type FabricActorActivationFilter } from "./activation-filter.js";
import { normalizeActorRecords } from "./records.js";
import type {
  FabricActorActivationPolicy,
  FabricActorDelivery,
  FabricActorHostEvent,
  FabricActorRequest,
  FabricActorResponseMode,
  GlobalActorDefinition,
} from "./types.js";

const TOPIC_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$/;
const HOST_EVENTS: ReadonlySet<FabricActorHostEvent> = new Set(FABRIC_ACTOR_HOST_EVENTS);
const DELIVERIES = new Set<FabricActorDelivery>(["mailbox", "steer", "followUp", "nextTurn"]);
const RESPONSE_MODES = new Set<FabricActorResponseMode>(["text", "directive"]);
const normalizeRequirements = (value: unknown): FabricCapabilityRequirement[] | undefined => {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.length > 128) {
    throw new Error("Invalid global actor capability requirements");
  }
  const normalized = new Map<string, boolean>();
  for (const item of value) {
    const ref = typeof item === "string"
      ? item.trim()
      : typeof item === "object" && item !== null && !Array.isArray(item) &&
          typeof (item as { ref?: unknown }).ref === "string"
        ? (item as { ref: string }).ref.trim()
        : "";
    if (ref.length > 256 || !ref.includes(".") || ref.startsWith(".") || ref.endsWith(".")) {
      throw new Error("Invalid global actor capability requirement");
    }
    const optional = typeof item === "object" && item !== null &&
      (item as { optional?: unknown }).optional === true;
    normalized.set(ref, (normalized.get(ref) ?? true) && optional);
  }
  return [...normalized]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([ref, optional]) => ({ ref, ...(optional ? { optional: true } : {}) }));
};

const TRANSPORTS = new Set<FabricAgentTransport>([
  "auto",
  "process",
  "tmux",
  "screen",
  "localterm",
  "herdr",
]);

interface RegistryFile {
  format: 1;
  actors: GlobalActorDefinition[];
}

const atomicWrite = (filePath: string, value: unknown): void => {
  writeJsonAtomic(filePath, value, { space: 2 });
};

const clone = <T>(value: T): T => structuredClone(value);

/**
 * Resolve a partial id (unique prefix) or an exact name to a definition.
 * Returns undefined when nothing matches, and throws on an ambiguous prefix.
 */
const resolveDefinition = (
  actors: Map<string, GlobalActorDefinition>,
  idOrName: string,
): GlobalActorDefinition | undefined => {
  const exact = actors.get(idOrName);
  if (exact) return exact;
  const matches = [...actors.values()].filter(
    (actor) => actor.id.startsWith(idOrName) || actor.name === idOrName,
  );
  if (matches.length === 1 && matches[0]) return matches[0];
  if (matches.length > 1) throw new Error(`Ambiguous global actor: ${idOrName}`);
  return undefined;
};

/**
 * A project-independent library of actor templates. Templates carry only an
 * actor definition (name, instructions, subscriptions, and run settings) plus
 * identity/timestamps — never any history. They are not live actors: importing
 * a template into a project creates a fresh live actor with no inherited
 * session, mailbox, or run logs.
 *
 * The registry lives in the user's agent dir (machine-global), independent of
 * any project or mesh, so the same templates are available across every
 * project. Operations are pure file I/O and do not require the mesh to be
 * enabled; only importing (which creates a live actor via ActorManager) does.
 * Every read reloads the file when another session changed it, and every write
 * re-reads the file and applies only its own change (smarty-dev#918: a write
 * from a session's startup-time copy erased templates other sessions had added
 * since, and brought back removed ones). Writes are atomic (write to a temp
 * file then rename) so concurrent sessions cannot corrupt the store, though
 * truly simultaneous edits are last-write-wins.
 */
// One warning per template and reason per process, however often the registry is reread.
const warnedFilters = new Set<string>();

export class GlobalActorRegistry {
  readonly #actors = new Map<string, GlobalActorDefinition>();
  readonly #path: string;
  readonly #maxBytes: number;
  #fingerprint: string | undefined;
  // Templates whose stored activationFilter cannot be read, with the reason (smarty-dev#1579).
  // The stored value is kept byte for byte and written back; it is only not applied.
  readonly #invalidFilters = new Map<string, string>();

  constructor(agentDir: string, maxInstructionsBytes: number) {
    this.#path = path.join(agentDir, "fabric", "actors", "global-actors.json");
    this.#maxBytes = maxInstructionsBytes;
    this.#refresh();
  }

  list(): GlobalActorDefinition[] {
    this.#refresh();
    return [...this.#actors.values()].map((def) => this.#withStatus(def));
  }

  resolve(idOrName: string): GlobalActorDefinition | undefined {
    this.#refresh();
    const found = resolveDefinition(this.#actors, idOrName);
    return found ? this.#withStatus(found) : undefined;
  }

  #withStatus(def: GlobalActorDefinition): GlobalActorDefinition {
    const error = this.#invalidFilters.get(def.id);
    return error ? { ...clone(def), activationFilterError: error } : clone(def);
  }

  // Records whether a stored template's filter is readable; never drops the template.
  #noteFilter(def: GlobalActorDefinition): void {
    if (def.activationFilter === undefined) {
      this.#invalidFilters.delete(def.id);
      return;
    }
    try {
      normalizeActorActivationFilter(def.activationFilter);
      this.#invalidFilters.delete(def.id);
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      this.#invalidFilters.set(def.id, reason);
      const key = `${def.id}\0${reason}`;
      if (!warnedFilters.has(key)) {
        warnedFilters.add(key);
        process.emitWarning(
          `Global actor template ${def.name} (${def.id}) has an unreadable activationFilter; it is kept but not applied, so every event is delivered: ${reason}`,
          { code: "PI_FABRIC_ACTIVATION_FILTER" },
        );
      }
    }
  }

  /**
   * Save a definition to the global registry. If a template with the same name
   * already exists, throws unless `overwrite` is true (in which case the
   * existing template is updated in place, keeping its id). Returns the stored
   * definition.
   */
  create(def: FabricActorRequest, overwrite = false): GlobalActorDefinition {
    this.#refresh(true);
    const validated = this.#validate(def);
    const existing = [...this.#actors.values()].find((actor) => actor.name === validated.name);
    if (existing) {
      if (!overwrite) {
        throw new Error(`A global actor named ${validated.name} already exists (${existing.id})`);
      }
      const updated: GlobalActorDefinition = {
        ...existing,
        ...validated,
        id: existing.id,
        createdAt: existing.createdAt,
        updatedAt: Date.now(),
      };
      this.#actors.set(existing.id, updated);
      this.#save();
      this.#noteFilter(updated);
      return this.#withStatus(updated);
    }
    const created: GlobalActorDefinition = {
      ...validated,
      id: randomUUID().replaceAll("-", ""),
      createdAt: Date.now(),
      updatedAt: Date.now(),
    };
    this.#actors.set(created.id, created);
    this.#save();
    return clone(created);
  }

  /**
   * Apply a partial patch to a stored template (e.g. new instructions). Only
   * the supplied fields are replaced; the rest are preserved. Re-validates any
   * changed field.
   */
  update(
    idOrName: string,
    patch: Omit<Partial<FabricActorRequest>, "coalesceKey" | "activationFilter"> & {
      coalesceKey?: string | null;
      activationFilter?: FabricActorActivationFilter | null;
    },
  ): GlobalActorDefinition {
    this.#refresh(true);
    const existing = resolveDefinition(this.#actors, idOrName);
    if (!existing) throw new Error(`Unknown global actor: ${idOrName}`);
    const workItem = parseWorkItem(patch.workItem) ?? existing.workItem;
    const merged: FabricActorRequest = {
      name: patch.name ?? existing.name,
      instructions: patch.instructions ?? existing.instructions,
      events: patch.events ?? existing.events,
      ...(patch.eventsStartAt !== undefined
        ? { eventsStartAt: patch.eventsStartAt }
        : existing.eventsStartAt !== undefined ? { eventsStartAt: existing.eventsStartAt } : {}),
      topics: patch.topics ?? existing.topics,
      delivery: patch.delivery ?? existing.delivery,
      responseMode: patch.responseMode ?? existing.responseMode,
      triggerTurn: patch.triggerTurn ?? existing.triggerTurn,
      coalesce: patch.coalesce ?? existing.coalesce,
      ...normalizeActorBatching({
        ...(existing.batchWindowMs !== undefined ? { batchWindowMs: existing.batchWindowMs } : {}),
        ...(existing.batchMax !== undefined ? { batchMax: existing.batchMax } : {}),
        ...(existing.batchMaxBytes !== undefined ? { batchMaxBytes: existing.batchMaxBytes } : {}),
        ...normalizeActorBatching(patch),
      }),
      ...(patch.activation !== undefined
        ? { activation: patch.activation }
        : existing.activation !== undefined ? { activation: existing.activation } : {}),
      ...(patch.residency !== undefined
        ? { residency: patch.residency }
        : existing.residency
          ? { residency: existing.residency }
          : {}),
      runner: patch.runner ?? existing.runner,
      ...(patch.kernel !== undefined ? { kernel: patch.kernel } : existing.kernel ? { kernel: existing.kernel } : {}),
      ...(patch.pythonRuntime !== undefined
        ? { pythonRuntime: patch.pythonRuntime }
        : existing.pythonRuntime !== undefined ? { pythonRuntime: existing.pythonRuntime } : {}),
      ...(patch.model !== undefined ? { model: patch.model } : existing.model ? { model: existing.model } : {}),
      ...(patch.modelReason !== undefined ? { modelReason: patch.modelReason } : patch.model === undefined && existing.modelReason !== undefined ? { modelReason: existing.modelReason } : {}),
      ...(patch.thinking !== undefined ? { thinking: patch.thinking } : existing.thinking ? { thinking: existing.thinking } : {}),
      ...(patch.routeClass !== undefined ? { routeClass: patch.routeClass } : existing.routeClass ? { routeClass: existing.routeClass } : {}),
      ...(patch.policyClass !== undefined ? { policyClass: patch.policyClass } : existing.policyClass ? { policyClass: existing.policyClass } : {}),
      ...(workItem ? { workItem } : {}),
      ...(typeof (patch.protected ?? existing.protected) === "boolean" ? { protected: patch.protected ?? existing.protected } : {}),
      ...(patch.tools !== undefined ? { tools: patch.tools } : existing.tools ? { tools: existing.tools } : {}),
      ...(patch.transport !== undefined ? { transport: patch.transport } : existing.transport ? { transport: existing.transport } : {}),
      ...(patch.timeoutMs !== undefined ? { timeoutMs: patch.timeoutMs } : existing.timeoutMs ? { timeoutMs: existing.timeoutMs } : {}),
      ...(patch.nice !== undefined ? { nice: parseAgentNice(patch.nice) } : existing.nice !== undefined ? { nice: existing.nice } : {}),
      ...(patch.extensions !== undefined
        ? { extensions: patch.extensions }
        : typeof existing.extensions === "boolean"
          ? { extensions: existing.extensions }
          : {}),
      ...(patch.inferenceContext !== undefined
        ? { inferenceContext: patch.inferenceContext }
        : existing.inferenceContext !== undefined
          ? { inferenceContext: existing.inferenceContext }
          : {}),
      ...(patch.coalesceKey === null
        ? {}
        : patch.coalesceKey !== undefined
          ? { coalesceKey: patch.coalesceKey }
          : existing.coalesceKey !== undefined
            ? { coalesceKey: existing.coalesceKey }
            : {}),
      ...(patch.dedupeKey !== undefined
        ? { dedupeKey: patch.dedupeKey }
        : existing.dedupeKey !== undefined
          ? { dedupeKey: existing.dedupeKey }
          : {}),
      ...(patch.deadLetterReplayMaxAgeMs !== undefined
        ? { deadLetterReplayMaxAgeMs: patch.deadLetterReplayMaxAgeMs }
        : existing.deadLetterReplayMaxAgeMs !== undefined ? { deadLetterReplayMaxAgeMs: existing.deadLetterReplayMaxAgeMs } : {}),
      ...(patch.activationFilter === null
        ? {}
        : patch.activationFilter !== undefined
          ? { activationFilter: patch.activationFilter }
          : existing.activationFilter !== undefined && !this.#invalidFilters.has(existing.id)
            ? { activationFilter: existing.activationFilter }
            : {}),
      ...(patch.records !== undefined ? { records: patch.records } : existing.records ? { records: existing.records } : {}),
      ...(patch.validWhile !== undefined
        ? { validWhile: patch.validWhile }
        : existing.validWhile
          ? { validWhile: existing.validWhile }
          : {}),
    };
    const validated = this.#validate(merged);
    if (validated.name !== existing.name) {
      const clash = [...this.#actors.values()].find(
        (actor) => actor.id !== existing.id && actor.name === validated.name,
      );
      if (clash) {
        throw new Error(`A global actor named ${validated.name} already exists (${clash.id})`);
      }
    }
    // An unreadable stored filter the patch does not replace is written back as it was.
    const keepStored = patch.activationFilter === undefined && this.#invalidFilters.has(existing.id);
    const updated: GlobalActorDefinition = {
      ...validated,
      ...(keepStored ? { activationFilter: existing.activationFilter! } : {}),
      id: existing.id,
      createdAt: existing.createdAt,
      updatedAt: Date.now(),
    };
    this.#actors.set(existing.id, updated);
    this.#save();
    this.#noteFilter(updated);
    return this.#withStatus(updated);
  }

  remove(idOrName: string): { removed: boolean } {
    this.#refresh(true);
    const existing = resolveDefinition(this.#actors, idOrName);
    if (!existing) return { removed: false };
    this.#actors.delete(existing.id);
    this.#save();
    return { removed: true };
  }

  /**
   * Strip identity/timestamps from a stored template to produce the request
   * shape ActorManager.create expects. Optionally rename the imported actor so
   * a template can be stamped into a project under a different name (e.g. to
   * avoid a collision with a live actor).
   */
  toRequest(def: GlobalActorDefinition, as?: string): FabricActorRequest {
    const name = as?.trim() || def.name;
    const request: FabricActorRequest = {
      name,
      instructions: def.instructions,
      events: [...def.events],
      ...(def.eventsStartAt !== undefined ? { eventsStartAt: def.eventsStartAt } : {}),
      topics: [...def.topics],
      delivery: def.delivery,
      responseMode: def.responseMode,
      triggerTurn: def.triggerTurn,
      coalesce: def.coalesce,
      ...normalizeActorBatching(def),
      ...(def.residency ? { residency: def.residency } : {}),
      runner: def.runner,
      ...(def.kernel ? { kernel: def.kernel } : {}),
      ...(def.pythonRuntime !== undefined ? { pythonRuntime: def.pythonRuntime } : {}),
      ...(def.model ? { model: def.model } : {}),
      ...(def.modelReason !== undefined ? { modelReason: def.modelReason } : {}),
      ...(def.thinking ? { thinking: def.thinking } : {}),
      ...(def.routeClass ? { routeClass: def.routeClass } : {}),
      ...(typeof def.policyClass === "string" && def.policyClass ? { policyClass: def.policyClass } : {}),
      ...(def.workItem ? { workItem: def.workItem } : {}),
      ...(typeof def.protected === "boolean" ? { protected: def.protected } : {}),
      ...(def.tools ? { tools: [...def.tools] } : {}),
      ...(def.transport ? { transport: def.transport } : {}),
      ...(def.timeoutMs ? { timeoutMs: def.timeoutMs } : {}),
      ...(def.nice !== undefined ? { nice: def.nice } : {}),
      ...(typeof def.extensions === "boolean" ? { extensions: def.extensions } : {}),
      ...(def.inferenceContext !== undefined ? { inferenceContext: def.inferenceContext } : {}),
      ...(def.coalesceKey !== undefined ? { coalesceKey: def.coalesceKey } : {}),
      ...(def.dedupeKey !== undefined ? { dedupeKey: def.dedupeKey } : {}),
      ...(def.activation ? { activation: clone(def.activation) } : {}),
      ...(def.deadLetterReplayMaxAgeMs !== undefined ? { deadLetterReplayMaxAgeMs: def.deadLetterReplayMaxAgeMs } : {}),
      ...(def.activationFilter !== undefined && !def.activationFilterError && !this.#invalidFilters.has(def.id)
        ? { activationFilter: clone(def.activationFilter) }
        : {}),
      ...(def.validWhile ? { validWhile: clone(def.validWhile) } : {}),
      ...(def.records ? { records: clone(def.records) } : {}),
    };
    return request;
  }

  #validate(def: FabricActorRequest): Omit<GlobalActorDefinition, "id" | "createdAt" | "updatedAt"> {
    const name = def.name.trim();
    if (!ACTOR_NAME_PATTERN.test(name)) throw new Error(`Invalid global actor name: ${def.name}`);
    const instructions = def.instructions;
    if (!instructions.trim()) throw new Error("Global actor instructions must not be empty");
    if (Buffer.byteLength(instructions, "utf8") > this.#maxBytes) {
      throw new Error(`Global actor instructions exceed ${this.#maxBytes} bytes`);
    }
    const events = [...new Set(def.events ?? [])];
    for (const event of events) {
      if (!HOST_EVENTS.has(event)) throw new Error(`Unsupported global actor event: ${event}`);
    }
    const topics = [...new Set(def.topics ?? [])];
    for (const topic of topics) {
      if (!TOPIC_PATTERN.test(topic)) throw new Error(`Invalid global actor topic: ${topic}`);
    }
    const deliveryPolicy = resolveActorDeliveryPolicy(def.delivery, def.triggerTurn);
    const responseMode = def.responseMode ?? "text";
    if (!RESPONSE_MODES.has(responseMode)) {
      throw new Error(`Invalid global actor response mode: ${def.responseMode}`);
    }
    const coalesce = def.coalesce ?? true;
    const residency = def.residency ?? "session";
    if (residency !== "session" && residency !== "durable") {
      throw new Error(`Invalid global actor residency: ${String(def.residency)}`);
    }
    // Smarty fork: templates default to "pi" like agents.runner (upstream: pi-durable).
    const runner = def.runner ?? "pi";
    if (runner !== "pi" && runner !== "pi-durable" && runner !== "claude") {
      throw new Error(`Invalid global actor runner: ${String(def.runner)}`);
    }
    if (def.kernel !== undefined && def.kernel !== "inherit" && def.kernel !== "typescript" && def.kernel !== "python") {
      throw new Error(`Invalid Fabric actor kernel: ${String(def.kernel)}`);
    }
    if (def.kernel && def.kernel !== "inherit" && ((runner !== "pi" && runner !== "pi-durable") || def.extensions === false)) {
      throw new Error("An explicit Fabric kernel requires a Pi actor with extensions enabled");
    }
    const pythonRuntime: FabricPythonRuntime | undefined = def.pythonRuntime;
    if (pythonRuntime !== undefined && pythonRuntime !== "cpython" && pythonRuntime !== "monty") {
      throw new Error(`Invalid inherited Fabric Python runtime: ${String(pythonRuntime)}`);
    }
    const model = typeof def.model === "string" && def.model.trim() ? def.model.trim() : undefined;
    const thinking =
      def.thinking !== undefined && isFabricThinking(def.thinking) ? def.thinking : undefined;
    if (def.routeClass !== undefined && (def.routeClass !== "status-groom" || runner !== "pi" || !model || !thinking)) {
      throw new Error("Actor shadow routing requires status-groom, Pi and explicit model/thinking pins");
    }
    const tools = Array.isArray(def.tools)
      ? [...new Set(def.tools.filter((tool): tool is string => typeof tool === "string"))]
      : undefined;
    const transport =
      def.transport !== undefined && TRANSPORTS.has(def.transport) ? def.transport : undefined;
    const timeoutMs = typeof def.timeoutMs === "number" ? def.timeoutMs : undefined;
    const nice = parseAgentNice(def.nice);
    const extensions = typeof def.extensions === "boolean" ? def.extensions : undefined;
    validateActorInferenceContext(def.inferenceContext, runner);
    validateActorCoalesceKey(def.coalesceKey);
    validateActorDedupeKey(def.dedupeKey);
    const activation = normalizeActorActivation(def.activation);
    const deadLetterReplayMaxAgeMs = normalizeDeadLetterReplayMaxAgeMs(def.deadLetterReplayMaxAgeMs);
    const batching = normalizeActorBatching(def);
    const activationFilter = def.activationFilter === undefined ? undefined : normalizeActorActivationFilter(def.activationFilter);
    const records = normalizeActorRecords(def.records);
    const workItem = parseWorkItem(def.workItem);
    const requires = normalizeRequirements(def.requires);
    const validWhile = def.validWhile?.version === 1 &&
      typeof def.validWhile.source === "string" &&
      def.validWhile.source.trim() &&
      def.validWhile.source.length <= 16_000
      ? clone(def.validWhile)
      : undefined;
    if (def.validWhile && !validWhile) throw new Error("Invalid global actor validWhile predicate");
    return {
      name,
      instructions,
      events,
      ...(def.eventsStartAt !== undefined ? { eventsStartAt: parseEventsStartAt(def.eventsStartAt) } : {}),
      topics,
      delivery: deliveryPolicy.delivery,
      responseMode,
      triggerTurn: deliveryPolicy.triggerTurn,
      coalesce,
      residency,
      runner,
      ...(def.kernel ? { kernel: def.kernel } : {}),
      ...(pythonRuntime !== undefined ? { pythonRuntime } : {}),
      ...(model ? { model } : {}),
      ...(typeof def.modelReason === "string" ? { modelReason: def.modelReason } : {}),
      ...(thinking ? { thinking } : {}),
      ...(def.routeClass ? { routeClass: def.routeClass } : {}),
      ...(typeof def.policyClass === "string" && def.policyClass ? { policyClass: def.policyClass } : {}),
      ...(workItem ? { workItem } : {}),
      ...(typeof def.protected === "boolean" ? { protected: def.protected } : {}),
      ...(tools ? { tools } : {}),
      ...(transport ? { transport } : {}),
      ...(timeoutMs ? { timeoutMs } : {}),
      ...(nice !== undefined ? { nice } : {}),
      ...(extensions !== undefined ? { extensions } : {}),
      ...(requires && requires.length > 0 ? { requires } : {}),
      ...(def.inferenceContext !== undefined ? { inferenceContext: def.inferenceContext } : {}),
      ...(def.coalesceKey !== undefined ? { coalesceKey: def.coalesceKey } : {}),
      ...(def.dedupeKey !== undefined ? { dedupeKey: def.dedupeKey } : {}),
      ...(activation ? { activation } : {}),
      ...batching,
      ...(activationFilter?.length ? { activationFilter } : {}),
      ...(deadLetterReplayMaxAgeMs !== undefined ? { deadLetterReplayMaxAgeMs } : {}),
      ...(validWhile ? { validWhile } : {}),
      ...(records ? { records } : {}),
    };
  }

  /** Changes whenever the registry file does. */
  stamp(): string | undefined {
    return this.#stat();
  }

  #stat(): string | undefined {
    try {
      const stat = fs.statSync(this.#path);
      return `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeMs}`;
    } catch {
      return undefined;
    }
  }

  // Reload when the file is not the one this registry last read. A read that fails keeps the
  // previous snapshot and is not marked current, so the next call tries again; a write whose
  // reload fails throws instead of saving a copy that could erase other sessions' templates.
  #refresh(forWrite = false): void {
    const fingerprint = this.#stat();
    if (fingerprint !== undefined && fingerprint === this.#fingerprint) return;
    let loaded: Map<string, GlobalActorDefinition>;
    try {
      loaded = this.#load();
    } catch (error) {
      this.#fingerprint = undefined;
      if (forWrite) {
        throw new Error(`The global actor registry could not be read, so it was not changed: ${error instanceof Error ? error.message : String(error)}`);
      }
      return;
    }
    this.#actors.clear();
    this.#invalidFilters.clear();
    for (const [id, def] of loaded) {
      this.#actors.set(id, def);
      this.#noteFilter(def);
    }
    this.#fingerprint = fingerprint;
  }

  // The registry file's templates. A missing file is an empty registry; an unreadable or
  // malformed one throws (smarty-dev#918: treating it as empty let a later write erase it).
  #load(): Map<string, GlobalActorDefinition> {
    const actors = new Map<string, GlobalActorDefinition>();
    let parsed: unknown;
    try {
      parsed = JSON.parse(fs.readFileSync(this.#path, "utf8"));
    } catch (error) {
      if (error instanceof Error && "code" in error && error.code === "ENOENT") return actors;
      throw error;
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      throw new Error("the global actor registry is not a JSON object");
    }
    const records = (parsed as { actors?: unknown }).actors;
    if (!Array.isArray(records)) throw new Error("the global actor registry has no actors list");
    for (const value of records) {
      if (typeof value !== "object" || value === null || Array.isArray(value)) continue;
      const record = value as Partial<GlobalActorDefinition>;
      if (
        typeof record.id !== "string" ||
        !/^[a-f0-9]{32}$/.test(record.id) ||
        typeof record.name !== "string" ||
        !ACTOR_NAME_PATTERN.test(record.name) ||
        typeof record.instructions !== "string" ||
        Buffer.byteLength(record.instructions, "utf8") > this.#maxBytes ||
        typeof record.createdAt !== "number"
      ) {
        continue;
      }
      const events = Array.isArray(record.events)
        ? record.events.filter((event): event is FabricActorHostEvent => HOST_EVENTS.has(event))
        : [];
      const topics = Array.isArray(record.topics)
        ? record.topics.filter(
            (topic): topic is string => typeof topic === "string" && TOPIC_PATTERN.test(topic),
          )
        : [];
      const delivery: FabricActorDelivery =
        record.delivery === "steer" || record.delivery === "followUp" || record.delivery === "nextTurn"
          ? record.delivery
          : "mailbox";
      const responseMode: FabricActorResponseMode =
        record.responseMode === "directive" ? "directive" : "text";
      const triggerTurn =
        (delivery === "steer" || delivery === "followUp") && record.triggerTurn === true;
      const coalesce = record.coalesce !== false;
      const residency = record.residency === "durable" ? "durable" : "session";
      const runner = record.runner === "claude" || record.runner === "pi-durable" ? record.runner : "pi";
      if (record.kernel !== undefined && record.kernel !== "inherit" && record.kernel !== "typescript" && record.kernel !== "python") continue;
      if (record.kernel && record.kernel !== "inherit" && ((runner !== "pi" && runner !== "pi-durable") || record.extensions === false)) continue;
      const pythonRuntime: FabricPythonRuntime | undefined = record.pythonRuntime;
      if (pythonRuntime !== undefined && pythonRuntime !== "cpython" && pythonRuntime !== "monty") {
        throw new Error(`Invalid inherited Fabric Python runtime: ${String(pythonRuntime)}`);
      }
      const thinking: FabricThinking | undefined = isFabricThinking(record.thinking)
        ? record.thinking
        : undefined;
      const tools = Array.isArray(record.tools)
        ? record.tools.filter((tool): tool is string => typeof tool === "string")
        : undefined;
      const transport: FabricAgentTransport | undefined =
        record.transport !== undefined && TRANSPORTS.has(record.transport) ? record.transport : undefined;
      const timeoutMs = typeof record.timeoutMs === "number" ? record.timeoutMs : undefined;
      const nice = typeof record.nice === "number" && Number.isFinite(record.nice) ? parseAgentNice(record.nice) : undefined;
      const extensions = typeof record.extensions === "boolean" ? record.extensions : undefined;
      let requires: FabricCapabilityRequirement[] | undefined;
      let activation: FabricActorActivationPolicy | undefined;
      try { activation = normalizeActorActivation(record.activation); } catch { /* unreadable policy is off */ }
      let records: FabricActorRequest["records"];
      let eventsStartAt: number | undefined;
      try {
        eventsStartAt = record.eventsStartAt !== undefined ? parseEventsStartAt(record.eventsStartAt) : undefined;
        validateActorInferenceContext(record.inferenceContext, runner);
        validateActorCoalesceKey(record.coalesceKey);
        validateActorDedupeKey(record.dedupeKey);
        requires = normalizeRequirements(record.requires);
        records = normalizeActorRecords(record.records);
      } catch {
        continue;
      }
      const validWhile = record.validWhile?.version === 1 &&
        typeof record.validWhile.source === "string" &&
        record.validWhile.source.length <= 16_000
        ? clone(record.validWhile)
        : undefined;
      const workItem = readWorkItem(record.workItem);
      const def: GlobalActorDefinition = {
        id: record.id,
        name: record.name,
        instructions: record.instructions,
        events,
        ...(eventsStartAt !== undefined ? { eventsStartAt } : {}),
        topics,
        delivery,
        responseMode,
        triggerTurn,
        coalesce,
        residency,
        runner,
        ...(record.kernel ? { kernel: record.kernel } : {}),
        ...(pythonRuntime !== undefined ? { pythonRuntime } : {}),
        createdAt: record.createdAt,
        updatedAt: typeof record.updatedAt === "number" ? record.updatedAt : record.createdAt,
        ...(typeof record.model === "string" && record.model ? { model: record.model } : {}),
        ...(typeof record.modelReason === "string" ? { modelReason: record.modelReason } : {}),
        ...(thinking ? { thinking } : {}),
        ...(record.routeClass !== undefined ? { routeClass: record.routeClass } : {}),
        ...(typeof record.policyClass === "string" && record.policyClass ? { policyClass: record.policyClass } : {}),
        ...(workItem ? { workItem } : {}),
        ...(typeof record.protected === "boolean" ? { protected: record.protected } : {}),
        ...(tools ? { tools } : {}),
        ...(transport ? { transport } : {}),
        ...(timeoutMs ? { timeoutMs } : {}),
        ...(nice !== undefined ? { nice } : {}),
        ...(extensions !== undefined ? { extensions } : {}),
        ...(requires && requires.length > 0 ? { requires } : {}),
        ...(record.inferenceContext !== undefined ? { inferenceContext: record.inferenceContext } : {}),
        ...(record.coalesceKey !== undefined ? { coalesceKey: record.coalesceKey } : {}),
        ...(record.dedupeKey !== undefined ? { dedupeKey: record.dedupeKey } : {}),
        ...(activation ? { activation } : {}),
        ...(typeof record.deadLetterReplayMaxAgeMs === "number" && Number.isSafeInteger(record.deadLetterReplayMaxAgeMs) && record.deadLetterReplayMaxAgeMs >= 0
          ? { deadLetterReplayMaxAgeMs: record.deadLetterReplayMaxAgeMs } : {}),
        ...(Number.isSafeInteger(record.batchWindowMs) && (record.batchWindowMs as number) >= 0 ? { batchWindowMs: record.batchWindowMs as number } : {}),
        ...(Number.isSafeInteger(record.batchMax) && (record.batchMax as number) > 0 && (record.batchMax as number) <= MAX_ACTOR_BATCH_EVENTS ? { batchMax: record.batchMax as number } : {}),
        ...(Number.isSafeInteger(record.batchMaxBytes) && (record.batchMaxBytes as number) > 0 ? { batchMaxBytes: record.batchMaxBytes as number } : {}),
        // Kept as stored, even when unreadable: #noteFilter disables it instead (smarty-dev#1579).
        ...(record.activationFilter !== undefined ? { activationFilter: record.activationFilter } : {}),
        ...(validWhile ? { validWhile } : {}),
        ...(records ? { records } : {}),
      };
      actors.set(def.id, def);
    }
    return actors;
  }

  #save(): void {
    const file: RegistryFile = { format: 1, actors: [...this.#actors.values()] };
    atomicWrite(this.#path, file);
    // Not stat'ed here: another session may already have replaced the file, and binding its
    // identity to this copy would hide that change (review/astra F1 on #77). The next call
    // rereads the file.
    this.#fingerprint = undefined;
  }
}
