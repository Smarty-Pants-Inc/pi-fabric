import fs from "node:fs";
import type { FabricActorInfo, FabricActorRequest, FabricActorStorageScope } from "./types.js";
import { ActorManager, type ActorListOwnershipRead } from "./manager.js";
import { SessionActorOrphans } from "./session-orphans.js";
import { ActorSlotRecovery } from "./slot-recovery.js";
import { slotAdmissionFor } from "./slot-admission.js";
import { ActorRegistryStore } from "./registry-store.js";

/**
 * Run every halt step even when one throws, then report every failure at once: a scope
 * that cannot save its cancellation must not leave later scopes running (smarty-dev#7706).
 */
export function haltEvery(steps: ReadonlyArray<() => number>): number {
  let halted = 0;
  const errors: unknown[] = [];
  for (const step of steps) {
    try { halted += step(); } catch (error) { errors.push(error); }
  }
  if (errors.length === 1) throw errors[0];
  if (errors.length) throw new AggregateError(errors, errors.map(error => error instanceof Error ? error.message : String(error)).join("; "));
  return halted;
}

export interface ActorDirectoryRoots {
  project: string;
  session: string;
}

export class ActorDirectory extends ActorManager {
  readonly #secondary: ActorManager;
  readonly #defaultScope: FabricActorStorageScope;
  readonly #slotRegistryRoots: ActorDirectoryRoots;
  readonly #slotCallerId: string;
  readonly #sessionOrphans: SessionActorOrphans | undefined;
  #orphanReconcilePending: Promise<number> | undefined;
  readonly #orphanRetirements = new Set<Promise<unknown>>();
  // Startup releasePaused is activation-only; explicit pauseForRelease owns this fence.
  #orphanReconcileHeld = false;
  #releaseCheckpointReady = false;

  constructor(
    base: ConstructorParameters<typeof ActorManager>,
    roots: ActorDirectoryRoots,
    defaultScope: FabricActorStorageScope,
  ) {
    const options = { ...(base[6] ?? {}), slotRecovery: base[6]?.slotRecovery ?? new ActorSlotRecovery(),
      // Delegated create acquires once in its target manager, never recursively here.
      creationNameReservations: base[6]?.creationNameReservations ?? new Set<string>(),
      // Both managers (including startup recovery) fence actual registry rows,
      // not list() views which intentionally hide quarantined protected actors.
      slotNameRegistries: base[6]?.persistent === true
        ? [new ActorRegistryStore(roots.project), new ActorRegistryStore(roots.session)] : [],
    };
    const meshCursorPath = options.meshCursorPath;
    delete options.actorRoot;
    delete options.meshCursorPath;
    const cursorPaths = meshCursorPath
      ? { project: `${meshCursorPath}.project`, session: `${meshCursorPath}.session` }
      : undefined;
    if (meshCursorPath && fs.existsSync(meshCursorPath)) {
      for (const cursorPath of Object.values(cursorPaths!)) {
        try {
          if (!fs.existsSync(cursorPath)) fs.copyFileSync(meshCursorPath, cursorPath);
        } catch {
          // Cursor migration is best-effort; ActorManager safely starts at the mesh tail.
        }
      }
    }
    const persistent = options.persistent === true;
    super(base[0], base[1], base[2], base[3], base[4], base[5], {
      ...options,
      ...(persistent ? { actorRoot: roots[defaultScope] } : {}),
      ...(cursorPaths ? { meshCursorPath: cursorPaths[defaultScope] } : {}),
      actorScope: defaultScope,
    });
    const secondaryScope = defaultScope === "project" ? "session" : "project";
    this.#secondary = new ActorManager(base[0], base[1], base[2], base[3], base[4], base[5], {
      ...options,
      ...(persistent ? { actorRoot: roots[secondaryScope] } : {}),
      ...(cursorPaths ? { meshCursorPath: cursorPaths[secondaryScope] } : {}),
      relayParticipantSteering: false,
      // The primary scope manager already reaps dead sessions' presence for this runtime.
      reapDeadSessionPresence: false,
      actorScope: secondaryScope,
    });
    this.#defaultScope = defaultScope;
    this.#slotRegistryRoots = { ...roots };
    this.#slotCallerId = options.rootId ?? base[1].id;
    this.#sessionOrphans = persistent && base[3].enabled
      // A resident host outlives Main and must also observe Main's own private
      // session registry. A Main never repairs its current session's records.
      ? new SessionActorOrphans(base[2], base[1], options.claimResidency === "durable" ? undefined : base[0], roots.project, options.lineageAlive) : undefined;
  }

  #isPrimary(id: string, actors = this.#localActors()): boolean {
    // Foreign terminal records are observational only, never mutation/removal targets.
    const exact = actors.find((actor) => actor.id === id);
    if (exact) return exact.scope === this.#defaultScope;
    let matches = actors.filter((actor) => actor.id.startsWith(id) || actor.name === id);
    if (matches.length === 0) throw new Error(`Unknown Fabric actor: ${id}`);
    // A same-name successor wins over a predecessor whose removal is pending (smarty-dev#2184).
    if (matches.length > 1) matches = matches.filter((actor) => !actor.removal);
    if (matches.length !== 1) throw new Error(`Ambiguous Fabric actor: ${id}`);
    return matches[0]!.scope === this.#defaultScope;
  }

  override subscribe(listener: () => void): () => void {
    const first = super.subscribe(listener);
    const second = this.#secondary.subscribe(listener);
    return () => { first(); second(); };
  }

  override retryCapabilityWaiters(): void { super.retryCapabilityWaiters(); this.#secondary.retryCapabilityWaiters(); }
  override resumeQueued(): void { super.resumeQueued(); this.#secondary.resumeQueued(); }
  override hasDormantIdleActor(protectedIds: ReadonlySet<string> = new Set()): boolean {
    return super.hasDormantIdleActor(protectedIds) || this.#secondary.hasDormantIdleActor(protectedIds);
  }
  override async dormantIdleActors(protectedIds: ReadonlySet<string> = new Set()): Promise<number> {
    return await super.dormantIdleActors(protectedIds) + await this.#secondary.dormantIdleActors(protectedIds);
  }
  override meshCaughtUp(): boolean { return super.meshCaughtUp() && this.#secondary.meshCaughtUp(); }
  override async create(request: FabricActorRequest, options: Parameters<ActorManager["create"]>[1] = {}): Promise<FabricActorInfo> {
    const scope = request.scope ?? this.#defaultScope;
    if (scope !== "project" && scope !== "session") {
      throw new Error(`Invalid Fabric actor storage scope: ${String(scope)}`);
    }
    const name = request.name.trim();
    // A predecessor whose removal is pending finishes behind its run, not in this create's way.
    const sameName = this.#localActors().filter((actor) => actor.name === name && !actor.removal && !actor.sessionOrphan);
    const existing = sameName.find((actor) => actor.status !== "stopped");
    const slots = slotAdmissionFor(this.mesh);
    const protectedBirth = slots.requiresEnforcement(request.topics ?? [], this.#slotRegistryRoots[scope], this.#slotCallerId);
    // Exact protected retries must reach the ledger. The target manager rejects
    // same-scope ordinary conflicts before intent; cross-scope cleanup stays in
    // the post-admission hook, with projection parked while any native row remains.
    if (existing && !protectedBirth) throw new Error(`A Fabric actor named ${name} is already active (${existing.id})`);
    const fencedOptions = {
      ...options,
      beforeMaterialize: async (id: string): Promise<void> => {
        await options.beforeMaterialize?.(id);
        // This hook runs only AFTER durable admission, never in SQL beforeCommit.
        // Cross-scope predecessor removal is part of this create's mutation too.
        for (const actor of sameName.filter((actor) => actor.scope !== scope)) {
          options.checkActive?.();
          // smarty-dev#16416 round 2: the replaced actor's archived and held work is kept with its tree, not refused.
          // Round 4 (pi-fabric#1572): through replacingSameName, so this stays the plain remove(id, { wait: false }).
          await this.replacingSameName(actor.id, () => this.remove(actor.id, { wait: false }));
        }
      },
    };
    return scope === this.#defaultScope
      ? super.create(request, fencedOptions)
      : this.#secondary.create(request, fencedOptions);
  }
  #localActors(readOwnership?: ActorListOwnershipRead): FabricActorInfo[] {
    return [...super.list(readOwnership), ...this.#secondary.list(readOwnership)];
  }
  override reconcileSessionOrphans(): Promise<number> {
    if (this.#orphanReconcileHeld || this.releaseAdmissionHeld || !this.#sessionOrphans) return Promise.resolve(0);
    if (this.#orphanReconcilePending) return this.#orphanReconcilePending;
    const pending = this.#sessionOrphans.reconcile(() => {
      if (this.#orphanReconcileHeld || this.releaseAdmissionHeld) throw new Error("Actor directory is paused for release");
    }).finally(() => {
      if (this.#orphanReconcilePending === pending) this.#orphanReconcilePending = undefined;
    });
    return this.#orphanReconcilePending = pending;
  }
  override validateSessionActorTombstone(...args: Parameters<ActorManager["validateSessionActorTombstone"]>): ReturnType<ActorManager["validateSessionActorTombstone"]> {
    return this.#sessionOrphans?.validateTombstone(...args);
  }
  override retireSessionOrphan(id: string, checkActive: () => void): ReturnType<ActorManager["retireSessionOrphan"]> {
    if (!this.#sessionOrphans || this.cleanupObligation(id) || this.#finishingScope(id)) return Promise.resolve(undefined);
    // Preserve ordinary local exact-id/name/prefix and in-flight removal precedence.
    try { this.#isPrimary(id); return Promise.resolve(undefined); }
    catch (error) { if (!(error instanceof Error && /Unknown Fabric actor/.test(error.message))) throw error; }
    const check = () => {
      checkActive();
      if (this.#orphanReconcileHeld || this.releaseAdmissionHeld) throw new Error("Actor directory is paused for release");
      if (this.cleanupObligation(id) || this.#finishingScope(id)) throw new Error("Local actor removal target changed; retry selection");
      try { this.#isPrimary(id); }
      catch (error) { if (error instanceof Error && /Unknown Fabric actor/.test(error.message)) return; throw error; }
      throw new Error("Local actor target appeared during orphan retirement; retry selection");
    };
    check();
    const pending = this.#sessionOrphans.retire(id, check).finally(() => this.#orphanRetirements.delete(pending));
    this.#orphanRetirements.add(pending);
    return pending;
  }
  override list(): FabricActorInfo[] {
    return this.#withSessionOrphans(this.#localActors());
  }

  #withSessionOrphans(localActors: readonly FabricActorInfo[]): FabricActorInfo[] {
    // UI snapshots observe known registries; explicit/maintenance reconciliation discovers foreign roots.
    const actors = new Map(localActors.map(actor => [actor.id, actor]));
    for (const orphan of this.#sessionOrphans?.list({ discover: false }) ?? []) actors.set(orphan.id, orphan);
    return [...actors.values()];
  }

  /** One synchronous UI observation: details route against the listed scopes, not a relist. */
  observeForUi() {
    const localActors = this.#localActors(this.listOwnershipRead());
    return {
      list: () => this.#withSessionOrphans(localActors),
      details: (id: string, limit: number) => this.#isPrimary(id, localActors)
        ? { instructions: super.instructions(id), recentMessages: super.messages(id, limit) }
        : { instructions: this.#secondary.instructions(id), recentMessages: this.#secondary.messages(id, limit) },
    };
  }
  override listOwned(registryView = false, onError?: (id: string, error: unknown) => void): FabricActorInfo[] {
    return [...super.listOwned(registryView, onError), ...this.#secondary.listOwned(registryView, onError)];
  }
  override drainQuiescence(id: string): string[] { return this.#isPrimary(id) ? super.drainQuiescence(id) : this.#secondary.drainQuiescence(id); }
  override drainWorker(id: string): ReturnType<ActorManager["drainWorker"]> { return this.#isPrimary(id) ? super.drainWorker(id) : this.#secondary.drainWorker(id); }
  override drainSpec(id: string): ReturnType<ActorManager["drainSpec"]> {
    const actor = this.status(id);
    const spec = this.#isPrimary(actor.id) ? super.drainSpec(actor.id) : this.#secondary.drainSpec(actor.id);
    return { ...spec, ...(actor.scope ? { scope: actor.scope } : {}) };
  }
  override hasOwnedActors(): boolean { return super.hasOwnedActors() || this.#secondary.hasOwnedActors(); }
  override hasDurableActor(): boolean { return super.hasDurableActor() || this.#secondary.hasDurableActor(); }
  override hasActiveDurableActor(): boolean { return super.hasActiveDurableActor() || this.#secondary.hasActiveDurableActor(); }
  override presenceBatch(full: boolean): ReturnType<ActorManager["presenceBatch"]> {
    const first = super.presenceBatch(full), second = this.#secondary.presenceBatch(full);
    return { ops: [...first.ops, ...second.ops], actorIds: [...first.actorIds, ...second.actorIds],
      committed: () => { first.committed(); second.committed(); } };
  }
  override cede(...args: Parameters<ActorManager["cede"]>): ReturnType<ActorManager["cede"]> { return this.#isPrimary(args[0]) ? super.cede(...args) : this.#secondary.cede(...args); }
  override reclaim(...args: Parameters<ActorManager["reclaim"]>): ReturnType<ActorManager["reclaim"]> { return this.#isPrimary(args[0]) ? super.reclaim(...args) : this.#secondary.reclaim(...args); }
  override status(...args: Parameters<ActorManager["status"]>): ReturnType<ActorManager["status"]> {
    void this.reconcileSessionOrphans().catch(() => undefined);
    try { return this.#isPrimary(args[0]) ? super.status(...args) : this.#secondary.status(...args); }
    catch (error) {
      if (!(error instanceof Error) || !/Unknown Fabric actor/.test(error.message)) throw error;
      const orphan = this.#sessionOrphans?.resolve(args[0]);
      if (orphan) return orphan;
      throw error;
    }
  }
  override owns(...args: Parameters<ActorManager["owns"]>): ReturnType<ActorManager["owns"]> {
    try {
      const finishing = this.#finishingScope(args[0]);
      if (finishing) return finishing === "primary" ? super.owns(...args) : this.#secondary.owns(...args);
      return this.#isPrimary(args[0]) ? super.owns(...args) : this.#secondary.owns(...args);
    } catch { return false; }
  }
  override finishingRemoval(id: string): ReturnType<ActorManager["finishingRemoval"]> {
    const finishing = this.#finishingScope(id);
    return finishing === "primary" ? super.finishingRemoval(id) : finishing ? this.#secondary.finishingRemoval(id) : undefined;
  }
  /** smarty-dev#11105: exact-id route to the manager whose removal commit is in flight; never by name or prefix. */
  #finishingScope(id: string): "primary" | "secondary" | undefined {
    const primary = super.finishingRemoval(id) !== undefined, secondary = this.#secondary.finishingRemoval(id) !== undefined;
    if (primary && secondary) throw new Error(`Ambiguous Fabric actor: ${id}`);
    return primary ? "primary" : secondary ? "secondary" : undefined;
  }
  override resolveBinding(...args: Parameters<ActorManager["resolveBinding"]>): ReturnType<ActorManager["resolveBinding"]> { return this.#isPrimary(args[0]) ? super.resolveBinding(...args) : this.#secondary.resolveBinding(...args); }
  override resolveActivationBinding(...args: Parameters<ActorManager["resolveActivationBinding"]>): ReturnType<ActorManager["resolveActivationBinding"]> { return this.#isPrimary(args[0]) ? super.resolveActivationBinding(...args) : this.#secondary.resolveActivationBinding(...args); }
  override setModel(...args: Parameters<ActorManager["setModel"]>): ReturnType<ActorManager["setModel"]> { return this.#isPrimary(args[0]) ? super.setModel(...args) : this.#secondary.setModel(...args); }
  override setThinking(...args: Parameters<ActorManager["setThinking"]>): ReturnType<ActorManager["setThinking"]> { return this.#isPrimary(args[0]) ? super.setThinking(...args) : this.#secondary.setThinking(...args); }
  override setTools(...args: Parameters<ActorManager["setTools"]>): ReturnType<ActorManager["setTools"]> { return this.#isPrimary(args[0]) ? super.setTools(...args) : this.#secondary.setTools(...args); }
  override setNice(...args: Parameters<ActorManager["setNice"]>): ReturnType<ActorManager["setNice"]> { return this.#isPrimary(args[0]) ? super.setNice(...args) : this.#secondary.setNice(...args); }
  override setInferenceContext(...args: Parameters<ActorManager["setInferenceContext"]>): ReturnType<ActorManager["setInferenceContext"]> { return this.#isPrimary(args[0]) ? super.setInferenceContext(...args) : this.#secondary.setInferenceContext(...args); }
  override setActivationFilter(...args: Parameters<ActorManager["setActivationFilter"]>): ReturnType<ActorManager["setActivationFilter"]> { return this.#isPrimary(args[0]) ? super.setActivationFilter(...args) : this.#secondary.setActivationFilter(...args); }
  override setCoalesceKey(...args: Parameters<ActorManager["setCoalesceKey"]>): ReturnType<ActorManager["setCoalesceKey"]> { return this.#isPrimary(args[0]) ? super.setCoalesceKey(...args) : this.#secondary.setCoalesceKey(...args); }
  override setTopics(...args: Parameters<ActorManager["setTopics"]>): ReturnType<ActorManager["setTopics"]> { return this.#isPrimary(args[0]) ? super.setTopics(...args) : this.#secondary.setTopics(...args); }
  override setEvents(...args: Parameters<ActorManager["setEvents"]>): ReturnType<ActorManager["setEvents"]> { return this.#isPrimary(args[0]) ? super.setEvents(...args) : this.#secondary.setEvents(...args); }
  override setDeliveryPolicy(...args: Parameters<ActorManager["setDeliveryPolicy"]>): ReturnType<ActorManager["setDeliveryPolicy"]> { return this.#isPrimary(args[0]) ? super.setDeliveryPolicy(...args) : this.#secondary.setDeliveryPolicy(...args); }
  override resetSession(...args: Parameters<ActorManager["resetSession"]>): ReturnType<ActorManager["resetSession"]> { return this.#isPrimary(args[0]) ? super.resetSession(...args) : this.#secondary.resetSession(...args); }
  override clearMessages(...args: Parameters<ActorManager["clearMessages"]>): ReturnType<ActorManager["clearMessages"]> { return this.#isPrimary(args[0]) ? super.clearMessages(...args) : this.#secondary.clearMessages(...args); }
  override setInstructions(...args: Parameters<ActorManager["setInstructions"]>): ReturnType<ActorManager["setInstructions"]> { return this.#isPrimary(args[0]) ? super.setInstructions(...args) : this.#secondary.setInstructions(...args); }
  override tell(...args: Parameters<ActorManager["tell"]>): ReturnType<ActorManager["tell"]> { return this.#isPrimary(args[0]) ? super.tell(...args) : this.#secondary.tell(...args); }
  override ask(...args: Parameters<ActorManager["ask"]>): ReturnType<ActorManager["ask"]> { return this.#isPrimary(args[0]) ? super.ask(...args) : this.#secondary.ask(...args); }
  override messages(...args: Parameters<ActorManager["messages"]>): ReturnType<ActorManager["messages"]> { return this.#isPrimary(args[0]) ? super.messages(...args) : this.#secondary.messages(...args); }
  override instructions(...args: Parameters<ActorManager["instructions"]>): ReturnType<ActorManager["instructions"]> { return this.#isPrimary(args[0]) ? super.instructions(...args) : this.#secondary.instructions(...args); }
  override definition(...args: Parameters<ActorManager["definition"]>): ReturnType<ActorManager["definition"]> {
    const actor = this.status(args[0]);
    const definition = this.#isPrimary(actor.id)
      ? super.definition(actor.id)
      : this.#secondary.definition(actor.id);
    return { ...definition, ...(actor.scope ? { scope: actor.scope } : {}) };
  }
  override readLog(...args: Parameters<ActorManager["readLog"]>): ReturnType<ActorManager["readLog"]> { return this.#isPrimary(args[0]) ? super.readLog(...args) : this.#secondary.readLog(...args); }
  override noteMainActivity(...args: Parameters<ActorManager["noteMainActivity"]>): void { super.noteMainActivity(...args); this.#secondary.noteMainActivity(...args); }
  override observeHostEvent(...args: Parameters<ActorManager["observeHostEvent"]>): boolean {
    const first = super.observeHostEvent(...args);
    const second = this.#secondary.observeHostEvent(...args);
    return first || second;
  }
  override dispatchHostEvent(...args: Parameters<ActorManager["dispatchHostEvent"]>): number { return super.dispatchHostEvent(...args) + this.#secondary.dispatchHostEvent(...args); }
  override dispatchObservedHostEvent(...args: Parameters<ActorManager["dispatchObservedHostEvent"]>): number { return super.dispatchObservedHostEvent(...args) + this.#secondary.dispatchObservedHostEvent(...args); }
  override stop(...args: Parameters<ActorManager["stop"]>): ReturnType<ActorManager["stop"]> { return this.#isPrimary(args[0]) ? super.stop(...args) : this.#secondary.stop(...args); }
  override requeueArchived(...args: Parameters<ActorManager["requeueArchived"]>): ReturnType<ActorManager["requeueArchived"]> { return this.#isPrimary(args[0]) ? super.requeueArchived(...args) : this.#secondary.requeueArchived(...args); }
  override replacingSameName<T>(id: string, run: () => Promise<T>): Promise<T> { return this.#isPrimary(id) ? super.replacingSameName(id, run) : this.#secondary.replacingSameName(id, run); }
  override get halted(): boolean { return super.halted && this.#secondary.halted; }
  /** Both scopes: a reload stops a session-scope actor's run as well (review/astra round 2 on #158). */
  override inFlightActorIds(): string[] { return [...super.inFlightActorIds(), ...this.#secondary.inFlightActorIds()]; }
  override reportStuckPreparing(...args: Parameters<ActorManager["reportStuckPreparing"]>): number { return super.reportStuckPreparing(...args) + this.#secondary.reportStuckPreparing(...args); }
  override inFlightCount(): number { return super.inFlightCount() + this.#secondary.inFlightCount(); }
  override releaseCustodyCount(): number {
    return super.releaseCustodyCount() + this.#secondary.releaseCustodyCount() + (this.#orphanReconcilePending ? 1 : 0) + this.#orphanRetirements.size;
  }
  override haltAll(): { halted: number } {
    return { halted: haltEvery([() => super.haltAll().halted, () => this.#secondary.haltAll().halted]) };
  }
  override pendingRemovals(): ReturnType<ActorManager["pendingRemovals"]> { return [...super.pendingRemovals(), ...this.#secondary.pendingRemovals()]; }
  override removalSettled(id: string): Promise<void> | undefined { return super.removalSettled(id) ?? this.#secondary.removalSettled(id); }
  override async finishPendingRemovals(): Promise<void> { await super.finishPendingRemovals(); await this.#secondary.finishPendingRemovals(); }
  override cleanupObligation(id: string): ReturnType<ActorManager["cleanupObligation"]> {
    return super.cleanupObligation(id) ?? this.#secondary.cleanupObligation(id);
  }
  override remove(...args: Parameters<ActorManager["remove"]>): ReturnType<ActorManager["remove"]> {
    // Cleanup obligations route only by exact id, never by name or prefix.
    if (super.cleanupObligation(args[0])) return super.remove(...args);
    if (this.#secondary.cleanupObligation(args[0])) return this.#secondary.remove(...args);
    const finishing = this.#finishingScope(args[0]);
    if (finishing) return finishing === "primary" ? super.remove(...args) : this.#secondary.remove(...args);
    return this.#isPrimary(args[0]) ? super.remove(...args) : this.#secondary.remove(...args);
  }
  /** pi-fabric#1572 round 5: the removal check, routed exactly as remove() is. */
  override assertRemovable(...args: Parameters<ActorManager["assertRemovable"]>): void {
    if (super.cleanupObligation(args[0]) || this.#secondary.cleanupObligation(args[0])) return;
    const finishing = this.#finishingScope(args[0]);
    if (finishing) return finishing === "primary" ? super.assertRemovable(...args) : this.#secondary.assertRemovable(...args);
    return this.#isPrimary(args[0]) ? super.assertRemovable(...args) : this.#secondary.assertRemovable(...args);
  }
  override get releaseAdmissionHeld(): boolean { return super.releaseAdmissionHeld && this.#secondary.releaseAdmissionHeld; }
  override pauseForRelease(options: Parameters<ActorManager["pauseForRelease"]>[0] = {}): void {
    this.#releaseCheckpointReady = false;
    // Even an activation-only pause must prevent read-triggered reconciliation
    // from opening fresh custody while the directory joins its prior checkpoint work.
    this.#orphanReconcileHeld = true;
    super.pauseForRelease(options); this.#secondary.pauseForRelease(options);
  }
  override resumeAfterRelease(options: Parameters<ActorManager["resumeAfterRelease"]>[0] = {}): void {
    this.#releaseCheckpointReady = false;
    this.#orphanReconcileHeld = false;
    super.resumeAfterRelease(options); this.#secondary.resumeAfterRelease(options);
  }
  override activateAfterRelease(): void {
    super.activateAfterRelease(); this.#secondary.activateAfterRelease();
  }
  override withReleaseAdmission<T>(admit: () => T): T {
    return super.withReleaseAdmission(() => this.#secondary.withReleaseAdmission(admit));
  }
  override async checkpointForRelease(assertHeld?: () => void): Promise<void> {
    this.#releaseCheckpointReady = false;
    assertHeld?.();
    if (this.#orphanReconcilePending) {
      assertHeld?.(); await this.#orphanReconcilePending; assertHeld?.();
    }
    await Promise.all(this.#orphanRetirements);
    assertHeld?.();
    await super.checkpointForRelease(assertHeld);
    assertHeld?.();
    await this.#secondary.checkpointForRelease(assertHeld);
    assertHeld?.();
    this.#releaseCheckpointReady = true;
    this.releaseCheckpointReceipt();
  }
  override releaseCheckpointReceipt(): unknown {
    if (!this.#releaseCheckpointReady) throw new Error("Both actor scopes have not checkpointed");
    const primary = super.releaseCheckpointReceipt(), secondary = this.#secondary.releaseCheckpointReceipt();
    return this.#defaultScope === "project" ? { project: primary, session: secondary } : { project: secondary, session: primary };
  }
  override async close(): Promise<void> {
    await this.#sessionOrphans?.close();
    await Promise.all(this.#orphanRetirements);
    await Promise.all([super.close(), this.#secondary.close()]);
  }
}
