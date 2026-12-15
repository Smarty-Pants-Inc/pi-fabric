import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MESH_ARCHIVE_CONFIG } from "../src/mesh/archive.js";
import { MeshStore, type MeshStoreOptions } from "../src/mesh/store.js";
import { MeshDedupeStoreFullError } from "../src/mesh.js";

// Keep reason: data safety at the dedupe cap. A hub whose receipt store lives above the off-lock
// grant line listed ~95,000 receipt names under `.lock` on EVERY keyed publish (smarty-dev#23287).
// The census admits a new key from the last listing's count plus the sequences reserved since.
// These cases pin its bound, that a present key and a pending intent are untouched by it, and that
// whatever it cannot know sends admission back to the listing.
// The census is used on Linux; on other platforms (and with PI_FABRIC_DEDUPE_CENSUS=0) admission is the
// off-lock grant and the locked listing, pinned in mesh-dedupe-capacity-headroom.test.ts.
const BOOT_ID = "/proc/sys/kernel/random/boot_id";
const supported = process.platform === "linux" && fs.existsSync(BOOT_ID);
/** DEDUPE_CENSUS_CREDIT in src/mesh/event-log.ts. */
const CREDIT = 256;
const roots: string[] = [];
const from = { id: "session:census", name: "census", kind: "main" as const };
const packet = (dedupeKey?: string) => ({ topic: "mesh.census", from, ...(dedupeKey ? { dedupeKey } : {}) });
const sha = (key: string) => createHash("sha256").update(key).digest("hex");
const receipts = (store: MeshStore) => path.join(store.root, "event-receipts");
const censusFile = (store: MeshStore) => path.join(store.root, "dedupe-census.json");
const census = (store: MeshStore) => JSON.parse(fs.readFileSync(censusFile(store), "utf8")) as
  { format: number; boot: string; keys: number; sequence: number };
// A cap of at most 10,001 could never satisfy the off-lock grant (count + keys + 10,000 < cap); with the
// census on that grant is not used at any cap. Every admission here is decided under `.lock`.
const createStore = (maxDedupeReceipts: number, options: MeshStoreOptions = {}, archived = false) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "mesh-dedupe-census-"));
  roots.push(root);
  if (archived) {
    const dir = path.join(root, "archive");
    fs.mkdirSync(dir);
    fs.writeFileSync(path.join(root, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir }));
  }
  return new MeshStore(path.join(root, "mesh"), 1024, 100, { stateBackend: "file", maxDedupeReceipts, ...options });
};
/** A store that has published before: its sequence counter exists (one unkeyed event, sequence 1). */
const born = async (maxDedupeReceipts: number, options: MeshStoreOptions = {}, archived = false) => {
  const store = createStore(maxDedupeReceipts, options, archived);
  await store.publish(packet());
  return store;
};
const sibling = (store: MeshStore, maxDedupeReceipts: number) =>
  new MeshStore(store.root, 1024, 100, { stateBackend: "file", maxDedupeReceipts });
/** Listings of the receipt directory, each marked with whether `.lock` was held. */
const observe = (store: MeshStore) => {
  const directory = receipts(store);
  const listings: boolean[] = [];
  const readdir = fs.readdirSync;
  vi.spyOn(fs, "readdirSync").mockImplementation((...args) => {
    if (args[0] === directory) listings.push(fs.existsSync(path.join(store.root, ".lock")));
    return Reflect.apply(readdir, fs, args);
  });
  return { listings, locked: () => listings.filter(Boolean).length };
};
// The cases' own looks at the directory go through opendir, so that `observe` sees the product's listings only.
const names = (directory: string): string[] => {
  const handle = fs.opendirSync(directory);
  try {
    const found: string[] = [];
    for (let entry = handle.readSync(); entry; entry = handle.readSync()) found.push(entry.name);
    return found;
  } finally { handle.closeSync(); }
};
/** A protected slot: an intent no publish here retries, so nothing settles or evicts it. */
const pendingIntent = (store: MeshStore, key: string, reservedSequence = 1_000_000): void => {
  fs.mkdirSync(receipts(store), { recursive: true });
  fs.writeFileSync(path.join(receipts(store), `${sha(key)}.pending.json`), JSON.stringify({
    dedupeKey: key, reservedSequence, eventId: randomUUID(), liveOffset: 2 ** 30 }));
};
const pendingNames = (store: MeshStore): number =>
  names(receipts(store)).filter(name => name.endsWith(".pending.json")).length;
const keyCount = (store: MeshStore): number => new Set(names(receipts(store))
  .map(name => /^([a-f0-9]{64})(\.pending)?\.json$/.exec(name)?.[1]).filter(Boolean)).size;

afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

describe.skipIf(!supported)("dedupe census", () => {
  it.each([[false, "single"], [false, "batch"], [true, "single"], [true, "batch"]] as const)(
    "lists the receipt directory under .lock once, then admits new keys without it (archive=%s, %s)", async (archived, mode) => {
      const store = await born(10_001, {}, archived);
      const publish = async (key: string) => mode === "single"
        ? store.publish(packet(key)) : (await store.publishBatch([packet(key)]))[0]!;
      const observed = observe(store);
      const first = await publish("key-0");
      expect(observed.listings).toEqual([true]);
      // The listing's count and the high-water it was taken at: never rewritten by an admission.
      const written = fs.readFileSync(censusFile(store), "utf8");
      expect(census(store)).toMatchObject({ format: 1, keys: 0, sequence: 1 });
      for (let index = 1; index <= 12; index++) await publish(`key-${index}`);
      expect(observed.listings).toEqual([true]);
      expect(fs.readFileSync(censusFile(store), "utf8")).toBe(written);
      expect(keyCount(store)).toBe(13);
      // A retry of a present key returns the first event and lists nothing.
      expect(await publish("key-0")).toEqual(first);
      expect(observed.listings).toEqual([true]);
    });

  it("is shared by every store on the root", async () => {
    const store = await born(10_001);
    const other = sibling(store, 10_001);
    const observed = observe(store);
    for (let index = 0; index < 6; index++) {
      await store.publish(packet(`a-${index}`));
      await other.publish(packet(`b-${index}`));
    }
    expect(observed.listings).toEqual([true]);
    expect(keyCount(store)).toBe(12);
  });

  it("counts every sequence reserved since the listing as a key, and lists again at that bound", async () => {
    const store = await born(5);
    const observed = observe(store);
    await store.publish(packet("k1"));
    expect(observed.locked()).toBe(1);
    // Unkeyed events add no key, but each reserves a sequence the census cannot tell from a key's.
    for (let index = 0; index < 3; index++) await store.publish(packet());
    await store.publish(packet("k2"));
    expect(observed.locked()).toBe(1);
    // Five sequences since a count of zero: the bound is at the cap although only two keys exist.
    await store.publish(packet("k3"));
    expect(observed.locked()).toBe(2);
    expect(census(store)).toMatchObject({ keys: 2, sequence: 6 });
    expect(keyCount(store)).toBe(3);
  });

  it(`lists again after ${CREDIT} reserved sequences, however much room the count left`, async () => {
    const store = await born(10_001);
    const observed = observe(store);
    await store.publish(packet("first"));
    expect(census(store)).toMatchObject({ keys: 0, sequence: 1 });
    for (let index = 0; index < CREDIT - 2; index++) await store.publish(packet());
    // Sequence 257: the 256th since the listing, the last one it pays for.
    expect((await store.publish(packet("within"))).sequence).toBe(CREDIT + 1);
    expect(observed.locked()).toBe(1);
    expect((await store.publish(packet("beyond"))).sequence).toBe(CREDIT + 2);
    expect(observed.locked()).toBe(2);
    expect(census(store)).toMatchObject({ keys: 2, sequence: CREDIT + 1 });
  }, 60_000);

  it("keeps the cap: at the bound it lists and evicts as before, and a protected full store still throws", async () => {
    const store = await born(4);
    const racing = sibling(store, 4);
    for (const key of ["p1", "p2", "p3"]) pendingIntent(store, key);
    const observed = observe(store);
    const first = await store.publish(packet("n1"));
    expect(keyCount(store)).toBe(4);
    // Three protected intents and one settled receipt fill the store: the next key evicts that receipt.
    const second = await racing.publish(packet("n2"));
    expect(second.sequence).toBeGreaterThan(first.sequence);
    expect(keyCount(store)).toBe(4);
    expect(fs.existsSync(path.join(receipts(store), `${sha("n1")}.json`))).toBe(false);
    expect(observed.locked()).toBe(2);
    // A present key is the same event for every store, at the cap too, and takes no slot.
    expect(await store.publish(packet("n2"))).toEqual(second);
    expect(await racing.publish(packet("n2"))).toEqual(second);
    expect(observed.locked()).toBe(2);
    // A fourth protected intent: nothing can be evicted to make room any more.
    pendingIntent(store, "p4");
    for (const writer of [store, racing, store]) {
      await expect(writer.publish(packet(`refused-${randomUUID()}`))).rejects.toBeInstanceOf(MeshDedupeStoreFullError);
    }
    // Every refusal listed; the first deferred, n2's receipt went in a bounded slice, and it listed again.
    expect(observed.locked()).toBe(6);
    // The protected intents never went.
    expect(pendingNames(store)).toBe(4);
    expect(keyCount(store)).toBe(4);
    expect(store.read().filter(event => event.dedupeKey).map(event => event.id)).toEqual([first.id, second.id]);
  });

  it("counts an intent-aware writer that leaves no census (a build before it) by its reservations", async () => {
    const store = await born(3);
    const observed = observe(store);
    await store.publish(packet("ours"));
    expect(observed.locked()).toBe(1);
    vi.stubEnv("PI_FABRIC_DEDUPE_CENSUS", "0");
    // That writer lists for itself, writes no census, and reserves sequences 3 and 4.
    const older = sibling(store, 3);
    await older.publish(packet("theirs-1"));
    await older.publish(packet("theirs-2"));
    expect(observed.locked()).toBe(3);
    expect(census(store)).toMatchObject({ keys: 0, sequence: 1 });
    vi.unstubAllEnvs();
    // Four sequences since a count of zero pass a cap of three: this key lists, and evicts.
    await store.publish(packet("ours-2"));
    expect(observed.locked()).toBe(4);
    expect(keyCount(store)).toBe(3);
  });

  it("never weakens what a death leaves: an intent written before it keeps its slot and its sequence", async () => {
    const store = await born(3);
    const observed = observe(store);
    await store.publish(packet("settled"));
    // A publisher that reserved sequence 3 and died after its intent: no census changed with it.
    fs.writeFileSync(path.join(store.root, "sequence"), "3");
    pendingIntent(store, "died", 3);
    await store.publish(packet("next"));
    expect(observed.locked()).toBe(1);
    expect(keyCount(store)).toBe(3);
    // The store is full of three keys. Four sequences since a count of zero: the listing decides.
    await store.publish(packet("after"));
    expect(observed.locked()).toBe(2);
    expect(pendingNames(store)).toBe(1);
    expect(keyCount(store)).toBe(3);
  });

  it("lists after a readable rollback inside the census window leaves a reservation uncounted", async () => {
    const store = await born(6);
    for (let sequence = 2; sequence <= 28; sequence++) await store.publish(packet());
    const observed = observe(store);
    for (const key of ["first", "second", "third"]) await store.publish(packet(key));
    expect(census(store)).toMatchObject({ keys: 0, sequence: 28 });
    expect(observed.listings).toEqual([true]);

    // The live append fails after the counter and intent have been written at sequence 32.
    const append = fs.appendFileSync;
    const live = path.join(store.root, "events.jsonl");
    const appendSpy = vi.spyOn(fs, "appendFileSync").mockImplementation((...args) => {
      if (args[0] === live) throw Object.assign(new Error("live append failed"), { code: "EIO" });
      return Reflect.apply(append, fs, args);
    });
    await expect(store.publish(packet("failed"))).rejects.toThrow("live append failed");
    appendSpy.mockRestore();
    const counter = path.join(store.root, "sequence");
    expect(JSON.parse(fs.readFileSync(counter, "utf8"))).toBe(32);
    expect(store.read().at(-1)?.sequence).toBe(31);
    expect(pendingNames(store)).toBe(1);
    expect(keyCount(store)).toBe(4);
    expect(observed.listings).toEqual([true]);

    // A counter-only rollback to 31 is still readable and inside the census window. The stale
    // witness would budget four keys for sequence 32, but there are five including the new key.
    fs.writeFileSync(counter, "31");
    const next = await store.publish(packet("after-rollback"));
    expect(keyCount(store)).toBe(5);
    expect(pendingNames(store)).toBe(1);
    expect(observed.listings, `sequence ${next.sequence}: census bound 4, key count 5`).toEqual([true, true]);
  });

  it.each(["EIO", "a malformed counter"] as const)(
    "a counter that cannot be read (%s) takes the listing, withdraws the census, and leaves none for the next key", async failure => {
      const store = await born(4);
      const observed = observe(store);
      await store.publish(packet("settled"));
      expect(census(store)).toMatchObject({ keys: 0, sequence: 1 });
      // A publisher reserved sequence 3 and died after its intent: the counter is 3, the last live line 2.
      const counter = path.join(store.root, "sequence");
      fs.writeFileSync(counter, "3");
      pendingIntent(store, "died", 3);
      // The next reservation cannot read the counter, so it repeats sequence 3: no census may count it.
      const read = fs.readFileSync;
      if (failure === "EIO") {
        let failed = false;
        vi.spyOn(fs, "readFileSync").mockImplementation((...args) => {
          if (args[0] === counter && !failed) { failed = true; throw Object.assign(new Error("read failed"), { code: "EIO" }); }
          return Reflect.apply(read, fs, args);
        });
      } else fs.writeFileSync(counter, "three");
      const repeated = await store.publish(packet("repeats"));
      expect(repeated.sequence).toBe(3);
      expect(observed.locked()).toBe(2);
      expect(fs.existsSync(censusFile(store))).toBe(false);
      vi.mocked(fs.readFileSync).mockRestore?.();
      // Three keys in a cap of four. The next healthy key has no census to spend: it lists, and counts all three.
      await store.publish(packet("healthy"));
      expect(observed.locked()).toBe(3);
      expect(census(store)).toMatchObject({ keys: 3, sequence: 3 });
      expect(keyCount(store)).toBe(4);
      // Full: the old census (zero keys at sequence 1) would have admitted this one without a count.
      await store.publish(packet("at-the-cap"));
      expect(observed.locked()).toBe(4);
      expect(keyCount(store)).toBe(4);
      expect(pendingNames(store)).toBe(1);
    });

  it("refuses the append when the counter cannot be read and the census cannot be withdrawn", async () => {
    const store = await born(10_001);
    await store.publish(packet("settled"));
    const counter = path.join(store.root, "sequence");
    const before = fs.readFileSync(counter, "utf8");
    fs.writeFileSync(counter, "not a number");
    const remove = fs.rmSync;
    vi.spyOn(fs, "rmSync").mockImplementation((...args) => {
      if (args[0] === censusFile(store)) throw Object.assign(new Error("read-only"), { code: "EROFS" });
      return Reflect.apply(remove, fs, args);
    });
    await expect(store.publish(packet("refused"))).rejects.toThrow(/census cannot be withdrawn/);
    vi.mocked(fs.rmSync).mockRestore();
    fs.writeFileSync(counter, before);
    expect(keyCount(store)).toBe(1);
    expect((await store.publish(packet("accepted"))).sequence).toBe(3);
  });

  it("after keys arrive with no reservation (a restore), admits at most the listing's remaining credit uncounted", async () => {
    // Here the listing was itself an admission, so 255 of its 256 sequences remain; a census left by a
    // compaction has all 256 (the most there is).
    const cap = CREDIT + 44;
    const store = await born(cap);
    const observed = observe(store);
    await store.publish(packet("before"));
    const counter = fs.readFileSync(path.join(store.root, "sequence"), "utf8");
    // A backup is copied in: the store now holds its cap in protected intents, and the counter did not move.
    for (let index = 0; index < cap; index++) pendingIntent(store, `restored-${index}`);
    expect(fs.readFileSync(path.join(store.root, "sequence"), "utf8")).toBe(counter);
    expect(keyCount(store)).toBe(cap + 1);
    // Unkeyed events spend all but three sequences of the first listing's credit.
    for (let index = 0; index < CREDIT - 4; index++) await store.publish(packet());
    for (const key of ["uncounted-1", "uncounted-2", "uncounted-3"]) await store.publish(packet(key));
    expect(observed.locked()).toBe(1);
    expect(keyCount(store)).toBe(cap + 4);
    // Credit spent: the listing counts and defers, bounded slices evict the four settled receipts off that
    // full count (no further listing), and admission lists again and refuses.
    await expect(store.publish(packet("counted"))).rejects.toBeInstanceOf(MeshDedupeStoreFullError);
    expect(observed.locked()).toBe(3);
    expect(keyCount(store)).toBe(cap);
    expect(pendingNames(store)).toBe(cap);
  }, 60_000);

  it("a census write that fails never fails the publish; the next new key lists", async () => {
    const store = await born(10_001);
    const observed = observe(store);
    const rename = fs.renameSync;
    vi.spyOn(fs, "renameSync").mockImplementation((...args) => {
      if (path.basename(String(args[1])) === "dedupe-census.json") throw Object.assign(new Error("no space"), { code: "ENOSPC" });
      return Reflect.apply(rename, fs, args);
    });
    expect((await store.publish(packet("unrecorded"))).sequence).toBe(2);
    expect(fs.existsSync(censusFile(store))).toBe(false);
    vi.mocked(fs.renameSync).mockRestore();
    await store.publish(packet("next"));
    expect(observed.locked()).toBe(2);
    expect(census(store)).toMatchObject({ keys: 1, sequence: 2 });
    await store.publish(packet("after"));
    expect(observed.locked()).toBe(2);
  });

  it.each([
    ["another boot", (stored: ReturnType<typeof census>) => ({ ...stored, boot: "another-boot" })],
    ["another format", (stored: ReturnType<typeof census>) => ({ ...stored, format: 2 })],
    ["a count that is not a number", (stored: ReturnType<typeof census>) => ({ ...stored, keys: "0" })],
    ["a torn file", () => "{\"format\":1,\"boot\""],
  ] as const)("never trusts a census from %s", async (_name, change) => {
    const store = await born(10_001);
    const observed = observe(store);
    await store.publish(packet("first"));
    const changed = change(census(store));
    fs.writeFileSync(censusFile(store), typeof changed === "string" ? changed : JSON.stringify(changed));
    await store.publish(packet("next"));
    expect(observed.locked()).toBe(2);
    expect(census(store)).toMatchObject({ format: 1, keys: 1, sequence: 2 });
  });

  it("a rollback below the census forces a listing even if unkeyed appends advance the counter again", async () => {
    const store = await born(10_001);
    const observed = observe(store);
    await store.publish(packet("k1"));
    await store.publish(packet("k2"));
    // A later listing left a census at sequence 5; the counter was then set back to 3.
    fs.writeFileSync(censusFile(store), JSON.stringify({ ...census(store), keys: 2, sequence: 5 }));
    const reopened = sibling(store, 10_001);
    await reopened.publish(packet());
    expect((await reopened.publish(packet())).sequence).toBe(5);
    expect(observed.listings).toEqual([true]);
    // If the old census survived, sequence 6 would now appear to fit without a listing.
    await reopened.publish(packet("k3"));
    expect(observed.listings).toEqual([true, true]);
  });

  it("without a readable boot id every new key lists under .lock: no census, and no off-lock grant either", async () => {
    // Far below the grant line, where the off-lock names count would have admitted.
    const store = await born(100_000);
    const observed = observe(store);
    const read = fs.readFileSync;
    vi.spyOn(fs, "readFileSync").mockImplementation((...args) => {
      if (args[0] === BOOT_ID) throw Object.assign(new Error("no boot id"), { code: "ENOENT" });
      return Reflect.apply(read, fs, args);
    });
    for (let index = 0; index < 4; index++) await store.publish(packet(`key-${index}`));
    expect(observed.listings).toEqual([true, true, true, true]);
    expect(fs.existsSync(censusFile(store))).toBe(false);
    vi.mocked(fs.readFileSync).mockRestore();
    await store.publish(packet("with-boot-id"));
    await store.publish(packet("with-boot-id-2"));
    expect(observed.listings).toEqual([true, true, true, true, true]);
    expect(census(store)).toMatchObject({ keys: 4, sequence: 5 });
  });

  it("is off with PI_FABRIC_DEDUPE_CENSUS=0: every new key keeps the locked listing and no census is written", async () => {
    vi.stubEnv("PI_FABRIC_DEDUPE_CENSUS", "0");
    const store = await born(10_001);
    const observed = observe(store);
    for (let index = 0; index < 4; index++) await store.publish(packet(`key-${index}`));
    expect(observed.locked()).toBe(4);
    expect(names(store.root).filter(name => name.startsWith("dedupe-census"))).toEqual([]);
  });

  it("decides under .lock only: with the census on, no publish lists off-lock and no names count can admit", async () => {
    // Far below the grant line: before the census, an off-lock listing granted each of these admissions.
    const store = await born(100_000);
    const observed = observe(store);
    for (let index = 0; index < 4; index++) await store.publish(packet(`key-${index}`));
    expect(observed.listings).toEqual([true]);
  });

});
