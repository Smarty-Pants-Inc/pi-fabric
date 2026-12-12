import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SessionManager } from "@earendil-works/pi-coding-agent";
import { describe, expect, it, vi } from "vitest";
import { diagnostics } from "../src/core/diagnostics.js";
import { SessionEntryCursor } from "../src/core/preview.js";
import {
  PROXY_CONTRACT_CUSTOM_TYPE,
  ProxyContractLedger,
} from "../src/core/proxy-contract.js";

type Entry = {
  id: string;
  parentId: string | null;
  type: string;
  customType?: string;
  details?: { names?: string[] };
  message?: { role: string; content: string };
};

describe("proxy contract session restore", () => {
  it.each(["early id", "custom", "custom_message"])("resumes Pi's branch and locates a torn append (%s)", async type => {
    const dir = mkdtempSync(join(tmpdir(), "fabric-torn-journal-"));
    const warn = vi.spyOn(diagnostics, "warn").mockImplementation(() => {});
    try {
      const file = join(dir, "session.jsonl");
      const timestamp = new Date(0).toISOString();
      const header = { type: "session", version: 3, id: "torn-journal-test", timestamp, cwd: dir };
      const receipt = (id: string, parentId: string | null, name: string) => JSON.stringify({
        type: "custom_message", id, parentId, timestamp, customType: PROXY_CONTRACT_CUSTOM_TYPE,
        content: "Synthetic reminder", display: false, details: { names: [name] },
      });
      const earlier = receipt("earlier", null, "earlier_only");
      const torn = receipt("interrupted", "earlier", "interrupted_only").slice(0, -5);
      // Pi can put the id after a payload with nested {"type":...} objects, even across read chunks.
      const payload = [{ type: "text", text: "π".repeat(70_000) }, { type: "text", text: "end" }];
      const missing = type === "early id" ? receipt("missing", "interrupted", "missing_only") : JSON.stringify({
        type, customType: "nested", ...(type === "custom" ? { data: payload } : { content: payload, display: false }),
        id: "missing", parentId: "interrupted", timestamp,
      });
      const survivor = receipt("survivor", "missing", "survivor_only");
      const sibling = receipt("sibling", "earlier", "sibling_only");
      const tip = receipt("tip", "survivor", "tip_only");
      const journal = [JSON.stringify(header), earlier, torn + missing, survivor, sibling, tip, ""].join("\n");
      writeFileSync(file, journal);

      const manager = SessionManager.open(file);
      const branch = manager.getBranch();
      expect(branch.map(entry => entry.id)).toEqual(["survivor", "tip"]);
      expect(manager.getEntry("missing")).toBeUndefined();
      const ledger = new ProxyContractLedger();
      ledger.restoreFromSessionManager(manager);
      expect(ledger.take(["earlier_only", "interrupted_only", "missing_only", "survivor_only", "sibling_only", "tip_only"]))
        .toEqual(["earlier_only", "interrupted_only", "missing_only", "sibling_only"]);

      const cursor = new SessionEntryCursor();
      expect(cursor.reset(manager, 8)).toEqual({ entries: branch, reset: true, leafId: "tip" });
      expect(cursor.read(manager)).toEqual({ entries: [], reset: false, leafId: "tip" });
      await vi.waitFor(() => expect(warn).toHaveBeenCalledExactlyOnceWith("src/core/preview.ts",
        "[pi-fabric] active session torn-journal-test journal line 3: missing parent missing; using Pi's surviving branch from journal line 4"));
      expect(readFileSync(file, "utf8")).toBe(journal);
    } finally {
      warn.mockRestore();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("restores the active ledger from a large history without requesting a full branch", () => {
    const entries: Entry[] = [];
    const byId = new Map<string, Entry>();
    let parentId: string | null = null;
    const count = 5_000;

    for (let index = 0; index < count; index++) {
      const id = `entry-${index}`;
      const entry: Entry = index === 37 || index === 2_501 || index === count - 1
        ? {
            id,
            parentId,
            type: "custom_message",
            customType: PROXY_CONTRACT_CUSTOM_TYPE,
            details: { names: [`captured_${index}`] },
          }
        : {
            id,
            parentId,
            type: "message",
            message: { role: "user", content: `synthetic history row ${index}` },
          };
      entries.push(entry);
      byId.set(id, entry);
      parentId = id;
    }

    // A ledger entry on a sibling branch must not affect the active branch's restore.
    const abandoned: Entry = {
      id: "abandoned-ledger",
      parentId: "entry-1200",
      type: "custom_message",
      customType: PROXY_CONTRACT_CUSTOM_TYPE,
      details: { names: ["abandoned_only"] },
    };
    byId.set(abandoned.id, abandoned);

    const activeBranch = entries;
    const sessionManager = {
      getLeafEntry: vi.fn(() => entries.at(-1)),
      getEntry: vi.fn((id: string) => byId.get(id)),
      getBranch: vi.fn(() => activeBranch),
    };

    const legacy = new ProxyContractLedger();
    legacy.restoreFromEntries(sessionManager.getBranch());
    const expected = legacy.take([
      "captured_37",
      "captured_2501",
      "captured_4999",
      "abandoned_only",
      "not_captured",
    ]);
    sessionManager.getBranch.mockClear();

    const restored = new ProxyContractLedger();
    restored.restoreFromSessionManager(
      sessionManager as unknown as Parameters<ProxyContractLedger["restoreFromSessionManager"]>[0],
    );

    expect(restored.take([
      "captured_37",
      "captured_2501",
      "captured_4999",
      "abandoned_only",
      "not_captured",
    ])).toEqual(expected);
    expect(expected).toEqual(["abandoned_only", "not_captured"]);
    expect(sessionManager.getBranch).not.toHaveBeenCalled();
    expect(sessionManager.getEntry).toHaveBeenCalledTimes(count - 1);
    expect(sessionManager.getLeafEntry).toHaveBeenCalledTimes(1);
  });

  it("resets cleanly on a host without point-entry lookups instead of falling back to getBranch", () => {
    const ledger = new ProxyContractLedger();
    ledger.restoreFromEntries([{
      type: "custom_message",
      customType: PROXY_CONTRACT_CUSTOM_TYPE,
      details: { names: ["old_branch_name"] },
    }]);
    const getBranch = vi.fn(() => [{
      type: "custom_message",
      customType: PROXY_CONTRACT_CUSTOM_TYPE,
      details: { names: ["unread_legacy_name"] },
    }]);

    ledger.restoreFromSessionManager({ getBranch } as unknown as Parameters<ProxyContractLedger["restoreFromSessionManager"]>[0]);

    expect(ledger.take(["old_branch_name", "unread_legacy_name"])).toEqual([
      "old_branch_name",
      "unread_legacy_name",
    ]);
    expect(getBranch).not.toHaveBeenCalled();
  });
});
