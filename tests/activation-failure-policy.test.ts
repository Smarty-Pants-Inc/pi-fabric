import { describe, expect, it } from "vitest";
import { activationBlockClass, classifyActivationFailure } from "../src/actors/activation-failure.js";

const exit = "Child Pi exited before requested model admission completed; task was not sent";
const denial = "MODEL POLICY: task-agent/normal may not run example/model high; allowed: none";
const fallback = "tmpdir: short private TMPDIR unavailable (no suitable private candidate); child launched on /tmp/run/tmp and bash may be refused by the fleet guard";
const bashRefusal = "Bash refused by the fleet bash guard";
// Fabric's own typed refusals (agents/model-class-policy.ts, agents/model-policy-log.ts, host-compatibility.ts).
const classDenial = "Model policy /etc/example/classes.json (agents.modelPolicy.classTablePath), row task-mechanical: outside-row; " +
  "to request an exception, add seat_or_role (the class), model, thinking, reason, recorded_by, link and until (YYYY-MM-DD) to \"exceptions\" and recompute sha256; no worker started.";
const exceptionDenial = "model example/opus (role task-agent) requires modelReason (host-approved model exception) (missing reference: invalid-reason); " +
  "modelReason must cite a ref listed in the host model-exceptions.json; no worker started";
const deniedModel = "Fabric model \"example/denied\" is denied by fleet policy #2236. Ask the host administrator for an allowed replacement.";

describe("actor activation policy failures", () => {
  it.each([denial, `${exit}: ${denial}`])("keeps a model refusal hard: %s", lastError => {
    const failure = classifyActivationFailure({ lastError });
    expect(failure).toMatchObject({ code: "model-policy", transient: false, classification: expect.stringMatching(/^permanent:/) });
    expect(activationBlockClass(failure.code)).toBe("hard");
  });

  it.each([classDenial, exceptionDenial, deniedModel, `${exit}: ${classDenial}`])("keeps Fabric's own model refusals hard: %s", lastError => {
    const failure = classifyActivationFailure({ lastError });
    expect(failure).toMatchObject({ code: "model-policy", transient: false });
    expect(activationBlockClass(failure.code)).toBe("hard");
  });

  it("keeps an unreadable root lane retryable, not a model refusal", () => {
    const laneUnresolved = "model example/opus (role task-agent) requires modelReason (host-approved model exception) " +
      "(smarty-dev#1: lane-unresolved); modelReason must cite a ref listed in the host model-exceptions.json; no worker started";
    expect(classifyActivationFailure({ lastError: laneUnresolved, laneUnresolved: true }))
      .toMatchObject({ code: "lane-unresolved", transient: true });
  });

  // pi-ai labels a retryable failure with no HTTP status "network or server error" (utils/error-body.js
  // formatProviderError); one such provider blip used to park an actor with a hard block.
  it("retries Pi's own retryable provider label", () => {
    const lastError = "cliproxyapi/gpt-6.3-astra: cliproxyapi API error: network or server error";
    expect(classifyActivationFailure({ lastError })).toMatchObject({ code: "provider-transient", transient: true });
  });

  it("only retries the admission exit without a permanent cause", () => {
    expect(classifyActivationFailure({ lastError: exit })).toMatchObject({ code: "child-exit-before-admission", transient: true });
    expect(classifyActivationFailure({ lastError: exit, error: `${exit}:\n${denial}` })).toMatchObject({ code: "model-policy", transient: false });
  });

  it.each([
    fallback,
    "tmpdir: short private TMPDIR unavailable (diagnostic failed); child launched with run-local TMPDIR /work/401/runs/example/tmp",
  ])("does not treat Fabric's TMPDIR advice as a refusal: %s", warning => {
    expect(classifyActivationFailure({ lastError: exit, evidence: [warning] })).toMatchObject({ code: "child-exit-before-admission", transient: true });
    expect(classifyActivationFailure({ lastError: "Directive reply missing", evidence: [warning] })).toMatchObject({ code: "unknown", transient: false });
    expect(classifyActivationFailure({ lastError: "Error: 502 Bad Gateway", evidence: [warning] })).toMatchObject({ code: "provider-transient", transient: true });
  });

  it.each([
    bashRefusal, `Error: ${bashRefusal}`, "Refused by security policy", "Request was blocked by the guard",
    "Bash blocked by the guard", "Generation refused by provider", `${fallback}\n${bashRefusal}`,
    // Unrecognised warnings aren't Fabric launch advice, even if phrased conditionally.
    "advisory: some operations may be refused by the sandbox",
    "Bash may be refused by the security policy",
    "Bash could be blocked by the guard on this host",
    "content_filter", "security policy violation", "Request denied by content policy",
  ])(
    "keeps policy matches hard in the error or worker evidence: %s", refusal => {
      const expected = { code: "security-policy", transient: false };
      expect(classifyActivationFailure({ lastError: `${exit}: ${refusal}` })).toMatchObject(expected);
      const failure = classifyActivationFailure({ lastError: exit, evidence: [refusal] });
      expect(failure).toMatchObject({ ...expected, classification: expect.stringContaining("in a worker warning") });
      expect(activationBlockClass(failure.code)).toBe("hard");
    });
});
