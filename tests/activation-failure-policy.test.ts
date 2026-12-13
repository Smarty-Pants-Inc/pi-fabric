import { describe, expect, it } from "vitest";
import { activationBlockClass, classifyActivationFailure } from "../src/actors/activation-failure.js";

const exit = "Child Pi exited before requested model admission completed; task was not sent";
const denial = "MODEL POLICY: task-agent/normal may not run example/model high; allowed: none";
const fallback = "tmpdir: short private TMPDIR unavailable (no suitable private candidate); child launched on /tmp/run/tmp and bash may be refused by the fleet guard";
const bashRefusal = "Bash refused by the fleet bash guard";

describe("actor activation policy failures", () => {
  it.each([denial, `${exit}: ${denial}`])("keeps a model refusal hard: %s", lastError => {
    const failure = classifyActivationFailure({ lastError });
    expect(failure).toMatchObject({ code: "model-policy", transient: false, classification: expect.stringMatching(/^permanent:/) });
    expect(activationBlockClass(failure.code)).toBe("hard");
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
