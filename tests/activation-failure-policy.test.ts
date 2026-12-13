import { describe, expect, it } from "vitest";
import { activationBlockClass, classifyActivationFailure } from "../src/actors/activation-failure.js";

const exit = "Child Pi exited before requested model admission completed; task was not sent";
const denial = "MODEL POLICY: task-agent/normal may not run example/model high; allowed: none";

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
    "tmpdir: short private TMPDIR unavailable (no suitable private candidate); child launched on /tmp/run/tmp and bash may be refused by the fleet guard",
    "advisory: some operations may be refused by the sandbox",
    "Bash may be refused by the security policy",
    "Bash could be blocked by the guard on this host",
    "tmpdir: short private TMPDIR unavailable (diagnostic failed); child launched with run-local TMPDIR /work/401/runs/example/tmp",
  ])("does not treat launch advice as a refusal: %s", warning => {
    expect(classifyActivationFailure({ lastError: "Directive reply missing", evidence: [warning] })).toMatchObject({ code: "unknown", transient: false });
    expect(classifyActivationFailure({ lastError: "Error: 502 Bad Gateway", evidence: [warning] })).toMatchObject({ code: "provider-transient", transient: true });
  });

  it.each([
    "Refused by security policy", "Error: Bash refused by the fleet bash guard", "Request was blocked by the guard",
    "content_filter", "security policy violation", "Request denied by content policy",
  ])(
    "still blocks a real refusal in the error or worker evidence: %s", refusal => {
      const expected = { code: "security-policy", transient: false };
      expect(classifyActivationFailure({ lastError: `${exit}: ${refusal}` })).toMatchObject(expected);
      expect(classifyActivationFailure({ lastError: exit, evidence: [refusal] }))
        .toMatchObject({ ...expected, classification: expect.stringContaining("in a worker warning") });
    });
});
