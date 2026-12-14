import fs from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { parse } from "yaml";

const workflow = parse(fs.readFileSync(fileURLToPath(new URL("../.github/workflows/test.yml", import.meta.url)), "utf8"));
const setup = parse(fs.readFileSync(new URL("../.github/actions/check-setup/action.yml", import.meta.url), "utf8"));
type Step = { name?: string; run?: string; uses?: string; with?: Record<string, string> };
const linux = workflow.jobs["linux-gates"].steps as Step[];
const linuxRestoringJobs = ["linux-lanes-a", "linux-lanes-b", "linux-tests"];
const windows = workflow.jobs["windows-gates"].steps as Step[];
const testSteps = (steps: Step[]) => steps.flatMap((step, index) =>
  /\b(?:bunx vitest|bun run test:|ci-linux-lanes\.sh)/.test(step.run ?? "") ? [index] : []);

describe("CI build prerequisites", () => {
  it("builds the published workers before every test step", () => {
    const build = linux.findIndex(step => step.run === "bun run build");
    expect(build).toBeGreaterThanOrEqual(0);
    expect(testSteps(linux)).toEqual([]);
    expect(linux.findIndex(step => step.with?.name === "dist-ubuntu-latest")).toBeGreaterThan(build);
    // Every Linux job that runs tests restores the one gated build; none rebuilds it.
    for (const name of linuxRestoringJobs) {
      const job = workflow.jobs[name];
      const steps = job.steps as Step[];
      const restore = steps.findIndex(step => step.uses === "./.github/actions/check-setup"
        && step.with?.["dist-artifact"] === "dist-ubuntu-latest");
      expect(restore, `${name} restores the gated Linux build`).toBeGreaterThanOrEqual(0);
      expect(steps.some(step => step.run === "bun run build"), `${name} must not rebuild`).toBe(false);
      expect(testSteps(steps).length).toBeGreaterThan(0);
      for (const index of testSteps(steps)) expect(restore, `restore must precede ${steps[index]!.name}`).toBeLessThan(index);
    }
    for (const name of ["linux-lanes-a", "linux-lanes-b"]) expect(workflow.jobs[name].needs).toBe("linux-gates");
    expect(workflow.jobs["linux-tests"].needs).toEqual(["linux-lanes-a", "linux-lanes-b"]);

    const nativeBuild = windows.findIndex(step => step.run === "bun run build");
    expect(nativeBuild).toBeGreaterThanOrEqual(0);
    expect(windows.findIndex(step => step.with?.name === "dist-windows-latest")).toBeGreaterThan(nativeBuild);
    for (const name of ["windows-tests", "windows-acceptance"]) {
      const job = workflow.jobs[name];
      expect(job.needs).toBe("windows-gates");
      const restore = (job.steps as Step[]).findIndex(step => step.uses === "./.github/actions/check-setup"
        && step.with?.["dist-artifact"] === "dist-windows-latest");
      expect(restore).toBeGreaterThanOrEqual(0);
      expect(testSteps(job.steps).length).toBeGreaterThan(0);
      for (const index of testSteps(job.steps)) expect(restore).toBeLessThan(index);
    }
  });

  it("installs the artifact's pinned Bend release with a checksum", () => {
    const { bend } = JSON.parse(fs.readFileSync(fileURLToPath(new URL("../src/verified/generated/manifest.json", import.meta.url)), "utf8")) as { bend: string };
    const install = linux.find(step => step.name === "Install pinned Bend proof compiler")?.run ?? "";
    expect(install).toContain(`gh release download -R bendlang/bend v${bend} -p bend-${bend}-linux-x64.tar.gz`);
    expect(install).toMatch(/echo "[a-f0-9]{64}  \$RUNNER_TEMP\/bend\.tar\.gz" \| sha256sum -c -/);
  });

  it("refreshes apt metadata before installing Linux runtime prerequisites", () => {
    expect(linux.some(step => step.uses === "./.github/actions/check-setup")).toBe(true);
    const prerequisites = (setup.runs.steps as Step[]).find(step => step.name === "Install runtime prerequisites")?.run ?? "";
    const update = prerequisites.indexOf("sudo apt-get update");
    const install = prerequisites.indexOf("sudo apt-get install");
    expect(update).toBeGreaterThanOrEqual(0);
    expect(install).toBeGreaterThan(update);
  });

  it("lets both platforms finish when one fails", () => {
    for (const name of ["linux-gates", ...linuxRestoringJobs]) expect(workflow.jobs[name]["runs-on"]).toContain("ubuntu-latest");
    expect(workflow.jobs["windows-gates"]["runs-on"]).toBe("windows-latest");
    for (const name of ["linux-gates", "windows-gates"]) expect(workflow.jobs[name].needs).toBeUndefined();
    expect(workflow.jobs["windows-tests"].strategy["fail-fast"]).toBe(false);
  });
});
