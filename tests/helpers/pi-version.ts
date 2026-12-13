import { readFileSync } from "node:fs";

// Compatibility runs must select their host explicitly. Otherwise certify the pinned SDK.
const manifest = JSON.parse(readFileSync(new URL("../../package.json", import.meta.url), "utf8"));
export const expectedPiVersion: string = process.env.FABRIC_TEST_PI_VERSION ?? manifest.devDependencies["@earendil-works/pi-coding-agent"];
