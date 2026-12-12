import fs from "node:fs";
import { expect } from "vitest";

// Numeric Windows file IDs can exceed MAX_SAFE_INTEGER. Keep identity probes
// exact, including descriptor probes inside readSync fault-injection spies.
export const fileIdentity = (file: string) => {
  const { dev, ino } = fs.statSync(file, { bigint: true });
  return `${dev}:${ino}`;
};
export const descriptorIdentity = (descriptor: number) => {
  const { dev, ino } = fs.fstatSync(descriptor, { bigint: true });
  return `${dev}:${ino}`;
};

let generation = 0;
const retainGeneration = (file: string): string => {
  const retained = `${file}.retained-${generation++}`;
  fs.renameSync(file, retained);
  return retained;
};

export const replaceGeneration = (replacement: string, file: string): void => {
  const before = fileIdentity(file);
  const retained = retainGeneration(file);
  fs.renameSync(replacement, file);
  expect(fileIdentity(retained)).toEqual(before);
  expect(fileIdentity(file)).not.toEqual(before);
};

// Reader fixtures can replay a replacement left by an older writer. Construct
// the known on-disk records directly instead of running a writer in the test.
export const replaceEventGeneration = (file: string, records: readonly unknown[]): void => {
  const replacement = `${file}.new`;
  fs.writeFileSync(replacement, records.map(record => `${JSON.stringify(record)}\n`).join(""));
  replaceGeneration(replacement, file);
};

export const legacyElision = (result: unknown) => ({ elided: true, bytes: Buffer.byteLength(JSON.stringify(result)) });
