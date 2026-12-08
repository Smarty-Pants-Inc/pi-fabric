import fs from "node:fs";
import path from "node:path";

// One native attempt owns these empty markers. The delivery hook writes before
// Pi publishes message_start, so both the SDK listener and RPC worker can match
// the exact assistant occurrence without modifying Pi's journal or message.
const marker = (directory: string, attempt: string, kind: string): string =>
  path.join(directory, `.follow-up-${attempt}-${kind}`);
const mark = (directory: string, attempt: string, kind: string): void => {
  fs.writeFileSync(marker(directory, attempt, kind), "", { mode: 0o600 });
};
const marked = (directory: string, attempt: string | undefined, kind: string): boolean =>
  !!attempt && fs.existsSync(marker(directory, attempt, kind));

export const markFollowUpBatch = (directory: string, attempt: string): void => mark(directory, attempt, "batch");
export const hasFollowUpBatch = (directory: string, attempt: string | undefined): boolean => marked(directory, attempt, "batch");
export const failFollowUpAdmission = (directory: string, attempt: string): void => mark(directory, attempt, "refused");
export const followUpAdmissionFailed = (directory: string, attempt: string | undefined): boolean => marked(directory, attempt, "refused");
export const skipFollowUpAnswer = (directory: string, attempt: string, ordinal: number): void => mark(directory, attempt, `skip-${ordinal}`);
export const shouldSkipFollowUpAnswer = (directory: string, attempt: string | undefined, ordinal: number): boolean =>
  marked(directory, attempt, `skip-${ordinal}`);

// The delivery and reply hooks are independent Pi entries. Use the same
// process-owned occurrence across bundles and extension reloads.
const assistantOrdinals = Symbol.for("pi-fabric.worker.follow-up-assistant-ordinals.v1");
const processState = globalThis as typeof globalThis & { [assistantOrdinals]?: { attempt: string; ordinal: number } };
export const nextFollowUpAssistantOrdinal = (attempt: string): number => {
  if (processState[assistantOrdinals]?.attempt !== attempt) processState[assistantOrdinals] = { attempt, ordinal: 0 };
  return ++processState[assistantOrdinals]!.ordinal;
};
export const shouldSkipCurrentFollowUpAnswer = (directory: string, attempt: string): boolean => {
  const current = processState[assistantOrdinals];
  return current?.attempt === attempt && shouldSkipFollowUpAnswer(directory, attempt, current.ordinal);
};
