import fs from "node:fs";
import path from "node:path";
import { readFileRetrying, writeJsonAtomic } from "../core/atomic-write.js";

// One native attempt owns these markers. The delivery hook writes before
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
type FollowUpAdmissionFailure = { messageId: string; reason: string };
const isAdmissionFailure = (value: unknown): value is FollowUpAdmissionFailure => {
  const failure = value as Partial<FollowUpAdmissionFailure> | null;
  return typeof failure?.messageId === "string" && /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(failure.messageId) &&
    typeof failure.reason === "string" && /^[a-z][a-z0-9_-]{0,63}$/.test(failure.reason);
};
// Persist only the refused UUID and Pi's reason code, never the submitted input.
export const failFollowUpAdmission = (directory: string, attempt: string, { messageId, reason }: FollowUpAdmissionFailure): void => {
  const failure = { messageId, reason };
  if (!isAdmissionFailure(failure)) throw new Error("Invalid tracked follow-up admission failure");
  writeJsonAtomic(marker(directory, attempt, "refused"), failure, { durable: true });
};
export const readFollowUpAdmissionFailure = (directory: string, attempt: string | undefined): FollowUpAdmissionFailure | undefined => {
  if (!attempt) return;
  try {
    const value: unknown = JSON.parse(readFileRetrying(marker(directory, attempt, "refused")));
    if (isAdmissionFailure(value)) return { messageId: value.messageId, reason: value.reason };
  } catch { /* A missing or unreadable diagnostic does not supply details. */ }
};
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
