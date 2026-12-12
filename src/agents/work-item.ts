import { AgentInputError } from "../host-compatibility.js";

export const WORK_ITEM_MAX_LENGTH = 200;
// Match the exact public origin and path. No query, fragment, credentials, port,
// escaping, trailing slash, or normalization of alternate URL spelling.
export const WORK_ITEM_PATTERN = "^https://github\\.com/[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*/(?!\\.{1,2}/)[A-Za-z0-9._-]+/(?:issues|pull)/[1-9][0-9]*(?![\\s\\S])";
const workItemPattern = new RegExp(WORK_ITEM_PATTERN);

export const readWorkItem = (value: unknown): string | null =>
  typeof value === "string" && value.length <= WORK_ITEM_MAX_LENGTH && workItemPattern.test(value) ? value : null;

export const parseWorkItem = (value: unknown): string | undefined => {
  if (value === undefined) return undefined;
  const workItem = readWorkItem(value);
  if (workItem === null) {
    throw new AgentInputError("workItem", "Invalid workItem: expected a canonical https://github.com/{owner}/{repo}/issues/{number} or /pull/{number} URL (at most 200 characters)");
  }
  return workItem;
};

/** Stable launch facts. Historical run records may omit any of these fields. */
export interface RunAttribution {
  parentSession: string | null;
  parentRun: string | null;
  workItem: string | null;
}

export const runAttribution = (record?: Partial<Record<keyof RunAttribution, unknown>>): RunAttribution => ({
  parentSession: typeof record?.parentSession === "string" && record.parentSession ? record.parentSession : null,
  parentRun: typeof record?.parentRun === "string" && record.parentRun ? record.parentRun : null,
  workItem: readWorkItem(record?.workItem),
});
