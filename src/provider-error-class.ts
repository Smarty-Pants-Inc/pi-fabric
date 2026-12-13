/**
 * smarty-dev#8742: tell a provider error a retry cannot fix from one that backoff can.
 *
 * Pi exposes the failed assistant message, not the SDK error object. Alongside recovery and
 * diagnostics, `errorMessage` can carry an HTTP status and, on older hosts, a JSON body:
 *
 * - Pi's sanitized format: `<provider> API error (503)` with an optional `: <detail>`
 * - Older Anthropic SDK: `409 {"type":"error","error":{"type":"invalid_request_error","message":"..."}}`
 * - Older OpenAI SDK via formatProviderError: `<provider> API error (409): {"type":"...",...}` or `409: {...}`
 *
 * Pi drops response headers on errors. A bare 409 stays a conflict throttle; a 409 with a
 * non-retryable body type is non-retryable. A retry-after value survives only when Pi reports
 * the server's requested delay in the error itself.
 */

export const PROVIDER_BACKOFF_BASE_MS = 60_000;

/** How a failed turn's provider error is handled. */
export interface ProviderErrorClass {
  retryable: boolean;
  /** Connection faults use a short hold; rate limits cannot be expedited by peer delivery. */
  backoff?: "connection" | "rate-limit";
  /** Server-requested delay, when Pi's provider retry helper surfaces it. */
  retryAfterMs?: number;
  /** The HTTP status Pi's formatted message carries, when it carries one. */
  status?: number;
  /** The body's error type, only when it is one of the known types below. */
  type?: string;
  /** A fixed gateway code Fabric recognises (compaction_affinity_missing or model_not_found). */
  code?: string;
  /**
   * One short line for wake status reasons, notices, and alarms, built ONLY from the status, the
   * allowlisted type and the fixed code. Never provider text: a provider can echo prompt or secret
   * content in its error message, and this line reaches peers, owners and the mesh bridge. The full
   * provider text stays in the failed assistant message, which Pi keeps in the local session log.
   */
  short: string;
  /**
   * The evidence that decided: a Pi diagnostic, the status, the parsed body, raw text, or nothing
   * ("default": no status, no body, no known token).
   */
  basis: "diagnostic" | "status" | "body" | "text" | "default";
}

type FailedTurn = { stopReason?: unknown; rawStopReason?: unknown; errorMessage?: unknown; diagnostics?: unknown; recovery?: unknown };

export interface ModelRefusalClassification {
  kind: "model-refusal";
}

// Anthropic/OpenAI error types that describe the request or the credentials, not load.
const NON_RETRYABLE_TYPES = new Set([
  "invalid_request_error", "authentication_error", "permission_error", "not_found_error",
  "request_too_large", "invalid_api_key", "model_not_found",
]);
// Error types that describe load, whatever 4xx status a gateway wraps them in.
const RETRYABLE_TYPES = new Set(["rate_limit_error", "overloaded_error", "api_error", "timeout_error", "rate_limit_exceeded"]);
const AFFINITY = "compaction_affinity_missing";
// The only body tokens a short line may carry (smarty-dev#8742 security review): known types, fixed codes.
const KNOWN_TYPES = new Set([...NON_RETRYABLE_TYPES, ...RETRYABLE_TYPES]);
const KNOWN_CODES = new Set([AFFINITY, "model_not_found"]);
const known = (value: string | undefined, allowed: ReadonlySet<string>): string | undefined =>
  value !== undefined && allowed.has(value) ? value : undefined;

// pi-ai's retry helper leaves this envelope when Retry-After exceeds its native delay budget.
const SERVER_RETRY_DELAY = /^Server requested (\d+)s retry delay \(max: \d+s\)(?:\.\s*|$)/;
const CONNECTION_ERROR = /\b(?:ENOTFOUND|EAI_AGAIN|ECONNREFUSED|ECONNRESET|ETIMEDOUT|ESOCKETTIMEDOUT|UND_ERR_(?:CONNECT|HEADERS|BODY)_TIMEOUT)\b|^(?:(?:API )?connection (?:error|refused|reset|timed out)|socket (?:hang up|timeout|timed out)|request timed out|fetch failed)\b/i;

// A sanitized status needs a Pi error label and a boundary (end of line, closing wrapper
// or separator). Match against the original text so clipping the prefix cannot create a boundary.
const SANITIZED_STATUS = /^[\s\S]{0,200}?\b(?:error|request failed) \((\d{3})\)(?=[ \t]*(?:$|[\r\n)\]}.,;]|- ))/;

/** The HTTP status at the head of a pi-ai formatted provider error, if any. */
const statusOf = (message: string): { status: number; sanitized: boolean } | undefined => {
  const text = message.replace(SERVER_RETRY_DELAY, "");
  const head = text.slice(0, 200);
  const legacy = /^\s*(\d{3})(?=[\s:]|$)/.exec(head) ?? /\((\d{3})\):/.exec(head);
  const match = legacy ?? SANITIZED_STATUS.exec(text);
  if (!match) return undefined;
  const status = Number(match[1]);
  return status >= 400 && status <= 599 ? { status, sanitized: !legacy } : undefined;
};

interface ErrorBody { type?: string | undefined; code?: string | undefined; message?: string | undefined }

const text = (value: unknown): string | undefined => typeof value === "string" && value ? value : undefined;

/** The provider's JSON error body, parsed; a truncated body falls back to its first "type" field. */
const bodyOf = (message: string): ErrorBody | undefined => {
  const start = message.indexOf("{");
  if (start < 0) return undefined;
  try {
    const parsed = JSON.parse(message.slice(start)) as Record<string, unknown>;
    const inner = (parsed?.error && typeof parsed.error === "object" ? parsed.error : parsed) as Record<string, unknown>;
    const type = text(inner.type) ?? (text(parsed.type) !== "error" ? text(parsed.type) : undefined);
    return { type, code: text(inner.code) ?? text(parsed.code), message: text(inner.message) ?? text(parsed.message) };
  } catch {
    // pi-ai truncates long bodies (MAX_PROVIDER_ERROR_BODY_CHARS), which breaks JSON.parse.
    const type = /"type"\s*:\s*"([a-z_]+_error)"/.exec(message.slice(start))?.[1];
    return type ? { type } : undefined;
  }
};

/** Structured refusal is authoritative only when no HTTP, body, or diagnostic evidence contradicts it. */
export const classifyModelRefusal = (turn: FailedTurn | undefined): ModelRefusalClassification | undefined => {
  if (turn?.stopReason !== "error" || turn.rawStopReason !== "refusal") return undefined;
  const message = typeof turn.errorMessage === "string" ? turn.errorMessage : "";
  if (statusOf(message) !== undefined || bodyOf(message) !== undefined) return undefined;
  if (Array.isArray(turn.diagnostics) && turn.diagnostics.length > 0) return undefined;
  return { kind: "model-refusal" };
};

const isRecordedModelRefusalDiagnostic = (diagnostic: unknown): boolean => {
  if (!diagnostic || typeof diagnostic !== "object") return false;
  const recorded = diagnostic as { type?: unknown; details?: unknown };
  return recorded.type === "fabric_model_refusal" && !!recorded.details && typeof recorded.details === "object" &&
    (recorded.details as { rawStopReason?: unknown }).rawStopReason === "refusal";
};

/** Fabric appends this marker only after classification, so later lifecycle hooks can retain that decision. */
export const hasRecordedModelRefusal = (turn: FailedTurn | undefined): boolean => {
  if (!turn || !Array.isArray(turn.diagnostics) || !turn.diagnostics.some(isRecordedModelRefusalDiagnostic)) return false;
  return classifyModelRefusal({ ...turn, diagnostics: turn.diagnostics.filter(entry => !isRecordedModelRefusalDiagnostic(entry)) }) !== undefined;
};

// CLIProxyAPI's routing miss while it reloads after a restart (smarty-dev#1856): the whole reason is
// `unknown provider for model <model>` (Go: fmt.Errorf("unknown provider for model %s", model)).
const ROUTING_MISS = /^unknown provider for model(?: \S+)?$/i;

/** The text after a pi-ai status head: `400 x`, `400: x`, or `<provider> API error (400): x`. */
const reasonOf = (message: string): string =>
  message.replace(/^\s*(?:\d{3}(?::\s*|\s+)|[^(\n]*\(\d{3}\):\s*)/, "").trim();

/**
 * PR #841 review P1: only the gateway's own routing-miss 400 is retryable, never an error that merely
 * mentions it. Any other status, any error code, and any body type other than the gateway's own
 * invalid_request_error (auth, permission, not found...) win over the text, and the reason must be
 * exactly the routing message, not an invalid request that quotes it.
 */
const routingMiss = (status: number, body: ErrorBody | undefined, message: string): boolean => {
  if (status !== 400) return false;
  if (!body) return ROUTING_MISS.test(reasonOf(message));
  if (body.code !== undefined || (body.type !== undefined && body.type !== "invalid_request_error")) return false;
  return body.message !== undefined && ROUTING_MISS.test(body.message.trim());
};

/**
 * Classify a failed turn's assistant message; undefined when the turn did not fail. Non-retryable:
 * an HTTP 4xx other than 408, 429 and a throttling 409 (a 409 needs a non-retryable body type),
 * or the gateway's `compaction_affinity_missing`, except the gateway's exact 400 routing miss while
 * it restarts (see routingMiss). When only a sanitized status survives, keep Pi's retry decision
 * and server delay. 429, 5xx and connection failures are retryable but do not share
 * the same hold policy. Unknown failures are basis "default", which Main counts toward its
 * unclassified-failure alarm.
 */
export const classifyProviderError = (turn: FailedTurn | undefined): ProviderErrorClass | undefined => {
  if (turn?.stopReason !== "error") return undefined;
  if (classifyModelRefusal(turn)) return { retryable: false, short: "model refusal", basis: "diagnostic" };
  const recovery = turn.recovery as { retryable?: unknown } | undefined;
  if (recovery?.retryable === false) return { retryable: false, short: "non-retryable", basis: "diagnostic" };
  const message = typeof turn.errorMessage === "string" ? turn.errorMessage : "";
  // Node's timer range bounds a single scheduled hold, including an untrusted server delay.
  const retryAfterMs = Math.min(Number(SERVER_RETRY_DELAY.exec(message)?.[1] ?? 0) * 1_000, 2_147_483_647);
  const retryAfter = retryAfterMs > 0 ? { retryAfterMs } : {};
  const diagnostics = Array.isArray(turn.diagnostics) ? turn.diagnostics as Array<{ type?: unknown }> : [];
  // A provider plan/usage limit (Pi's provider_limit) is a 429 window even without an HTTP status.
  if (diagnostics.some(diagnostic => diagnostic?.type === "provider_limit")) {
    return { retryable: true, backoff: "rate-limit", ...retryAfter, short: "provider_limit", basis: "diagnostic" };
  }
  const http = statusOf(message);
  const status = http?.status;
  const body = bodyOf(message);
  const type = known(body?.type, KNOWN_TYPES) ?? known(body?.code, KNOWN_TYPES);
  const affinity = body?.code === AFFINITY || body?.type === AFFINITY || body?.message?.includes(AFFINITY) === true ||
    message.includes(AFFINITY);
  const code = affinity ? AFFINITY : known(body?.code, KNOWN_CODES);
  const verdict = (retryable: boolean, basis: ProviderErrorClass["basis"]): ProviderErrorClass => {
    const head = [status === undefined ? undefined : String(status), type].filter(Boolean).join(" ");
    const short = head && code ? `${head}: ${code}` : head || code || (basis === "default" ? "unclassified" : "unknown provider error");
    return { retryable, ...(status === undefined ? {} : { status }), ...(type ? { type } : {}), ...(code ? { code } : {}), short, basis };
  };
  const structuredAffinity = body?.code === AFFINITY || body?.type === AFFINITY;
  if (status !== undefined) {
    // Pi classified the original response before stripping the reason (including the
    // restart-time routing miss below). A bare label cannot contradict that evidence.
    const sanitized = http?.sanitized && body === undefined;
    if (status === 429 || (sanitized && retryAfterMs > 0)) {
      return { ...verdict(true, "status"), backoff: "rate-limit", ...retryAfter };
    }
    if (status === 408 || status >= 500 || (sanitized && recovery?.retryable === true)) {
      return { ...verdict(true, "status"), ...retryAfter };
    }
    if (structuredAffinity) return verdict(false, "body");
    const bodyType = body?.type ?? body?.code;
    if (status === 409) return bodyType !== undefined && NON_RETRYABLE_TYPES.has(bodyType) ? verdict(false, "body") : verdict(true, "status");
    if (bodyType !== undefined && RETRYABLE_TYPES.has(bodyType)) return verdict(true, "body");
    // ponytail: CLIProxyAPI answers 400 "unknown provider for model" while it reloads after a
    // restart (smarty-dev#1856); Pi retries it too. A real unknown model then keeps backing off.
    if (routingMiss(status, body, message)) return verdict(true, body ? "body" : "text");
    return verdict(false, bodyType === undefined ? "status" : "body");
  }
  if (structuredAffinity) return verdict(false, "body");
  // With no HTTP status, still respect an explicit provider delay or a structured throttle.
  if (retryAfterMs || type === "rate_limit_error" || type === "rate_limit_exceeded") {
    return { ...verdict(true, type ? "body" : "text"), backoff: "rate-limit", ...retryAfter };
  }
  if (body === undefined && message.includes(AFFINITY)) return verdict(false, "text");
  // HTTP errors and bodies can quote these strings; only a bare transport error gets the cap.
  if (body === undefined && CONNECTION_ERROR.test(message.trim())) {
    return { retryable: true, backoff: "connection", short: "connection error", basis: "text" };
  }
  // Unknown failures still back off and count toward the existing provider-dead alarm.
  return verdict(true, "default");
};
