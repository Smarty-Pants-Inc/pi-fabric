/** A saturated warning list cannot prove that no earlier permanent cause was evicted. */
export const WARNING_RETENTION_CAP = 20;

/** Same regex family as Pi 0.87's pi-ai/utils/retry, without importing provider
 * engines into the standalone worker. Authentication, policy, account limits, and context errors are terminal. */
const nonRetryable = /GoUsageLimitError|FreeUsageLimitError|Monthly usage limit reached|available balance|insufficient_quota|out of budget|quota|billing|maximum context length|context.{0,20}(?:overflow|exceeded|too long)|too many tokens|prompt is too long|\b(?:auth(?:entication|orization)?(?:[-_\s]?(?:error|failure|failed|denied|refused))?|unauthorized|unauthenticated)\b|security.{0,20}policy|policy.{0,40}(?:refus|deni|block|reject)|permission|access.{0,20}(?:deni|forbidden|refus)|forbidden|400\b|401\b|403\b/i;
const retryable = /overloaded|currently experiencing high demand|rate.?limit|too many requests|service.?unavailable|server.?error|internal.?error|provider.?returned.?error|exceeded request buffer limit while retrying upstream|network.?error|connection.?error|connection.?refused|connection.?lost|other side closed|fetch failed|getaddrinfo|ENOTFOUND|EAI_AGAIN|upstream.?connect|reset before headers|socket hang up|socket connection was closed|timed? out|timeout|terminated|websocket.?closed|websocket.?error|ended without|stream ended before message_stop|stream ended before a terminal response event|http2 request did not get a response|retry delay|you can retry your request|try your request again|please retry your request|ResourceExhausted/i;
// Pi's SDKs render a status at the head (`503 …`, `<provider> API error (503): …`,
// `Provider request failed (503)`) or label it explicitly. A bare number isn't a status.
const retryableStatusHead = /^(?:(?:429|5\d\d)(?=[\s:]|$)|(?:[^\r\n(]* )?API error \((?:429|5\d\d)\):|Provider request failed \((?:429|5\d\d)\)(?=[\s:]|$))/i;
const retryableStatusField = /(?:^|[\s{,])(?:HTTP(?:\/\d+(?:\.\d+)?)?\s+|["']?status(?:Code)?["']?(?:\s*[:=]\s*|\s+))["']?(?:429|5\d\d)(?=[\s"',;})\]]|:(?:\s|$)|$)/i;

/** Only call with evidence from a failed provider turn or native retry, never subprocess stderr. */
export const retryableProviderError = (error: string): boolean => !nonRetryable.test(error) &&
  (retryableStatusHead.test(error.trimStart()) || retryableStatusField.test(error) || retryable.test(error) || interruptedModelStreamError(error));

/** Narrow terminal-report recovery: not provider, auth, permission, security-policy, or quota failures. */
export const interruptedModelStreamError = (error: string): boolean => !nonRetryable.test(error) &&
  /premature(?:ly)? clos(?:e|ed)|stream[^\n]*(?:disconnect|clos(?:e|ed)|ended before|ended without)|server_is_overloaded|other side closed|socket hang up|socket connection was closed/i.test(error);
