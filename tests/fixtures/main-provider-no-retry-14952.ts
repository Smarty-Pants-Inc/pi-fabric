import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

/** Inject Pi's explicit no-retry decision after a synthetic transient error on the real RPC path. */
export default function (pi: ExtensionAPI): void {
  pi.on("message_end", event => {
    const message = event.message;
    // Pi isolates handler snapshots and redacts the provider body. Use its
    // replacement API and recognize the status-only form of this fixture.
    if (message.role === "assistant" && message.stopReason === "error" &&
      (message.errorMessage?.includes("PI_NO_RETRY_14952") || message.errorMessage === "Anthropic API error (503)")) {
      const replacement = { ...message, recovery: { retryable: false } };
      return { message: replacement };
    }
  });
}
