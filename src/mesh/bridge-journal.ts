export const BRIDGE_JOURNAL_REPEAT_MS = 10 * 60_000;

/** A warning episode: preserve the first line and tally repeats during and after the episode. */
export class BridgeRepeatWarning {
  #episode: { key: string; summary: string; reportedAt: number; repeats: number; total: number } | undefined;

  constructor(readonly log: (line: string) => void, readonly clock: () => number) {}

  /** Supply a stable key when the summary contains detail that can change during an episode. */
  note(summary: string, { key = summary, firstLine = summary }: { key?: string; firstLine?: string } = {}): void {
    const now = this.clock();
    const episode = this.#episode;
    if (!episode || episode.key !== key) {
      this.end();
      this.#episode = { key, summary, reportedAt: now, repeats: 0, total: 1 };
      this.#emit(firstLine);
    } else {
      episode.summary = summary;
      episode.total++;
      episode.repeats++;
      if (now - episode.reportedAt >= BRIDGE_JOURNAL_REPEAT_MS) {
        const repeats = episode.repeats;
        episode.reportedAt = now;
        episode.repeats = 0;
        this.#emit(`${summary}; repeated ${repeats} times since last report`);
      }
    }
  }

  end(reason?: "shutdown" | "unsubscribe"): void {
    const episode = this.#episode;
    if (!episode) return;
    this.#episode = undefined;
    if (episode.total <= 1) return;
    this.#emit(`${episode.summary}; ended after ${episode.total} occurrences (${episode.repeats} since last report)` +
      (reason ? `; ${reason}` : ""));
  }

  #emit(line: string): void {
    try { this.log(line); } catch { /* Observational only. */ }
  }
}

/** Call only for telemetry. Alarm and lifecycle lines never pass through this gate. */
export class BridgeTelemetryGate {
  #previous: { signature: string; at: number } | undefined;

  due(signature: string, now: number): boolean {
    if (this.#previous?.signature === signature && now - this.#previous.at < BRIDGE_JOURNAL_REPEAT_MS) return false;
    this.#previous = { signature, at: now };
    return true;
  }

  idle(): void { this.#previous = undefined; }
}
