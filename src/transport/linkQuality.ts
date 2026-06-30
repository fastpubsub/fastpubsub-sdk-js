/**
 * WebSocket link quality from PING/PONG (client-side only).
 */
export interface LinkQualitySnapshot {
  readonly lastRttMs: number | undefined;
  readonly medianRttMs: number | undefined;
}

interface Sample {
  readonly atMs: number;
  readonly rttMs: number;
}

/**
 * Ring buffer of RTT samples; one in-flight PING at a time.
 */
export class LinkQuality {
  private readonly samples: Sample[] = [];
  private pendingSentAtMs: number | undefined;
  private readonly maxSamples: number;

  constructor(maxSamples = 120) {
    this.maxSamples = Math.max(8, maxSamples);
  }

  /**
   * Starts a ping. Returns false if the previous ping is still pending.
   */
  beginPing(nowMs = Date.now()): boolean {
    if (this.pendingSentAtMs !== undefined) {
      return false;
    }
    this.pendingSentAtMs = nowMs;
    return true;
  }

  /**
   * Finishes a ping on PONG.
   */
  recordPong(nowMs = Date.now()): number | undefined {
    if (this.pendingSentAtMs === undefined) {
      return undefined;
    }
    const rttMs = Math.max(0, nowMs - this.pendingSentAtMs);
    this.pendingSentAtMs = undefined;
    this.pushSample(nowMs, rttMs);
    return rttMs;
  }

  /**
   * Clears a stuck pending ping.
   */
  expirePending(timeoutMs: number, nowMs = Date.now()): void {
    if (this.pendingSentAtMs === undefined) {
      return;
    }
    if (nowMs - this.pendingSentAtMs >= timeoutMs) {
      this.pendingSentAtMs = undefined;
    }
  }

  private pushSample(atMs: number, rttMs: number): void {
    if (this.samples.length >= this.maxSamples) {
      this.samples.shift();
    }
    this.samples.push({ atMs, rttMs });
  }

  lastRttMs(): number | undefined {
    const last = this.samples[this.samples.length - 1];
    return last?.rttMs;
  }

  medianRttMs(windowSec = 30, nowMs = Date.now()): number | undefined {
    const cutoff = nowMs - windowSec * 1000;
    const values = this.samples.filter((s) => s.atMs >= cutoff).map((s) => s.rttMs);
    if (values.length === 0) {
      return undefined;
    }
    values.sort((a, b) => a - b);
    const mid = Math.floor(values.length / 2);
    if (values.length % 2 === 1) {
      return values[mid];
    }
    return Math.floor((values[mid - 1]! + values[mid]!) / 2);
  }

  snapshot(windowSec = 30): LinkQualitySnapshot {
    return {
      lastRttMs: this.lastRttMs(),
      medianRttMs: this.medianRttMs(windowSec)
    };
  }
}
