import type { Filter, FilterInboundResult, FilterSendMessage, FilterTimerContext, RouteContext } from "./core.js";

const MICROS_PER_SEC = 1_000_000;

interface QueuedMessage {
  tenant: string;
  channel: string;
  payload: Uint8Array;
  queuedAt: number;
}

interface BandwidthState {
  queue: QueuedMessage[];
  queuedBytes: number;
  availableTokens: number;
  lastRefill: number;
}

/**
 * Limits shared outbound traffic for one channel prefix.
 *
 * One filter instance has one FIFO queue and one token bucket.
 * All channels under the selected prefix share one limit.
 *
 * @example
 * ```ts
 * const filter = BandwidthLimiterFilter.withMaxBurst(
 *   500_000,
 *   100_000,
 *   500,
 *   256,
 *   2 * 1024 * 1024
 * );
 *
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "video.", filter)
 *   .build();
 * ```
 */
export class BandwidthLimiterFilter implements Filter {
  private readonly state: BandwidthState;

  constructor(
    readonly bandwidthBytesPerSec = 64 * 1024,
    readonly maxQueueDelayMs = 500,
    readonly maxQueueMessages = 1024,
    readonly maxQueueBytes = 8 * 1024 * 1024,
    readonly maxBurstBytes = bandwidthBytesPerSec
  ) {
    this.state = {
      queue: [],
      queuedBytes: 0,
      availableTokens: maxBurstBytes,
      lastRefill: nowMs()
    };
  }

  /**
   * Creates a filter with queue delay in milliseconds.
   */
  static fromMillis(
    bandwidthBytesPerSec: number,
    maxQueueDelayMs: number,
    maxQueueMessages: number,
    maxQueueBytes: number
  ): BandwidthLimiterFilter {
    return new BandwidthLimiterFilter(bandwidthBytesPerSec, maxQueueDelayMs, maxQueueMessages, maxQueueBytes);
  }

  /**
   * Creates a filter with an explicit burst size.
   *
   * A larger burst allows short traffic spikes after idle time.
   */
  static withMaxBurst(
    bandwidthBytesPerSec: number,
    maxBurstBytes: number,
    maxQueueDelayMs: number,
    maxQueueMessages: number,
    maxQueueBytes: number
  ): BandwidthLimiterFilter {
    return new BandwidthLimiterFilter(
      bandwidthBytesPerSec,
      maxQueueDelayMs,
      maxQueueMessages,
      maxQueueBytes,
      maxBurstBytes
    );
  }

  outbound(ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    const now = nowMs();
    this.refill(now);
    this.dropExpired(now);
    if (!this.canEnqueue(payload.length)) {
      return [];
    }
    this.enqueue({ tenant: ctx.tenant, channel: ctx.channel, payload, queuedAt: now });
    return this.drainForCurrentChannel(ctx.tenant, ctx.channel);
  }

  inbound(_ctx: RouteContext, payload: Uint8Array): FilterInboundResult {
    return { payloads: [payload], messages: [] };
  }

  onTimer(_ctx: FilterTimerContext): FilterSendMessage[] {
    const now = nowMs();
    this.refill(now);
    this.dropExpired(now);
    return this.drainForTimer();
  }

  private refill(now: number): void {
    const elapsedMicros = Math.max(0, Math.floor((now - this.state.lastRefill) * 1000));
    this.state.lastRefill = now;
    const whole = Math.floor(elapsedMicros / MICROS_PER_SEC) * this.bandwidthBytesPerSec;
    const restMicros = elapsedMicros % MICROS_PER_SEC;
    const bytesPerMicro = Math.floor(this.bandwidthBytesPerSec / MICROS_PER_SEC);
    const remainder = this.bandwidthBytesPerSec % MICROS_PER_SEC;
    const sub = bytesPerMicro * restMicros + Math.floor((remainder * restMicros) / MICROS_PER_SEC);
    this.state.availableTokens = Math.min(this.maxBurstBytes, this.state.availableTokens + whole + sub);
  }

  private dropExpired(now: number): void {
    const kept: QueuedMessage[] = [];
    let bytes = 0;
    for (const message of this.state.queue) {
      if (now - message.queuedAt >= this.maxQueueDelayMs) {
        continue;
      }
      kept.push(message);
      bytes += message.payload.length;
    }
    this.state.queue = kept;
    this.state.queuedBytes = bytes;
  }

  private canEnqueue(payloadLen: number): boolean {
    return (
      this.state.queue.length < this.maxQueueMessages &&
      this.state.queuedBytes + payloadLen <= this.maxQueueBytes
    );
  }

  private enqueue(message: QueuedMessage): void {
    this.state.queue.push(message);
    this.state.queuedBytes += message.payload.length;
  }

  private popFront(): QueuedMessage | undefined {
    const message = this.state.queue.shift();
    if (message) {
      this.state.queuedBytes -= message.payload.length;
    }
    return message;
  }

  private canSend(payloadLen: number): boolean {
    if (payloadLen === 0) {
      return true;
    }
    return (
      this.state.availableTokens >= payloadLen ||
      (this.maxBurstBytes > 0 && payloadLen > this.maxBurstBytes && this.state.availableTokens >= this.maxBurstBytes)
    );
  }

  private spend(payloadLen: number): void {
    this.state.availableTokens -= payloadLen;
  }

  private drainForCurrentChannel(tenant: string, channel: string): Uint8Array[] {
    const payloads: Uint8Array[] = [];
    while (true) {
      const message = this.state.queue[0];
      if (!message || message.tenant !== tenant || message.channel !== channel || !this.canSend(message.payload.length)) {
        break;
      }
      const sent = this.popFront();
      if (!sent) {
        break;
      }
      this.spend(sent.payload.length);
      payloads.push(sent.payload);
    }
    return payloads;
  }

  private drainForTimer(): FilterSendMessage[] {
    const messages: FilterSendMessage[] = [];
    while (true) {
      const message = this.state.queue[0];
      if (!message || !this.canSend(message.payload.length)) {
        break;
      }
      const sent = this.popFront();
      if (!sent) {
        break;
      }
      this.spend(sent.payload.length);
      messages.push(sent);
    }
    return messages;
  }
}

function nowMs(): number {
  return typeof performance !== "undefined" ? performance.now() : Date.now();
}
