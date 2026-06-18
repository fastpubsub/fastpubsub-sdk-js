import type { Filter, FilterSendMessage, FilterTimerContext, RouteContext } from "./core.js";

export type SendRateLimit = SendRateFilter;

interface SendRateEntry {
  pending?: FilterSendMessage;
  lastSent?: number;
}

/**
 * Limits the send rate and keeps only the latest payload.
 *
 * The first payload is sent at once. If new payloads arrive too often,
 * the filter keeps only the newest one and sends it on the next timer tick.
 *
 * This is useful for player position, mouse cursor data, and other values
 * where old state is no longer important.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .filterTimerMode("lowLatency200Hz")
 *   .addFilter("tenant_1", "player.position.", SendRateFilter.fromMillis(33))
 *   .build();
 * ```
 */
export class SendRateFilter implements Filter {
  private readonly entries = new Map<string, SendRateEntry>();

  constructor(readonly minIntervalMs: number = 10) {}

  /**
   * Creates a filter with a minimum interval between sends.
   */
  static fromMillis(minIntervalMs: number): SendRateFilter {
    return new SendRateFilter(minIntervalMs);
  }

  outbound(ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    const now = Date.now();
    const key = routeKey(ctx);
    const entry = this.entries.get(key) ?? {};
    this.entries.set(key, entry);

    if (canSendNow(entry.lastSent, now, this.minIntervalMs)) {
      entry.lastSent = now;
      delete entry.pending;
      return [payload];
    }

    entry.pending = { tenant: ctx.tenant, channel: ctx.channel, payload };
    return [];
  }

  onTimer(_ctx: FilterTimerContext): FilterSendMessage[] {
    const now = Date.now();
    const messages: FilterSendMessage[] = [];
    for (const entry of this.entries.values()) {
      if (!entry.pending || !canSendNow(entry.lastSent, now, this.minIntervalMs)) {
        continue;
      }
      messages.push(entry.pending);
      delete entry.pending;
      entry.lastSent = now;
    }
    return messages;
  }
}

function canSendNow(lastSent: number | undefined, now: number, minIntervalMs: number): boolean {
  return lastSent === undefined || now - lastSent >= minIntervalMs;
}

function routeKey(ctx: RouteContext): string {
  return `${ctx.tenant}:${ctx.channel}`;
}
