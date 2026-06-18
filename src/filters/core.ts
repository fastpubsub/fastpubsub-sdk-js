import { MetaWriter } from "../metadata.js";

/**
 * Filter direction.
 *
 * `outbound` means the message goes from the client to the network.
 * `inbound` means the message came from the network to a local subscriber.
 */
export type FilterDirection = "outbound" | "inbound";

/**
 * Background filter timer rate.
 *
 * The timer is used by filters that keep messages and send them later.
 * For example, `SendRateFilter`, `ChannelBatchFilter`, and `BandwidthLimiterFilter`.
 */
export type FilterTimerMode =
  | "ultraLowLatency1000Hz"
  | "highFrequency500Hz"
  | "lowLatency200Hz"
  | "sdkDefault100Hz"
  | "economy20Hz"
  | "slow10Hz";

export const defaultFilterTimerMode: FilterTimerMode = "sdkDefault100Hz";

/**
 * Route for one message.
 */
export interface RouteContext {
  readonly tenant: string;
  readonly channel: string;
  readonly emitFilterNotice?: (notice: FilterNotice) => void;
}

/**
 * Data for one filter timer tick.
 */
export interface FilterTimerContext {
  readonly mode: FilterTimerMode;
  readonly intervalMs: number;
}

/**
 * Message that a filter wants to send by itself.
 *
 * Timers and service replies from filters use this type.
 */
export interface FilterSendMessage {
  readonly tenant: string;
  readonly channel: string;
  readonly payload: Uint8Array;
}

/**
 * Filter notice level from a filter.
 */
export type FilterNoticeLevel = "info" | "warning";

/**
 * Filter notice from a filter.
 */
export interface FilterNotice {
  readonly level: FilterNoticeLevel;
  readonly message: string;
}

/**
 * Result from one inbound filter.
 *
 * A filter can return several payloads or service messages to send.
 */
export interface FilterInboundResult {
  readonly payloads: Uint8Array[];
  readonly messages: FilterSendMessage[];
}

/**
 * Common filter contract.
 *
 * Outbound filters run in reverse registration order.
 * Inbound filters run in normal registration order.
 *
 * @example
 * ```ts
 * import { type Filter, type RouteContext } from "@fastpubsub-sdk/client";
 *
 * class AddByteFilter implements Filter {
 *   outbound(_ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
 *     return [new Uint8Array([...payload, 1])];
 *   }
 * }
 * ```
 */
export interface Filter {
  outbound?(ctx: RouteContext, payload: Uint8Array, meta: MetaWriter): Promise<Uint8Array[]> | Uint8Array[];
  inbound?(ctx: RouteContext, payload: Uint8Array, meta: MetaWriter): Promise<FilterInboundResult> | FilterInboundResult;
  onTimer?(ctx: FilterTimerContext): Promise<FilterSendMessage[]> | FilterSendMessage[];
}

/**
 * Registration for one filter on an exact tenant and channel prefix.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "public.", new DummyFilter())
 *   .build();
 * ```
 */
export class FilterRegistration {
  readonly tenant: string;
  readonly prefix: string;
  readonly filter: Filter;

  constructor(tenant: string, prefix: string, filter: Filter) {
    this.tenant = tenant;
    this.prefix = prefix;
    this.filter = filter;
  }

  /**
   * Checks if this filter must run for this message.
   */
  matches(ctx: RouteContext): boolean {
    return ctx.tenant === this.tenant && ctx.channel.startsWith(this.prefix);
  }
}

/**
 * Creates timer data from a timer mode.
 */
export function filterTimerContext(mode: FilterTimerMode): FilterTimerContext {
  return {
    mode,
    intervalMs: filterTimerIntervalMs(mode)
  };
}

/**
 * Returns the timer interval in milliseconds.
 */
export function filterTimerIntervalMs(mode: FilterTimerMode): number {
  switch (mode) {
    case "ultraLowLatency1000Hz":
      return 1;
    case "highFrequency500Hz":
      return 2;
    case "lowLatency200Hz":
      return 5;
    case "economy20Hz":
      return 50;
    case "slow10Hz":
      return 100;
    case "sdkDefault100Hz":
    default:
      return 10;
  }
}

/**
 * Runs outbound filters.
 *
 * This matches the Rust SDK order: filters run in reverse registration order.
 */
export async function applyOutboundFilters(
  filters: readonly FilterRegistration[],
  ctx: RouteContext,
  payload: Uint8Array,
  meta: MetaWriter
): Promise<Uint8Array[]> {
  return applyOutboundFiltersUntil(filters, filters.length, ctx, payload, meta);
}

/**
 * Runs outbound filters before the selected index.
 *
 * Timer messages use this path. The filter that created the message
 * must not process its own output again.
 */
export async function applyOutboundFiltersUntil(
  filters: readonly FilterRegistration[],
  endIndex: number,
  ctx: RouteContext,
  payload: Uint8Array,
  meta: MetaWriter
): Promise<Uint8Array[]> {
  let payloads = [payload];
  const end = Math.min(Math.max(0, endIndex), filters.length);
  for (let i = end - 1; i >= 0; i -= 1) {
    const registration = filters[i];
    if (!registration?.matches(ctx)) {
      continue;
    }
    const next: Uint8Array[] = [];
    for (const item of payloads) {
      if (registration.filter.outbound) {
        const filtered = await registration.filter.outbound(ctx, item, meta);
        next.push(...filtered);
      } else {
        next.push(item);
      }
    }
    payloads = next;
  }
  return payloads;
}

/**
 * Runs inbound filters.
 *
 * This matches the Rust SDK order: filters run in registration order.
 */
export async function applyInboundFilters(
  filters: readonly FilterRegistration[],
  ctx: RouteContext,
  payload: Uint8Array,
  meta: MetaWriter
): Promise<{ payloads: Uint8Array[]; messages: FilterSendMessage[] }> {
  let payloads = [payload];
  const messages: FilterSendMessage[] = [];
  for (const registration of filters) {
    if (!registration.matches(ctx)) {
      continue;
    }
    const next: Uint8Array[] = [];
    for (const item of payloads) {
      if (registration.filter.inbound) {
        const result = await registration.filter.inbound(ctx, item, meta);
        next.push(...result.payloads);
        messages.push(...result.messages);
      } else {
        next.push(item);
      }
    }
    payloads = next;
  }
  return { payloads, messages };
}

export function singleInbound(payload: Uint8Array): FilterInboundResult {
  return { payloads: [payload], messages: [] };
}
