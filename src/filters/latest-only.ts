import { readU64, utf8Encode, writeU64 } from "../bytes.js";
import { FilterError } from "../errors.js";
import type { Filter, FilterInboundResult, FilterSendMessage, FilterTimerContext, RouteContext } from "./core.js";

export const LATEST_ONLY_DEFAULT_RESET_TIMEOUT_MS = 60_000;

const LATEST_ONLY_MAGIC = utf8Encode("FPSLATE1");
const U64_BYTES = 8;
const HEADER_BYTES = 24;
const U64_MAX = (1n << 64n) - 1n;

/**
 * Policy for an inbound message without a valid prefix.
 */
export enum InvalidPrefixPolicy {
  Drop = "drop",
  PassThrough = "passThrough",
  ErrorEventAndDrop = "errorEventAndDrop"
}

interface OutboundCounter {
  clientId: bigint;
  counter: bigint;
  lastSeen: number;
}

interface InboundCounter {
  lastCounter: bigint;
  lastSeen: number;
}

interface DecodedLatestOnly {
  clientId: bigint;
  counter: bigint;
  payload: Uint8Array;
}

/**
 * Filter that passes only the latest message from each client.
 *
 * Outbound messages get a prefix with a random `clientId`, a route counter,
 * and the original payload. The counter is stored separately for each
 * `tenant + channel` pair.
 *
 * Inbound messages pass only when their counter is greater than the last
 * accepted counter for `tenant + channel + clientId`.
 * If a message is stale, the filter emits a warning and does not pass the
 * payload further.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "player.position.", LatestOnlyFilter.fromMillis(10_000))
 *   .build();
 * ```
 */
export class LatestOnlyFilter implements Filter {
  private readonly outboundCounters = new Map<string, OutboundCounter>();
  private readonly inboundCounters = new Map<string, InboundCounter>();

  constructor(
    readonly resetTimeoutMs = LATEST_ONLY_DEFAULT_RESET_TIMEOUT_MS,
    readonly invalidPrefixPolicy = InvalidPrefixPolicy.PassThrough
  ) {}

  /**
   * Creates a filter with a counter reset timeout in milliseconds.
   */
  static fromMillis(resetTimeoutMs: number): LatestOnlyFilter {
    return new LatestOnlyFilter(resetTimeoutMs);
  }

  /**
   * Returns a new filter with a different invalid-prefix policy.
   */
  withInvalidPrefixPolicy(policy: InvalidPrefixPolicy): LatestOnlyFilter {
    return new LatestOnlyFilter(this.resetTimeoutMs, policy);
  }

  /**
   * Adds a prefix with `clientId` and counter to the outbound payload.
   */
  outbound(ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    const now = Date.now();
    const key = routeKey(ctx);
    let entry = this.outboundCounters.get(key);
    if (!entry || now - entry.lastSeen >= this.resetTimeoutMs) {
      entry = { clientId: newClientId(), counter: 0n, lastSeen: now };
      this.outboundCounters.set(key, entry);
    }
    if (entry.counter === U64_MAX) {
      entry.clientId = newClientId();
      entry.counter = 0n;
    }

    entry.counter += 1n;
    entry.lastSeen = now;
    return [encodeLatestOnly(entry.clientId, entry.counter, payload)];
  }

  /**
   * Checks the inbound sequence number and passes only a new message.
   */
  inbound(ctx: RouteContext, payload: Uint8Array): FilterInboundResult {
    const decoded = decodeLatestOnly(payload);
    if (!decoded) {
      return this.handleInvalidPrefix(payload);
    }

    const now = Date.now();
    const key = inboundKey(ctx, decoded.clientId);
    let entry = this.inboundCounters.get(key);
    if (!entry || now - entry.lastSeen >= this.resetTimeoutMs) {
      entry = { lastCounter: 0n, lastSeen: now };
      this.inboundCounters.set(key, entry);
    }
    entry.lastSeen = now;

    if (decoded.counter <= entry.lastCounter) {
      ctx.emitFilterNotice?.({
        level: "warning",
        message: `latest only dropped stale message: tenant=${ctx.tenant}, channel=${ctx.channel}, clientId=${decoded.clientId.toString()}, counter=${decoded.counter.toString()}, lastCounter=${entry.lastCounter.toString()}`
      });
      return { payloads: [], messages: [] };
    }

    entry.lastCounter = decoded.counter;
    return { payloads: [decoded.payload], messages: [] };
  }

  /**
   * Removes outbound and inbound counters that have not been seen recently.
   */
  onTimer(_ctx: FilterTimerContext): FilterSendMessage[] {
    const now = Date.now();
    for (const [key, entry] of this.outboundCounters) {
      if (now - entry.lastSeen >= this.resetTimeoutMs) {
        this.outboundCounters.delete(key);
      }
    }
    for (const [key, entry] of this.inboundCounters) {
      if (now - entry.lastSeen >= this.resetTimeoutMs) {
        this.inboundCounters.delete(key);
      }
    }
    return [];
  }

  /**
   * Handles a message without a valid prefix.
   */
  private handleInvalidPrefix(payload: Uint8Array): FilterInboundResult {
    switch (this.invalidPrefixPolicy) {
      case InvalidPrefixPolicy.Drop:
        return { payloads: [], messages: [] };
      case InvalidPrefixPolicy.ErrorEventAndDrop:
        throw new FilterError("latest_only_invalid_prefix", "latest only prefix is missing or invalid");
      case InvalidPrefixPolicy.PassThrough:
      default:
        return { payloads: [payload], messages: [] };
    }
  }
}

/**
 * Encodes a payload with a LatestOnly prefix.
 */
function encodeLatestOnly(clientId: bigint, counter: bigint, payload: Uint8Array): Uint8Array {
  const out = new Uint8Array(HEADER_BYTES + payload.length);
  let offset = 0;
  out.set(LATEST_ONLY_MAGIC, offset);
  offset += LATEST_ONLY_MAGIC.length;
  writeU64(out, offset, clientId);
  offset += U64_BYTES;
  writeU64(out, offset, counter);
  offset += U64_BYTES;
  out.set(payload, offset);
  return out;
}

/**
 * Decodes a payload with a LatestOnly prefix.
 */
function decodeLatestOnly(payload: Uint8Array): DecodedLatestOnly | undefined {
  if (!startsWith(payload, LATEST_ONLY_MAGIC) || payload.length < HEADER_BYTES) {
    return undefined;
  }
  let offset = LATEST_ONLY_MAGIC.length;
  const clientId = readU64(payload, offset);
  offset += U64_BYTES;
  const counter = readU64(payload, offset);
  offset += U64_BYTES;
  return { clientId, counter, payload: payload.slice(offset) };
}

/**
 * Builds a route key.
 */
function routeKey(ctx: RouteContext): string {
  return `${ctx.tenant}:${ctx.channel}`;
}

/**
 * Builds an inbound counter key.
 */
function inboundKey(ctx: RouteContext, clientId: bigint): string {
  return `${ctx.tenant}:${ctx.channel}:${clientId.toString()}`;
}

/**
 * Generates a random client id.
 */
function newClientId(): bigint {
  const bytes = new Uint8Array(U64_BYTES);
  if (globalThis.crypto?.getRandomValues) {
    globalThis.crypto.getRandomValues(bytes);
  } else {
    for (let i = 0; i < bytes.length; i += 1) {
      bytes[i] = Math.floor(Math.random() * 256);
    }
  }
  return readU64(bytes, 0);
}

/**
 * Checks whether a byte array starts with the given prefix.
 */
function startsWith(payload: Uint8Array, prefix: Uint8Array): boolean {
  if (payload.length < prefix.length) {
    return false;
  }
  for (let i = 0; i < prefix.length; i += 1) {
    if (payload[i] !== prefix[i]) {
      return false;
    }
  }
  return true;
}
