import { readU32, utf8Encode, writeU32 } from "../bytes.js";
import { FilterError } from "../errors.js";
import { MetaWriter, META_RECORD_CHANNEL_BATCH } from "../metadata.js";
import type { Filter, FilterInboundResult, FilterSendMessage, FilterTimerContext, RouteContext } from "./core.js";

export const CHANNEL_BATCH_DEFAULT_MAX_BYTES = 1024;

const BATCH_MAGIC = utf8Encode("FPSBATCH1");
const U32_BYTES = 4;

interface BatchEntry {
  createdAt: number;
  encodedLen: number;
  payloads: Uint8Array[];
}

/**
 * Groups small messages from one channel into one batch payload.
 *
 * This helps when an app often sends many small messages to the same
 * `tenant + channel`.
 *
 * The SDK timer sends the buffered batch when the size limit is not reached.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .filterTimerMode("sdkDefault100Hz")
 *   .addFilter("tenant_1", "metrics.", ChannelBatchFilter.withMaxBytes(10, 1024))
 *   .build();
 * ```
 */
export class ChannelBatchFilter implements Filter {
  private readonly entries = new Map<string, BatchEntry>();

  constructor(readonly flushIntervalMs = 10, readonly maxBytes = CHANNEL_BATCH_DEFAULT_MAX_BYTES) {}

  /**
   * Creates a batch filter with a flush interval in milliseconds.
   */
  static fromMillis(flushIntervalMs: number): ChannelBatchFilter {
    return new ChannelBatchFilter(flushIntervalMs);
  }

  /**
   * Creates a batch filter with a flush interval and size limit.
   *
   * `maxBytes` includes the batch header and per-message length fields.
   */
  static withMaxBytes(flushIntervalMs: number, maxBytes: number): ChannelBatchFilter {
    return new ChannelBatchFilter(flushIntervalMs, maxBytes);
  }

  outbound(ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    const key = routeKey(ctx);
    const now = Date.now();
    const existing = this.entries.get(key);
    const itemLen = payloadItemLen(payload);

    if (existing) {
      if (existing.encodedLen + itemLen <= this.maxBytes) {
        existing.payloads.push(payload);
        existing.encodedLen += itemLen;
        if (existing.encodedLen >= this.maxBytes) {
          this.entries.delete(key);
          return [encodeBatch(existing.payloads)];
        }
        return [];
      }

      this.entries.delete(key);
      const batches = [encodeBatch(existing.payloads)];
      const next = newEntry(now);
      next.payloads.push(payload);
      next.encodedLen += itemLen;
      if (next.encodedLen < this.maxBytes) {
        this.entries.set(key, next);
      } else {
        batches.push(encodeBatch(next.payloads));
      }
      return batches;
    }

    const entry = newEntry(now);
    entry.payloads.push(payload);
    entry.encodedLen += itemLen;
    if (entry.encodedLen < this.maxBytes) {
      this.entries.set(key, entry);
      return [];
    }
    return [encodeBatch(entry.payloads)];
  }

  inbound(_ctx: RouteContext, payload: Uint8Array, meta: MetaWriter): FilterInboundResult {
    const payloads = decodeBatch(payload);
    const count = new Uint8Array(2);
    count[0] = (payloads.length >>> 8) & 0xff;
    count[1] = payloads.length & 0xff;
    meta.pushRecord(META_RECORD_CHANNEL_BATCH, count);
    return { payloads, messages: [] };
  }

  onTimer(_ctx: FilterTimerContext): FilterSendMessage[] {
    const now = Date.now();
    const messages: FilterSendMessage[] = [];
    for (const [key, entry] of Array.from(this.entries)) {
      if (now - entry.createdAt < this.flushIntervalMs) {
        continue;
      }
      this.entries.delete(key);
      const { tenant, channel } = splitRouteKey(key);
      messages.push({ tenant, channel, payload: encodeBatch(entry.payloads) });
    }
    return messages;
  }
}

export function encodeBatch(payloads: readonly Uint8Array[]): Uint8Array {
  let size = BATCH_MAGIC.length + U32_BYTES;
  for (const payload of payloads) {
    size += U32_BYTES + payload.length;
  }
  const out = new Uint8Array(size);
  let offset = 0;
  out.set(BATCH_MAGIC, offset);
  offset += BATCH_MAGIC.length;
  writeU32(out, offset, payloads.length);
  offset += U32_BYTES;
  for (const payload of payloads) {
    writeU32(out, offset, payload.length);
    offset += U32_BYTES;
    out.set(payload, offset);
    offset += payload.length;
  }
  return out;
}

export function decodeBatch(payload: Uint8Array): Uint8Array[] {
  if (payload.length < BATCH_MAGIC.length + U32_BYTES) {
    throw new FilterError("batch_decode_failed", "channel batch is too short");
  }
  for (let i = 0; i < BATCH_MAGIC.length; i += 1) {
    if (payload[i] !== BATCH_MAGIC[i]) {
      throw new FilterError("batch_decode_failed", "channel batch has bad magic");
    }
  }
  let offset = BATCH_MAGIC.length;
  const count = readU32(payload, offset);
  offset += U32_BYTES;
  const payloads: Uint8Array[] = [];
  for (let i = 0; i < count; i += 1) {
    const len = readU32(payload, offset);
    offset += U32_BYTES;
    const end = offset + len;
    if (end > payload.length) {
      throw new FilterError("batch_decode_failed", "channel batch message is truncated");
    }
    payloads.push(payload.slice(offset, end));
    offset = end;
  }
  if (offset !== payload.length) {
    throw new FilterError("batch_decode_failed", "channel batch has extra bytes");
  }
  return payloads;
}

function newEntry(now: number): BatchEntry {
  return { createdAt: now, encodedLen: BATCH_MAGIC.length + U32_BYTES, payloads: [] };
}

function payloadItemLen(payload: Uint8Array): number {
  return U32_BYTES + payload.length;
}

function routeKey(ctx: RouteContext): string {
  return `${ctx.tenant}:${ctx.channel}`;
}

function splitRouteKey(key: string): { tenant: string; channel: string } {
  const colon = key.indexOf(":");
  return { tenant: key.slice(0, colon), channel: key.slice(colon + 1) };
}
