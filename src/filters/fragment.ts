import { readU32, utf8Encode, writeU32 } from "../bytes.js";
import { FilterError } from "../errors.js";
import { META_RECORD_FRAGMENTATION, MetaWriter } from "../metadata.js";
import type { Filter, FilterInboundResult, FilterSendMessage, FilterTimerContext, RouteContext } from "./core.js";

export const FRAGMENT_DEFAULT_MAX_FRAGMENT_BYTES = 16 * 1024;
export const FRAGMENT_DEFAULT_THRESHOLD_BYTES = 16 * 1024;
export const FRAGMENT_DEFAULT_DEFRAG_TIMEOUT_MS = 60_000;
export const FRAGMENT_DEFAULT_REQUEST_INTERVAL_MS = 250;

const FRAGMENT_MAGIC = utf8Encode("FPSFRAG1");
const REQUEST_MAGIC = utf8Encode("FPSFREQ1");
const MESSAGE_ID_BYTES = 8;
const U32_BYTES = 4;
const CONTROL_MARK = "._contrl.";

interface OutboundMessage {
  createdAt: number;
  fragments: Uint8Array[];
}

interface InboundMessage {
  createdAt: number;
  originalLen: number;
  fragmentCount: number;
  fragments: Array<Uint8Array | undefined>;
  lastRequestAt?: number;
}

interface DecodedFragment {
  messageId: Uint8Array;
  originalLen: number;
  fragmentIndex: number;
  fragmentCount: number;
  chunk: Uint8Array;
}

/**
 * Splits a large payload into fragments and restores it on the receiver side.
 *
 * The subscription must cover the main channel and the service control channel.
 * The control channel looks like this: `files.photo._contrl.{message_id}`.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "files.", new FragmentFilter(64 * 1024, 16 * 1024))
 *   .build();
 *
 * const queue = await client.subscribe("tenant_1", "files.photo.#");
 * await client.publish("tenant_1", "files.photo", new Uint8Array(200_000));
 * ```
 */
export class FragmentFilter implements Filter {
  private readonly outboundCache = new Map<string, OutboundMessage>();
  private readonly inboundCache = new Map<string, InboundMessage>();
  private readonly completed = new Map<string, number>();

  constructor(
    readonly fragmentThresholdBytes = FRAGMENT_DEFAULT_THRESHOLD_BYTES,
    readonly maxFragmentBytes = FRAGMENT_DEFAULT_MAX_FRAGMENT_BYTES,
    readonly requestIntervalMs = FRAGMENT_DEFAULT_REQUEST_INTERVAL_MS,
    readonly defragTimeoutMs = FRAGMENT_DEFAULT_DEFRAG_TIMEOUT_MS
  ) {}

  outbound(ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    if (isControlChannel(ctx.channel) || payload.length < this.fragmentThresholdBytes) {
      return [payload];
    }
    const maxChunk = maxChunkLen(this.maxFragmentBytes);
    const fragmentCount = Math.ceil(payload.length / maxChunk);
    if (fragmentCount > 0xffffffff) {
      throw new FilterError("fragment_encode_failed", "too many fragments");
    }
    const messageId = makeMessageId();
    const fragments: Uint8Array[] = [];
    for (let index = 0; index < fragmentCount; index += 1) {
      const start = index * maxChunk;
      const chunk = payload.slice(start, Math.min(payload.length, start + maxChunk));
      fragments.push(encodeFragment(messageId, payload.length, index, fragmentCount, chunk));
    }
    this.outboundCache.set(cacheKey(ctx.tenant, ctx.channel, messageId), {
      createdAt: Date.now(),
      fragments: fragments.slice()
    });
    return fragments;
  }

  inbound(ctx: RouteContext, payload: Uint8Array, meta: MetaWriter): FilterInboundResult {
    const control = parseControlChannel(ctx.channel);
    if (control) {
      return this.handleRequest(ctx.tenant, control.baseChannel, control.messageId, payload);
    }

    const fragment = decodeFragment(payload);
    if (!fragment) {
      return { payloads: [payload], messages: [] };
    }

    const key = cacheKey(ctx.tenant, ctx.channel, fragment.messageId);
    if (this.completed.has(key)) {
      return { payloads: [], messages: [] };
    }
    let entry = this.inboundCache.get(key);
    if (!entry) {
      entry = newInboundMessage(fragment.originalLen, fragment.fragmentCount);
      this.inboundCache.set(key, entry);
    }
    const completed = pushFragment(entry, fragment);
    if (!completed) {
      return { payloads: [], messages: [] };
    }

    this.inboundCache.delete(key);
    this.completed.set(key, Date.now() + this.defragTimeoutMs);
    const record = new Uint8Array(MESSAGE_ID_BYTES + U32_BYTES + U32_BYTES);
    record.set(fragment.messageId, 0);
    writeU32(record, MESSAGE_ID_BYTES, fragment.originalLen);
    writeU32(record, MESSAGE_ID_BYTES + U32_BYTES, fragment.fragmentCount);
    meta.pushRecord(META_RECORD_FRAGMENTATION, record);
    return { payloads: [completed], messages: [] };
  }

  onTimer(_ctx: FilterTimerContext): FilterSendMessage[] {
    const now = Date.now();
    for (const [key, entry] of Array.from(this.outboundCache)) {
      if (now - entry.createdAt >= this.defragTimeoutMs) {
        this.outboundCache.delete(key);
      }
    }
    for (const [key, expiresAt] of Array.from(this.completed)) {
      if (expiresAt <= now) {
        this.completed.delete(key);
      }
    }

    const messages: FilterSendMessage[] = [];
    for (const [key, entry] of this.inboundCache) {
      if (now - entry.createdAt >= this.defragTimeoutMs) {
        this.inboundCache.delete(key);
        throw new FilterError("fragment_decode_failed", `fragment defrag timeout: key=${key}`);
      }
      if (entry.lastRequestAt !== undefined && now - entry.lastRequestAt < this.requestIntervalMs) {
        continue;
      }
      const missing = missingIndexes(entry);
      if (missing.length === 0) {
        continue;
      }
      entry.lastRequestAt = now;
      const { tenant, channel, messageId } = parseCacheKey(key);
      messages.push({
        tenant,
        channel: controlChannel(channel, messageId),
        payload: encodeRequest(messageId, missing)
      });
    }
    return messages;
  }

  private handleRequest(
    tenant: string,
    baseChannel: string,
    channelMessageId: Uint8Array,
    payload: Uint8Array
  ): FilterInboundResult {
    const request = decodeRequest(payload);
    if (!bytesEqual(request.messageId, channelMessageId)) {
      throw new FilterError("fragment_decode_failed", "fragment request id does not match control channel");
    }
    const outbound = this.outboundCache.get(cacheKey(tenant, baseChannel, request.messageId));
    if (!outbound) {
      return { payloads: [], messages: [] };
    }
    const messages: FilterSendMessage[] = [];
    for (const index of request.indexes) {
      const fragment = outbound.fragments[index];
      if (fragment) {
        messages.push({ tenant, channel: baseChannel, payload: fragment });
      }
    }
    return { payloads: [], messages };
  }
}

export function encodeFragment(
  messageId: Uint8Array,
  originalLen: number,
  fragmentIndex: number,
  fragmentCount: number,
  chunk: Uint8Array
): Uint8Array {
  const out = new Uint8Array(fragmentHeaderLen() + chunk.length);
  let offset = 0;
  out.set(FRAGMENT_MAGIC, offset);
  offset += FRAGMENT_MAGIC.length;
  out.set(messageId, offset);
  offset += MESSAGE_ID_BYTES;
  writeU32(out, offset, originalLen);
  offset += U32_BYTES;
  writeU32(out, offset, fragmentIndex);
  offset += U32_BYTES;
  writeU32(out, offset, fragmentCount);
  offset += U32_BYTES;
  out.set(chunk, offset);
  return out;
}

export function decodeFragment(payload: Uint8Array): DecodedFragment | undefined {
  if (!startsWith(payload, FRAGMENT_MAGIC)) {
    return undefined;
  }
  if (payload.length < fragmentHeaderLen()) {
    throw new FilterError("fragment_decode_failed", "fragment payload is too short");
  }
  let offset = FRAGMENT_MAGIC.length;
  const messageId = payload.slice(offset, offset + MESSAGE_ID_BYTES);
  offset += MESSAGE_ID_BYTES;
  const originalLen = readU32(payload, offset);
  offset += U32_BYTES;
  const fragmentIndex = readU32(payload, offset);
  offset += U32_BYTES;
  const fragmentCount = readU32(payload, offset);
  offset += U32_BYTES;
  if (fragmentCount === 0 || fragmentIndex >= fragmentCount) {
    throw new FilterError("fragment_decode_failed", "fragment index or count is invalid");
  }
  if (payload.length === offset) {
    throw new FilterError("fragment_decode_failed", "fragment chunk is empty");
  }
  return { messageId, originalLen, fragmentIndex, fragmentCount, chunk: payload.slice(offset) };
}

function fragmentHeaderLen(): number {
  return FRAGMENT_MAGIC.length + MESSAGE_ID_BYTES + U32_BYTES + U32_BYTES + U32_BYTES;
}

function maxChunkLen(maxFragmentBytes: number): number {
  const headerLen = fragmentHeaderLen();
  if (maxFragmentBytes <= headerLen) {
    throw new FilterError("invalid_config", `fragment maxFragmentBytes must be greater than ${headerLen}`);
  }
  return maxFragmentBytes - headerLen;
}

function newInboundMessage(originalLen: number, fragmentCount: number): InboundMessage {
  if (originalLen === 0 || fragmentCount === 0 || fragmentCount > originalLen) {
    throw new FilterError("fragment_decode_failed", "fragment message has bad length or count");
  }
  return {
    createdAt: Date.now(),
    originalLen,
    fragmentCount,
    fragments: new Array<Uint8Array | undefined>(fragmentCount)
  };
}

function pushFragment(entry: InboundMessage, fragment: DecodedFragment): Uint8Array | undefined {
  if (entry.originalLen !== fragment.originalLen || entry.fragmentCount !== fragment.fragmentCount) {
    throw new FilterError("fragment_decode_failed", "fragment header does not match previous fragments");
  }
  entry.fragments[fragment.fragmentIndex] ??= fragment.chunk;
  for (const item of entry.fragments) {
    if (!item) {
      return undefined;
    }
  }
  const out = new Uint8Array(entry.originalLen);
  let offset = 0;
  for (const item of entry.fragments) {
    if (!item) {
      throw new FilterError("fragment_decode_failed", "fragment message is not complete");
    }
    out.set(item, offset);
    offset += item.length;
  }
  if (offset !== entry.originalLen) {
    throw new FilterError("fragment_decode_failed", "assembled payload length does not match original length");
  }
  return out;
}

function missingIndexes(entry: InboundMessage): number[] {
  const missing: number[] = [];
  for (let i = 0; i < entry.fragments.length; i += 1) {
    if (!entry.fragments[i]) {
      missing.push(i);
    }
  }
  return missing;
}

function encodeRequest(messageId: Uint8Array, indexes: readonly number[]): Uint8Array {
  const out = new Uint8Array(REQUEST_MAGIC.length + MESSAGE_ID_BYTES + U32_BYTES + indexes.length * U32_BYTES);
  let offset = 0;
  out.set(REQUEST_MAGIC, offset);
  offset += REQUEST_MAGIC.length;
  out.set(messageId, offset);
  offset += MESSAGE_ID_BYTES;
  writeU32(out, offset, indexes.length);
  offset += U32_BYTES;
  for (const index of indexes) {
    writeU32(out, offset, index);
    offset += U32_BYTES;
  }
  return out;
}

function decodeRequest(payload: Uint8Array): { messageId: Uint8Array; indexes: number[] } {
  if (!startsWith(payload, REQUEST_MAGIC)) {
    throw new FilterError("fragment_decode_failed", "fragment request has bad magic");
  }
  let offset = REQUEST_MAGIC.length;
  const messageId = payload.slice(offset, offset + MESSAGE_ID_BYTES);
  offset += MESSAGE_ID_BYTES;
  const count = readU32(payload, offset);
  offset += U32_BYTES;
  if (payload.length !== REQUEST_MAGIC.length + MESSAGE_ID_BYTES + U32_BYTES + count * U32_BYTES) {
    throw new FilterError("fragment_decode_failed", "fragment request has bad length");
  }
  const indexes: number[] = [];
  for (let i = 0; i < count; i += 1) {
    indexes.push(readU32(payload, offset));
    offset += U32_BYTES;
  }
  return { messageId, indexes };
}

function isControlChannel(channel: string): boolean {
  return channel.includes(CONTROL_MARK);
}

function controlChannel(baseChannel: string, messageId: Uint8Array): string {
  return `${baseChannel}${CONTROL_MARK}${bytesToHex(messageId)}`;
}

function parseControlChannel(channel: string): { baseChannel: string; messageId: Uint8Array } | undefined {
  const index = channel.indexOf(CONTROL_MARK);
  if (index < 0) {
    return undefined;
  }
  const baseChannel = channel.slice(0, index);
  const hex = channel.slice(index + CONTROL_MARK.length);
  if (!baseChannel) {
    throw new FilterError("fragment_decode_failed", "fragment control channel has empty base");
  }
  return { baseChannel, messageId: parseHexId(hex) };
}

function makeMessageId(): Uint8Array {
  const id = new Uint8Array(MESSAGE_ID_BYTES);
  if (globalThis.crypto?.getRandomValues) {
    globalThis.crypto.getRandomValues(id);
    return id;
  }
  for (let i = 0; i < id.length; i += 1) {
    id[i] = Math.floor(Math.random() * 256);
  }
  return id;
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

function parseHexId(hex: string): Uint8Array {
  if (hex.length !== MESSAGE_ID_BYTES * 2) {
    throw new FilterError("fragment_decode_failed", "fragment message id has bad hex length");
  }
  const out = new Uint8Array(MESSAGE_ID_BYTES);
  for (let i = 0; i < MESSAGE_ID_BYTES; i += 1) {
    const value = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    if (!Number.isFinite(value)) {
      throw new FilterError("fragment_decode_failed", "fragment message id has bad hex digit");
    }
    out[i] = value;
  }
  return out;
}

function cacheKey(tenant: string, channel: string, messageId: Uint8Array): string {
  return `${tenant}\n${channel}\n${bytesToHex(messageId)}`;
}

function parseCacheKey(key: string): { tenant: string; channel: string; messageId: Uint8Array } {
  const [tenant = "", channel = "", id = ""] = key.split("\n");
  return { tenant, channel, messageId: parseHexId(id) };
}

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

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) {
    return false;
  }
  for (let i = 0; i < a.length; i += 1) {
    if (a[i] !== b[i]) {
      return false;
    }
  }
  return true;
}
