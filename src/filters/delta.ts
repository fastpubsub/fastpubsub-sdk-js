import { readU32, utf8Encode, writeU32 } from "../bytes.js";
import { FilterError } from "../errors.js";
import { META_RECORD_DELTA, MetaWriter } from "../metadata.js";
import type { Filter, FilterInboundResult, RouteContext } from "./core.js";

export const DELTA_DEFAULT_SNAPSHOT_INTERVAL_MS = 1000;

const DELTA_MAGIC = utf8Encode("FPSDELT1");
const HEADER_BYTES = 24;
const U32_BYTES = 4;
const FRAME_SNAPSHOT = 1;
const FRAME_DELTA = 2;
const ENCODING_NONE = 0;
const ENCODING_INDEX_LIST = 1;
const ENCODING_RANGES = 2;
const ENCODING_BITMAP = 3;

/**
 * Base selection mode for the next delta payload.
 *
 * `snapshotBase` calculates a delta from the last full snapshot.
 * `rollingBase` updates the base after each restored delta.
 */
export type DeltaBaseMode = "snapshotBase" | "rollingBase";

type DeltaFrameKind = typeof FRAME_SNAPSHOT | typeof FRAME_DELTA;
type DeltaEncoding = typeof ENCODING_NONE | typeof ENCODING_INDEX_LIST | typeof ENCODING_RANGES | typeof ENCODING_BITMAP;

interface DeltaEntry {
  base: Uint8Array;
  lastSnapshotAt: number;
}

interface DecodedFrame {
  baseMode: DeltaBaseMode;
  frameKind: DeltaFrameKind;
  encoding: DeltaEncoding;
  originalLen: number;
  wordCount: number;
  changedCount: number;
  bodyStart: number;
}

class DeltaFilterCore implements Filter {
  private readonly outboundState = new Map<string, DeltaEntry>();
  private readonly inboundState = new Map<string, DeltaEntry>();

  constructor(
    readonly wordBytes: 2 | 4 | 8,
    readonly snapshotIntervalMs: number,
    readonly baseMode: DeltaBaseMode
  ) {}

  outbound(ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    const key = routeKey(ctx);
    const now = Date.now();
    const entry = this.outboundState.get(key);
    if (!entry) {
      this.outboundState.set(key, { base: payload.slice(), lastSnapshotAt: now });
      return [encodeSnapshot(this.wordBytes, this.baseMode, payload)];
    }
    if (mustSendSnapshot(this.wordBytes, entry, payload, now, this.snapshotIntervalMs)) {
      entry.base = payload.slice();
      entry.lastSnapshotAt = now;
      return [encodeSnapshot(this.wordBytes, this.baseMode, payload)];
    }

    const delta = encodeBestDelta(this.wordBytes, this.baseMode, entry.base, payload);
    if (delta.length >= HEADER_BYTES + payload.length) {
      entry.base = payload.slice();
      entry.lastSnapshotAt = now;
      return [encodeSnapshot(this.wordBytes, this.baseMode, payload)];
    }
    if (this.baseMode === "rollingBase") {
      entry.base = payload.slice();
    }
    return [delta];
  }

  inbound(ctx: RouteContext, payload: Uint8Array, meta: MetaWriter): FilterInboundResult {
    const frame = decodeFrame(this.wordBytes, payload);
    if (!frame) {
      return { payloads: [payload], messages: [] };
    }
    const key = routeKey(ctx);
    const plain =
      frame.frameKind === FRAME_SNAPSHOT
        ? this.decodeSnapshot(key, frame, payload)
        : this.decodeDelta(key, frame, payload);
    writeDeltaMeta(this.wordBytes, meta, frame);
    return { payloads: [plain], messages: [] };
  }

  private decodeSnapshot(key: string, frame: DecodedFrame, payload: Uint8Array): Uint8Array {
    const body = payload.slice(frame.bodyStart);
    if (body.length !== frame.originalLen) {
      throw new FilterError("delta_decode_failed", "delta snapshot length does not match header");
    }
    this.inboundState.set(key, { base: body.slice(), lastSnapshotAt: Date.now() });
    return body;
  }

  private decodeDelta(key: string, frame: DecodedFrame, payload: Uint8Array): Uint8Array {
    const entry = this.inboundState.get(key);
    if (!entry) {
      throw new FilterError("delta_decode_failed", "delta arrived before snapshot");
    }
    if (entry.base.length !== frame.originalLen) {
      throw new FilterError("delta_decode_failed", "delta base length does not match frame");
    }
    const plain = entry.base.slice();
    applyDeltaBody(this.wordBytes, plain, frame, payload.slice(frame.bodyStart));
    if (frame.baseMode === "rollingBase") {
      entry.base = plain.slice();
    }
    return plain;
  }
}

/**
 * Delta filter for payloads made of 16-bit words.
 *
 * Use it when binary state is mostly made of `u16` or `i16` values.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "game.state.", new Delta16Filter(1000))
 *   .build();
 * ```
 */
export class Delta16Filter extends DeltaFilterCore {
  constructor(snapshotIntervalMs = DELTA_DEFAULT_SNAPSHOT_INTERVAL_MS, baseMode: DeltaBaseMode = "snapshotBase") {
    super(2, snapshotIntervalMs, baseMode);
  }

  static fromMillis(snapshotIntervalMs: number): Delta16Filter {
    return new Delta16Filter(snapshotIntervalMs);
  }

  static withBaseMode(snapshotIntervalMs: number, baseMode: DeltaBaseMode): Delta16Filter {
    return new Delta16Filter(snapshotIntervalMs, baseMode);
  }
}

/**
 * Delta filter for payloads made of 32-bit words.
 *
 * This is a good choice for `u32`, `i32`, `f32`, and many game states.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "game.state.", new Delta32Filter(1000))
 *   .build();
 * ```
 */
export class Delta32Filter extends DeltaFilterCore {
  constructor(snapshotIntervalMs = DELTA_DEFAULT_SNAPSHOT_INTERVAL_MS, baseMode: DeltaBaseMode = "snapshotBase") {
    super(4, snapshotIntervalMs, baseMode);
  }

  static fromMillis(snapshotIntervalMs: number): Delta32Filter {
    return new Delta32Filter(snapshotIntervalMs);
  }

  static withBaseMode(snapshotIntervalMs: number, baseMode: DeltaBaseMode): Delta32Filter {
    return new Delta32Filter(snapshotIntervalMs, baseMode);
  }
}

/**
 * Delta filter for payloads made of 64-bit words.
 *
 * Use it for `u64`, `i64`, `f64`, and other 8-byte fields.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "physics.", new Delta64Filter(1000))
 *   .build();
 * ```
 */
export class Delta64Filter extends DeltaFilterCore {
  constructor(snapshotIntervalMs = DELTA_DEFAULT_SNAPSHOT_INTERVAL_MS, baseMode: DeltaBaseMode = "snapshotBase") {
    super(8, snapshotIntervalMs, baseMode);
  }

  static fromMillis(snapshotIntervalMs: number): Delta64Filter {
    return new Delta64Filter(snapshotIntervalMs);
  }

  static withBaseMode(snapshotIntervalMs: number, baseMode: DeltaBaseMode): Delta64Filter {
    return new Delta64Filter(snapshotIntervalMs, baseMode);
  }
}

function mustSendSnapshot(
  wordBytes: 2 | 4 | 8,
  entry: DeltaEntry,
  payload: Uint8Array,
  now: number,
  snapshotIntervalMs: number
): boolean {
  return entry.base.length !== payload.length || payload.length % wordBytes !== 0 || now - entry.lastSnapshotAt >= snapshotIntervalMs;
}

function encodeSnapshot(wordBytes: 2 | 4 | 8, baseMode: DeltaBaseMode, payload: Uint8Array): Uint8Array {
  const wordCount = payload.length % wordBytes === 0 ? payload.length / wordBytes : 0;
  const out = new Uint8Array(HEADER_BYTES + payload.length);
  writeHeader(out, wordBytes, baseMode, FRAME_SNAPSHOT, ENCODING_NONE, payload.length, wordCount, wordCount);
  out.set(payload, HEADER_BYTES);
  return out;
}

function encodeBestDelta(
  wordBytes: 2 | 4 | 8,
  baseMode: DeltaBaseMode,
  base: Uint8Array,
  payload: Uint8Array
): Uint8Array {
  const wordCount = payload.length / wordBytes;
  const changed = changedIndexes(wordBytes, base, payload);
  const indexLen = changed.length * (U32_BYTES + wordBytes);
  const rangeCount = countRanges(changed);
  const rangeLen = U32_BYTES + rangeCount * (U32_BYTES + U32_BYTES) + changed.length * wordBytes;
  const bitmapLen = Math.ceil(wordCount / 8) + changed.length * wordBytes;
  const encoding = chooseEncoding(indexLen, rangeLen, bitmapLen);
  const bodyLen = encoding === ENCODING_INDEX_LIST ? indexLen : encoding === ENCODING_RANGES ? rangeLen : bitmapLen;
  const out = new Uint8Array(HEADER_BYTES + bodyLen);
  writeHeader(out, wordBytes, baseMode, FRAME_DELTA, encoding, payload.length, wordCount, changed.length);
  if (encoding === ENCODING_INDEX_LIST) {
    encodeIndexList(out, HEADER_BYTES, wordBytes, payload, changed);
  } else if (encoding === ENCODING_RANGES) {
    encodeRanges(out, HEADER_BYTES, wordBytes, payload, changed, rangeCount);
  } else {
    encodeBitmap(out, HEADER_BYTES, wordBytes, payload, wordCount, changed);
  }
  return out;
}

function changedIndexes(wordBytes: 2 | 4 | 8, base: Uint8Array, payload: Uint8Array): number[] {
  const out: number[] = [];
  for (let index = 0; index < payload.length / wordBytes; index += 1) {
    const start = index * wordBytes;
    let changed = false;
    for (let i = 0; i < wordBytes; i += 1) {
      if (base[start + i] !== payload[start + i]) {
        changed = true;
        break;
      }
    }
    if (changed) {
      out.push(index);
    }
  }
  return out;
}

function chooseEncoding(indexLen: number, rangeLen: number, bitmapLen: number): DeltaEncoding {
  let encoding: DeltaEncoding = ENCODING_INDEX_LIST;
  let len = indexLen;
  if (rangeLen < len) {
    encoding = ENCODING_RANGES;
    len = rangeLen;
  }
  if (bitmapLen < len) {
    encoding = ENCODING_BITMAP;
  }
  return encoding;
}

function countRanges(changed: readonly number[]): number {
  let count = 0;
  let i = 0;
  while (i < changed.length) {
    count += 1;
    let previous = changed[i] ?? 0;
    i += 1;
    while (i < changed.length && changed[i] === previous + 1) {
      previous = changed[i] ?? previous;
      i += 1;
    }
  }
  return count;
}

function encodeIndexList(
  out: Uint8Array,
  offset: number,
  wordBytes: 2 | 4 | 8,
  payload: Uint8Array,
  changed: readonly number[]
): void {
  for (const index of changed) {
    writeU32(out, offset, index);
    offset += U32_BYTES;
    writeWord(out, offset, wordBytes, payload, index);
    offset += wordBytes;
  }
}

function encodeRanges(
  out: Uint8Array,
  offset: number,
  wordBytes: 2 | 4 | 8,
  payload: Uint8Array,
  changed: readonly number[],
  rangeCount: number
): void {
  writeU32(out, offset, rangeCount);
  offset += U32_BYTES;
  let i = 0;
  while (i < changed.length) {
    const start = changed[i] ?? 0;
    let len = 1;
    let previous = start;
    i += 1;
    while (i < changed.length && changed[i] === previous + 1) {
      previous = changed[i] ?? previous;
      len += 1;
      i += 1;
    }
    writeU32(out, offset, start);
    offset += U32_BYTES;
    writeU32(out, offset, len);
    offset += U32_BYTES;
    for (let item = 0; item < len; item += 1) {
      writeWord(out, offset, wordBytes, payload, start + item);
      offset += wordBytes;
    }
  }
}

function encodeBitmap(
  out: Uint8Array,
  offset: number,
  wordBytes: 2 | 4 | 8,
  payload: Uint8Array,
  wordCount: number,
  changed: readonly number[]
): void {
  const bitmapLen = Math.ceil(wordCount / 8);
  for (const index of changed) {
    const slot = offset + Math.floor(index / 8);
    out[slot] = (out[slot] ?? 0) | (1 << (index % 8));
  }
  offset += bitmapLen;
  for (const index of changed) {
    writeWord(out, offset, wordBytes, payload, index);
    offset += wordBytes;
  }
}

function writeWord(out: Uint8Array, offset: number, wordBytes: 2 | 4 | 8, payload: Uint8Array, index: number): void {
  out.set(payload.slice(index * wordBytes, index * wordBytes + wordBytes), offset);
}

function writeHeader(
  out: Uint8Array,
  wordBytes: 2 | 4 | 8,
  baseMode: DeltaBaseMode,
  frameKind: DeltaFrameKind,
  encoding: DeltaEncoding,
  originalLen: number,
  wordCount: number,
  changedCount: number
): void {
  out.set(DELTA_MAGIC, 0);
  let offset = DELTA_MAGIC.length;
  out[offset++] = wordBytes;
  out[offset++] = baseModeCode(baseMode);
  out[offset++] = frameKind;
  out[offset++] = encoding;
  writeU32(out, offset, originalLen);
  offset += U32_BYTES;
  writeU32(out, offset, wordCount);
  offset += U32_BYTES;
  writeU32(out, offset, changedCount);
}

function decodeFrame(wordBytes: 2 | 4 | 8, payload: Uint8Array): DecodedFrame | undefined {
  if (!startsWith(payload, DELTA_MAGIC)) {
    return undefined;
  }
  if (payload.length < HEADER_BYTES) {
    throw new FilterError("delta_decode_failed", "delta payload is too short");
  }
  let offset = DELTA_MAGIC.length;
  const frameWordBytes = payload[offset++];
  if (frameWordBytes !== wordBytes) {
    throw new FilterError("delta_decode_failed", "delta word size does not match filter");
  }
  const baseMode = baseModeFromCode(payload[offset++]);
  const frameKind = payload[offset++] as DeltaFrameKind;
  const encoding = payload[offset++] as DeltaEncoding;
  const originalLen = readU32(payload, offset);
  offset += U32_BYTES;
  const wordCount = readU32(payload, offset);
  offset += U32_BYTES;
  const changedCount = readU32(payload, offset);
  offset += U32_BYTES;

  if (frameKind !== FRAME_SNAPSHOT && frameKind !== FRAME_DELTA) {
    throw new FilterError("delta_decode_failed", "delta frame kind is unknown");
  }
  if (![ENCODING_NONE, ENCODING_INDEX_LIST, ENCODING_RANGES, ENCODING_BITMAP].includes(encoding)) {
    throw new FilterError("delta_decode_failed", "delta encoding is unknown");
  }
  if (frameKind === FRAME_SNAPSHOT && encoding !== ENCODING_NONE) {
    throw new FilterError("delta_decode_failed", "delta snapshot has bad encoding");
  }
  if (frameKind === FRAME_DELTA && encoding === ENCODING_NONE) {
    throw new FilterError("delta_decode_failed", "delta frame has no encoding");
  }
  if (originalLen % wordBytes === 0) {
    if (wordCount !== originalLen / wordBytes) {
      throw new FilterError("delta_decode_failed", "delta word count does not match length");
    }
  } else if (frameKind === FRAME_DELTA) {
    throw new FilterError("delta_decode_failed", "delta frame length is not aligned");
  }
  return { baseMode, frameKind, encoding, originalLen, wordCount, changedCount, bodyStart: offset };
}

function applyDeltaBody(wordBytes: 2 | 4 | 8, plain: Uint8Array, frame: DecodedFrame, body: Uint8Array): void {
  if (frame.encoding === ENCODING_INDEX_LIST) {
    applyIndexList(wordBytes, plain, frame, body);
  } else if (frame.encoding === ENCODING_RANGES) {
    applyRanges(wordBytes, plain, frame, body);
  } else if (frame.encoding === ENCODING_BITMAP) {
    applyBitmap(wordBytes, plain, frame, body);
  } else {
    throw new FilterError("delta_decode_failed", "delta body has no encoding");
  }
}

function applyIndexList(wordBytes: 2 | 4 | 8, plain: Uint8Array, frame: DecodedFrame, body: Uint8Array): void {
  const itemLen = U32_BYTES + wordBytes;
  if (body.length !== frame.changedCount * itemLen) {
    throw new FilterError("delta_decode_failed", "delta index list has bad length");
  }
  let offset = 0;
  for (let i = 0; i < frame.changedCount; i += 1) {
    const index = readU32(body, offset);
    offset += U32_BYTES;
    copyWord(wordBytes, plain, index, body.slice(offset, offset + wordBytes));
    offset += wordBytes;
  }
}

function applyRanges(wordBytes: 2 | 4 | 8, plain: Uint8Array, frame: DecodedFrame, body: Uint8Array): void {
  let offset = 0;
  const rangeCount = readU32(body, offset);
  offset += U32_BYTES;
  let changed = 0;
  for (let i = 0; i < rangeCount; i += 1) {
    const start = readU32(body, offset);
    offset += U32_BYTES;
    const len = readU32(body, offset);
    offset += U32_BYTES;
    for (let item = 0; item < len; item += 1) {
      const end = offset + wordBytes;
      if (end > body.length) {
        throw new FilterError("delta_decode_failed", "delta range value is truncated");
      }
      copyWord(wordBytes, plain, start + item, body.slice(offset, end));
      offset = end;
      changed += 1;
    }
  }
  if (offset !== body.length || changed !== frame.changedCount) {
    throw new FilterError("delta_decode_failed", "delta ranges have bad length");
  }
}

function applyBitmap(wordBytes: 2 | 4 | 8, plain: Uint8Array, frame: DecodedFrame, body: Uint8Array): void {
  const bitmapLen = Math.ceil(frame.wordCount / 8);
  if (body.length < bitmapLen) {
    throw new FilterError("delta_decode_failed", "delta bitmap is truncated");
  }
  const values = body.slice(bitmapLen);
  if (values.length !== frame.changedCount * wordBytes) {
    throw new FilterError("delta_decode_failed", "delta bitmap values have bad length");
  }
  let valueOffset = 0;
  let changed = 0;
  for (let index = 0; index < frame.wordCount; index += 1) {
    const bit = ((body[Math.floor(index / 8)] ?? 0) >> (index % 8)) & 1;
    if (bit === 0) {
      continue;
    }
    copyWord(wordBytes, plain, index, values.slice(valueOffset, valueOffset + wordBytes));
    valueOffset += wordBytes;
    changed += 1;
  }
  if (changed !== frame.changedCount) {
    throw new FilterError("delta_decode_failed", "delta bitmap count does not match header");
  }
}

function copyWord(wordBytes: 2 | 4 | 8, plain: Uint8Array, wordIndex: number, value: Uint8Array): void {
  const start = wordIndex * wordBytes;
  const end = start + wordBytes;
  if (end > plain.length || value.length !== wordBytes) {
    throw new FilterError("delta_decode_failed", "delta word is out of range");
  }
  plain.set(value, start);
}

function writeDeltaMeta(wordBytes: 2 | 4 | 8, meta: MetaWriter, frame: DecodedFrame): void {
  const record = new Uint8Array(8);
  record[0] = wordBytes;
  record[1] = baseModeCode(frame.baseMode);
  record[2] = frame.frameKind;
  record[3] = frame.encoding;
  writeU32(record, 4, frame.changedCount);
  meta.pushRecord(META_RECORD_DELTA, record);
}

function baseModeCode(mode: DeltaBaseMode): number {
  return mode === "snapshotBase" ? 1 : 2;
}

function baseModeFromCode(code: number | undefined): DeltaBaseMode {
  if (code === 1) {
    return "snapshotBase";
  }
  if (code === 2) {
    return "rollingBase";
  }
  throw new FilterError("delta_decode_failed", "delta base mode is unknown");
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

function routeKey(ctx: RouteContext): string {
  return `${ctx.tenant}:${ctx.channel}`;
}
