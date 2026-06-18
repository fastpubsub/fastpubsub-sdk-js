const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

/**
 * Converts a string into UTF-8 bytes.
 */
export function utf8Encode(value: string): Uint8Array {
  return textEncoder.encode(value);
}

/**
 * Converts UTF-8 bytes into a string.
 */
export function utf8Decode(value: Uint8Array): string {
  return textDecoder.decode(value);
}

/**
 * Copies input into a new Uint8Array.
 *
 * This keeps SDK messages stable when callers reuse their own buffers.
 */
export function toBytes(value: Uint8Array | ArrayBuffer | ArrayBufferView | string): Uint8Array {
  if (typeof value === "string") {
    return utf8Encode(value);
  }
  if (value instanceof Uint8Array) {
    return new Uint8Array(value);
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value.slice(0));
  }
  return new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
}

/**
 * Creates a view over data without changing the source.
 */
export function viewBytes(value: Uint8Array | ArrayBuffer | ArrayBufferView): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
}

/**
 * Joins byte chunks into one new buffer.
 */
export function concatBytes(chunks: readonly Uint8Array[]): Uint8Array {
  let size = 0;
  for (const chunk of chunks) {
    size += chunk.byteLength;
  }
  const out = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

/**
 * Reads an unsigned 16-bit integer in network byte order.
 */
export function readU16(data: Uint8Array, offset: number): number {
  return new DataView(data.buffer, data.byteOffset + offset, 2).getUint16(0, false);
}

/**
 * Writes an unsigned 16-bit integer in network byte order.
 */
export function writeU16(data: Uint8Array, offset: number, value: number): void {
  new DataView(data.buffer, data.byteOffset + offset, 2).setUint16(0, value, false);
}

/**
 * Reads an unsigned 32-bit integer in network byte order.
 */
export function readU32(data: Uint8Array, offset: number): number {
  return new DataView(data.buffer, data.byteOffset + offset, 4).getUint32(0, false);
}

/**
 * Writes an unsigned 32-bit integer in network byte order.
 */
export function writeU32(data: Uint8Array, offset: number, value: number): void {
  new DataView(data.buffer, data.byteOffset + offset, 4).setUint32(0, value, false);
}

/**
 * Reads an unsigned 64-bit integer in network byte order.
 */
export function readU64(data: Uint8Array, offset: number): bigint {
  return new DataView(data.buffer, data.byteOffset + offset, 8).getBigUint64(0, false);
}

/**
 * Writes an unsigned 64-bit integer in network byte order.
 */
export function writeU64(data: Uint8Array, offset: number, value: bigint): void {
  new DataView(data.buffer, data.byteOffset + offset, 8).setBigUint64(0, value, false);
}

const XXH32_PRIME_1 = 0x9e3779b1;
const XXH32_PRIME_2 = 0x85ebca77;
const XXH32_PRIME_3 = 0xc2b2ae3d;
const XXH32_PRIME_4 = 0x27d4eb2f;
const XXH32_PRIME_5 = 0x165667b1;

/**
 * Makes an xxHash32 fingerprint.
 *
 * This is not crypto. It is a fast local hash for dedup caches.
 */
export function xxHash32(data: Uint8Array, seed = 0): number {
  let offset = 0;
  let hash: number;

  if (data.length >= 16) {
    let v1 = (seed + XXH32_PRIME_1 + XXH32_PRIME_2) >>> 0;
    let v2 = (seed + XXH32_PRIME_2) >>> 0;
    let v3 = seed >>> 0;
    let v4 = (seed - XXH32_PRIME_1) >>> 0;
    const limit = data.length - 16;

    while (offset <= limit) {
      v1 = xxHash32Round(v1, readU32Le(data, offset));
      offset += 4;
      v2 = xxHash32Round(v2, readU32Le(data, offset));
      offset += 4;
      v3 = xxHash32Round(v3, readU32Le(data, offset));
      offset += 4;
      v4 = xxHash32Round(v4, readU32Le(data, offset));
      offset += 4;
    }

    hash = (rotl32(v1, 1) + rotl32(v2, 7) + rotl32(v3, 12) + rotl32(v4, 18)) >>> 0;
  } else {
    hash = (seed + XXH32_PRIME_5) >>> 0;
  }

  hash = (hash + data.length) >>> 0;

  while (offset + 4 <= data.length) {
    hash = (hash + Math.imul(readU32Le(data, offset), XXH32_PRIME_3)) >>> 0;
    hash = Math.imul(rotl32(hash, 17), XXH32_PRIME_4) >>> 0;
    offset += 4;
  }

  while (offset < data.length) {
    hash = (hash + Math.imul(data[offset] ?? 0, XXH32_PRIME_5)) >>> 0;
    hash = Math.imul(rotl32(hash, 11), XXH32_PRIME_1) >>> 0;
    offset += 1;
  }

  hash ^= hash >>> 15;
  hash = Math.imul(hash, XXH32_PRIME_2) >>> 0;
  hash ^= hash >>> 13;
  hash = Math.imul(hash, XXH32_PRIME_3) >>> 0;
  hash ^= hash >>> 16;
  return hash >>> 0;
}

/**
 * Hashes several byte fields with a 32-bit little-endian length before each field.
 *
 * Rust uses this shape for the WebSocket overlap dedup key.
 */
export function xxHash32LengthPrefixedParts(parts: readonly Uint8Array[], seed = 0): number {
  let size = 0;
  for (const part of parts) {
    size += 4 + part.length;
  }

  const data = new Uint8Array(size);
  let offset = 0;
  for (const part of parts) {
    writeU32Le(data, offset, part.length);
    offset += 4;
    data.set(part, offset);
    offset += part.length;
  }

  return xxHash32(data, seed);
}

function xxHash32Round(acc: number, value: number): number {
  let next = (acc + Math.imul(value, XXH32_PRIME_2)) >>> 0;
  next = rotl32(next, 13);
  return Math.imul(next, XXH32_PRIME_1) >>> 0;
}

function rotl32(value: number, bits: number): number {
  return ((value << bits) | (value >>> (32 - bits))) >>> 0;
}

function readU32Le(data: Uint8Array, offset: number): number {
  return (
    ((data[offset] ?? 0) |
      ((data[offset + 1] ?? 0) << 8) |
      ((data[offset + 2] ?? 0) << 16) |
      ((data[offset + 3] ?? 0) << 24)) >>>
    0
  );
}

function writeU32Le(data: Uint8Array, offset: number, value: number): void {
  data[offset] = value & 0xff;
  data[offset + 1] = (value >>> 8) & 0xff;
  data[offset + 2] = (value >>> 16) & 0xff;
  data[offset + 3] = (value >>> 24) & 0xff;
}
