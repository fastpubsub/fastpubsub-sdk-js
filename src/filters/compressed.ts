import { concatBytes } from "../bytes.js";
import { FilterError } from "../errors.js";
import { META_COMPRESSION_DEFLATE_RAW, META_RECORD_COMPRESSION, MetaWriter } from "../metadata.js";
import type { Filter, FilterInboundResult, RouteContext } from "./core.js";

export const DEFLATE_RAW_ALGORITHM = "deflate-raw";

/**
 * `deflate-raw` compression filter.
 *
 * Use it for text, JSON, and repeated binary data.
 * Do not use it for already compressed files, such as JPEG, PNG, or MP4.
 *
 * The sender and receiver must use the same filter on the same
 * `tenant + channel` prefix.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "public.chat.", new CompressedFilter())
 *   .build();
 * ```
 */
export class CompressedFilter implements Filter {
  constructor(readonly level = -1) {}

  /**
   * Creates a filter with a compression level from `0` to `9`.
   *
   * @example
   * ```ts
   * const filter = CompressedFilter.withLevel(6);
   * ```
   */
  static withLevel(level: number): CompressedFilter {
    return new CompressedFilter(level);
  }

  algorithm(): string {
    return DEFLATE_RAW_ALGORITHM;
  }

  async outbound(_ctx: RouteContext, payload: Uint8Array): Promise<Uint8Array[]> {
    return [await deflateRaw(payload, this.level)];
  }

  async inbound(_ctx: RouteContext, payload: Uint8Array, meta: MetaWriter): Promise<FilterInboundResult> {
    const plain = await inflateRaw(payload);
    const record = new Uint8Array(5);
    record[0] = META_COMPRESSION_DEFLATE_RAW;
    new DataView(record.buffer).setUint32(1, plain.length, false);
    meta.pushRecord(META_RECORD_COMPRESSION, record);
    return { payloads: [plain], messages: [] };
  }
}

export async function deflateRaw(payload: Uint8Array, level = -1): Promise<Uint8Array> {
  if (typeof CompressionStream !== "undefined") {
    try {
      return await streamTransform(payload, new CompressionStream(DEFLATE_RAW_ALGORITHM as CompressionFormat));
    } catch {
      // Some browsers have CompressionStream but do not support deflate-raw.
    }
  }
  return nodeDeflateRaw(payload, level);
}

export async function inflateRaw(payload: Uint8Array): Promise<Uint8Array> {
  if (typeof DecompressionStream !== "undefined") {
    try {
      return await streamTransform(payload, new DecompressionStream(DEFLATE_RAW_ALGORITHM as CompressionFormat));
    } catch {
      // Some browsers have DecompressionStream but do not support deflate-raw.
    }
  }
  return nodeInflateRaw(payload);
}

async function streamTransform(payload: Uint8Array, stream: CompressionStream | DecompressionStream): Promise<Uint8Array> {
  const response = new Response(new Blob([toArrayBuffer(payload)]).stream().pipeThrough(stream));
  const buffer = await response.arrayBuffer();
  return new Uint8Array(buffer);
}

async function nodeDeflateRaw(payload: Uint8Array, level: number): Promise<Uint8Array> {
  try {
    const zlib = await import("node:zlib");
    const out = zlib.deflateRawSync(payload, { level });
    return new Uint8Array(out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength));
  } catch (error) {
    throw new FilterError("compress_failed", error instanceof Error ? error.message : "deflate-raw failed");
  }
}

async function nodeInflateRaw(payload: Uint8Array): Promise<Uint8Array> {
  try {
    const zlib = await import("node:zlib");
    const out = zlib.inflateRawSync(payload);
    return new Uint8Array(out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength));
  } catch (error) {
    throw new FilterError("decompress_failed", error instanceof Error ? error.message : "inflate deflate-raw failed");
  }
}

export function joinCompressedChunks(chunks: readonly Uint8Array[]): Uint8Array {
  return concatBytes(chunks);
}

function toArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}
