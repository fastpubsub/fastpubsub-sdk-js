import { MetaDecodeError, MetaEncodeError } from "./errors.js";
import { readU16, toBytes, writeU16 } from "./bytes.js";

export const META_VERSION = 1;
export const META_RECORD_MESSAGE_ID = 0x0001;
export const META_RECORD_ACK = 0x0002;
export const META_RECORD_COMPRESSION = 0x0003;
export const META_RECORD_ENCRYPTION = 0x0004;
export const META_RECORD_FRAGMENTATION = 0x0005;
export const META_RECORD_DEDUP = 0x0006;
export const META_RECORD_DELTA = 0x0007;
export const META_RECORD_PRIORITY = 0x0008;
export const META_RECORD_TIMESTAMP = 0x0009;
export const META_RECORD_TRACE = 0x000a;
export const META_RECORD_CHANNEL_BATCH = 0x000b;
export const META_COMPRESSION_DEFLATE_RAW = 1;
export const META_ENCRYPTION_CHACHA20_POLY1305 = 1;
export const META_ENCRYPTION_AES256_GCM = 2;

export type MetaMode = "none" | "stages";

/**
 * Metadata for one SDK message.
 */
export class MessageMeta {
  readonly bytes: Uint8Array;

  constructor(bytes?: Uint8Array | ArrayBuffer | ArrayBufferView) {
    this.bytes = bytes ? toBytes(bytes) : new Uint8Array(0);
  }

  /**
   * Creates an empty metadata value.
   */
  static none(): MessageMeta {
    return new MessageMeta();
  }

  /**
   * Creates metadata from a binary blob.
   */
  static blob(bytes: Uint8Array | ArrayBuffer | ArrayBufferView): MessageMeta {
    return new MessageMeta(bytes);
  }

  /**
   * Returns true when there is no metadata.
   */
  isEmpty(): boolean {
    return this.bytes.length === 0;
  }

  /**
   * Returns the record count from the header.
   */
  stageCount(): number {
    if (this.isEmpty()) {
      return 0;
    }
    if (this.bytes.length < 2) {
      throw new MetaDecodeError("metadata blob is too short");
    }
    if (this.bytes[0] !== META_VERSION) {
      throw new MetaDecodeError("metadata version is not supported");
    }
    return this.bytes[1] ?? 0;
  }

  /**
   * Returns all metadata records.
   */
  records(): MetaRecordView[] {
    return Array.from(new MetaIter(this.bytes));
  }
}

/**
 * Message that the SDK gives to a subscriber.
 */
export class SdkMessage {
  readonly tenant: string;
  readonly channel: string;
  readonly matchedPattern: string;
  readonly receivedAt: Date;
  readonly payload: Uint8Array;
  readonly meta: MessageMeta;

  constructor(input: {
    tenant: string;
    channel: string;
    matchedPattern: string;
    receivedAt?: Date;
    payload: Uint8Array | ArrayBuffer | ArrayBufferView | string;
    meta?: MessageMeta;
  }) {
    this.tenant = input.tenant;
    this.channel = input.channel;
    this.matchedPattern = input.matchedPattern;
    this.receivedAt = input.receivedAt ?? new Date();
    this.payload = toBytes(input.payload);
    this.meta = input.meta ?? MessageMeta.none();
  }

  /**
   * Returns true when metadata exists.
   */
  hasMetadata(): boolean {
    return !this.meta.isEmpty();
  }
}

/**
 * Writes metadata records into one binary blob.
 */
export class MetaWriter {
  private chunks: Uint8Array[];
  private countValue: number;

  constructor() {
    this.chunks = [new Uint8Array([META_VERSION, 0])];
    this.countValue = 0;
  }

  /**
   * Returns true when there are no records yet.
   */
  isEmpty(): boolean {
    return this.countValue === 0;
  }

  /**
   * Adds one ready record.
   */
  pushRecord(recordType: number, data: Uint8Array | ArrayBuffer | ArrayBufferView): void {
    if (this.countValue >= 255) {
      throw new MetaEncodeError("metadata records are more than 255");
    }
    const body = toBytes(data);
    if (body.length > 0xffff) {
      throw new MetaEncodeError("metadata record is too large");
    }
    const header = new Uint8Array(4);
    writeU16(header, 0, recordType);
    writeU16(header, 2, body.length);
    this.chunks.push(header, body);
    this.countValue += 1;
    this.chunks[0]![1] = this.countValue;
  }

  /**
   * Finishes the writer and returns metadata.
   */
  finish(): MessageMeta {
    if (this.countValue === 0) {
      return MessageMeta.none();
    }
    let size = 0;
    for (const chunk of this.chunks) {
      size += chunk.length;
    }
    const out = new Uint8Array(size);
    let offset = 0;
    for (const chunk of this.chunks) {
      out.set(chunk, offset);
      offset += chunk.length;
    }
    return MessageMeta.blob(out);
  }
}

export interface MetaRecordView {
  readonly recordType: number;
  readonly data: Uint8Array;
}

/**
 * Iterator over metadata records.
 */
export class MetaIter implements Iterable<MetaRecordView> {
  private readonly data: Uint8Array;
  private readonly countValue: number;

  constructor(data: Uint8Array | ArrayBuffer | ArrayBufferView) {
    this.data = toBytes(data);
    if (this.data.length < 2) {
      throw new MetaDecodeError("metadata blob is too short");
    }
    if (this.data[0] !== META_VERSION) {
      throw new MetaDecodeError("metadata version is not supported");
    }
    this.countValue = this.data[1] ?? 0;
  }

  /**
   * Returns the count written in the blob header.
   */
  count(): number {
    return this.countValue;
  }

  *[Symbol.iterator](): Iterator<MetaRecordView> {
    let offset = 2;
    for (let index = 0; index < this.countValue; index += 1) {
      if (offset + 4 > this.data.length) {
        throw new MetaDecodeError("metadata blob is corrupted");
      }
      const recordType = readU16(this.data, offset);
      const len = readU16(this.data, offset + 2);
      offset += 4;
      if (offset + len > this.data.length) {
        throw new MetaDecodeError("metadata blob is corrupted");
      }
      const recordData = this.data.slice(offset, offset + len);
      offset += len;
      yield { recordType, data: recordData };
    }
    if (offset !== this.data.length) {
      throw new MetaDecodeError("metadata blob is corrupted");
    }
  }
}
