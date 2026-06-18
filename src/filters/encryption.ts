import { readU32, utf8Encode, writeU32 } from "../bytes.js";
import { FilterError } from "../errors.js";
import { ChaCha20Poly1305 } from "@stablelib/chacha20poly1305";
import {
  META_ENCRYPTION_AES256_GCM,
  META_ENCRYPTION_CHACHA20_POLY1305,
  META_RECORD_ENCRYPTION,
  MetaWriter
} from "../metadata.js";
import type { Filter, FilterInboundResult, RouteContext } from "./core.js";

export const CHACHA20_POLY1305_ALGORITHM = "chacha20poly1305";
export const AES256_GCM_ALGORITHM = "aes256-gcm";
export const CRYPTO_KEY_BYTES = 32;

const ENCRYPTION_MAGIC = utf8Encode("FPSENC1");
const CHACHA20_POLY1305_ID = 1;
const AES256_GCM_ID = 2;
const NONCE_BYTES = 12;
const U32_BYTES = 4;

export type EncryptionAlgorithm = "chacha20poly1305" | "aes256-gcm";

interface StoredKey {
  id: number;
  bytes: Uint8Array;
}

interface CryptoEnvelope {
  algorithm: EncryptionAlgorithm;
  keyId: number;
  nonce: Uint8Array;
  ciphertext: Uint8Array;
  header: Uint8Array;
}

/**
 * Key storage for `EncryptionFilter`.
 *
 * The manager stores keys by numeric `keyId`. New outbound payloads are
 * encrypted with the current key. Old keys can stay for decryption.
 *
 * A key must always be 32 bytes.
 *
 * @example
 * ```ts
 * const keys = new CryptoKeyManager();
 * keys.addCurrent(1, new Uint8Array(32).fill(7));
 * keys.addDecryptKey(0, oldKeyBytes);
 * ```
 */
export class CryptoKeyManager {
  private currentKeyIdValue: number | undefined;
  private readonly keys = new Map<number, Uint8Array>();

  /**
   * Adds a key only for decrypting old messages.
   */
  addDecryptKey(keyId: number, keyBytes: Uint8Array | ArrayBuffer | ArrayBufferView): void {
    this.keys.set(keyId, validateKeyBytes(keyBytes));
  }

  /**
   * Adds a key and makes it current for new outbound messages.
   */
  addCurrent(keyId: number, keyBytes: Uint8Array | ArrayBuffer | ArrayBufferView): void {
    this.keys.set(keyId, validateKeyBytes(keyBytes));
    this.currentKeyIdValue = keyId;
  }

  /**
   * Removes an old decryption key.
   *
   * The current key cannot be removed because it is needed for new messages.
   */
  removeDecryptKey(keyId: number): boolean {
    if (this.currentKeyIdValue === keyId) {
      throw new FilterError("invalid_config", "cannot remove the current encryption key");
    }
    return this.keys.delete(keyId);
  }

  currentKeyId(): number | undefined {
    return this.currentKeyIdValue;
  }

  hasKey(keyId: number): boolean {
    return this.keys.has(keyId);
  }

  keyCount(): number {
    return this.keys.size;
  }

  currentKey(): StoredKey {
    if (this.currentKeyIdValue === undefined) {
      throw new FilterError("invalid_config", "current encryption key is not set");
    }
    const bytes = this.keys.get(this.currentKeyIdValue);
    if (!bytes) {
      throw new FilterError("invalid_config", "current encryption key was not found");
    }
    return { id: this.currentKeyIdValue, bytes };
  }

  keyById(keyId: number): StoredKey {
    const bytes = this.keys.get(keyId);
    if (!bytes) {
      throw new FilterError("invalid_config", `encryption key was not found: ${keyId}`);
    }
    return { id: keyId, bytes };
  }
}

/**
 * Payload encryption filter.
 *
 * The default is `ChaCha20-Poly1305`, like in the Rust SDK.
 * Select `AES-GCM` when you want the native WebCrypto path in browsers or Node.js.
 *
 * @example
 * ```ts
 * const keys = new CryptoKeyManager();
 * keys.addCurrent(1, new Uint8Array(32).fill(7));
 *
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "private.", new EncryptionFilter(keys))
 *   .build();
 * ```
 *
 * @example
 * ```ts
 * const filter = EncryptionFilter.withAlgorithm(keys, "aes256-gcm");
 * ```
 */
export class EncryptionFilter implements Filter {
  constructor(readonly keys: CryptoKeyManager, readonly algorithmKind: EncryptionAlgorithm = "chacha20poly1305") {}

  /**
   * Creates a filter with the selected algorithm.
   */
  static withAlgorithm(keys: CryptoKeyManager, algorithm: EncryptionAlgorithm): EncryptionFilter {
    return new EncryptionFilter(keys, algorithm);
  }

  algorithm(): string {
    return this.algorithmKind;
  }

  async outbound(_ctx: RouteContext, payload: Uint8Array): Promise<Uint8Array[]> {
    const key = this.keys.currentKey();
    const nonce = await randomNonce();
    const header = encodeHeader(this.algorithmKind, key.id, nonce);
    const ciphertext = await encryptPayload(this.algorithmKind, key.bytes, nonce, header, payload);
    const out = new Uint8Array(header.length + ciphertext.length);
    out.set(header, 0);
    out.set(ciphertext, header.length);
    return [out];
  }

  async inbound(_ctx: RouteContext, payload: Uint8Array, meta: MetaWriter): Promise<FilterInboundResult> {
    const envelope = decodeEnvelope(payload);
    const key = this.keys.keyById(envelope.keyId);
    const plain = await decryptPayload(envelope, key.bytes);
    const record = new Uint8Array(1 + U32_BYTES + NONCE_BYTES);
    record[0] = algorithmId(envelope.algorithm);
    writeU32(record, 1, envelope.keyId);
    record.set(envelope.nonce, 1 + U32_BYTES);
    meta.pushRecord(META_RECORD_ENCRYPTION, record);
    return { payloads: [plain], messages: [] };
  }
}

function validateKeyBytes(keyBytes: Uint8Array | ArrayBuffer | ArrayBufferView): Uint8Array {
  const bytes =
    keyBytes instanceof Uint8Array
      ? new Uint8Array(keyBytes)
      : keyBytes instanceof ArrayBuffer
        ? new Uint8Array(keyBytes.slice(0))
        : new Uint8Array(keyBytes.buffer.slice(keyBytes.byteOffset, keyBytes.byteOffset + keyBytes.byteLength));
  if (bytes.length !== CRYPTO_KEY_BYTES) {
    throw new FilterError("invalid_config", `key must be ${CRYPTO_KEY_BYTES} bytes long`);
  }
  return bytes;
}

async function randomNonce(): Promise<Uint8Array> {
  const nonce = new Uint8Array(NONCE_BYTES);
  if (globalThis.crypto?.getRandomValues) {
    globalThis.crypto.getRandomValues(nonce);
    return nonce;
  }
  try {
    const nodeCrypto = await import("node:crypto");
    nodeCrypto.webcrypto.getRandomValues(nonce);
  } catch {
    throw new FilterError("invalid_config", "WebCrypto is not available");
  }
  return nonce;
}

function encodeHeader(algorithm: EncryptionAlgorithm, keyId: number, nonce: Uint8Array): Uint8Array {
  if (nonce.length !== NONCE_BYTES) {
    throw new FilterError("invalid_config", "nonce has a bad size");
  }
  const header = new Uint8Array(ENCRYPTION_MAGIC.length + 1 + U32_BYTES + NONCE_BYTES);
  let offset = 0;
  header.set(ENCRYPTION_MAGIC, offset);
  offset += ENCRYPTION_MAGIC.length;
  header[offset++] = algorithmId(algorithm);
  writeU32(header, offset, keyId);
  offset += U32_BYTES;
  header.set(nonce, offset);
  return header;
}

function decodeEnvelope(payload: Uint8Array): CryptoEnvelope {
  if (!startsWith(payload, ENCRYPTION_MAGIC)) {
    throw new FilterError("crypto_required_but_missing", "encrypted payload is missing");
  }
  let offset = ENCRYPTION_MAGIC.length;
  const algorithm = algorithmFromId(payload[offset++]);
  const keyId = readU32(payload, offset);
  offset += U32_BYTES;
  const nonceEnd = offset + NONCE_BYTES;
  if (nonceEnd > payload.length) {
    throw new FilterError("decrypt_failed", "encrypted payload has truncated nonce");
  }
  const nonce = payload.slice(offset, nonceEnd);
  offset = nonceEnd;
  if (offset >= payload.length) {
    throw new FilterError("decrypt_failed", "encrypted payload has no ciphertext");
  }
  return {
    algorithm,
    keyId,
    nonce,
    ciphertext: payload.slice(offset),
    header: payload.slice(0, offset)
  };
}

async function encryptPayload(
  algorithm: EncryptionAlgorithm,
  keyBytes: Uint8Array,
  nonce: Uint8Array,
  header: Uint8Array,
  payload: Uint8Array
): Promise<Uint8Array> {
  if (algorithm === "chacha20poly1305") {
    try {
      const cipher = new ChaCha20Poly1305(keyBytes);
      const sealed = cipher.seal(nonce, payload, header);
      cipher.clean();
      return sealed;
    } catch {
      throw new FilterError("encrypt_failed", "ChaCha20-Poly1305 encrypt failed");
    }
  }
  const subtle = await getSubtleCrypto();
  const key = await subtle.importKey("raw", toArrayBuffer(keyBytes), "AES-GCM", false, ["encrypt"]);
  const encrypted = await subtle.encrypt(
    { name: "AES-GCM", iv: toArrayBuffer(nonce), additionalData: toArrayBuffer(header), tagLength: 128 },
    key,
    toArrayBuffer(payload)
  );
  return new Uint8Array(encrypted);
}

async function decryptPayload(envelope: CryptoEnvelope, keyBytes: Uint8Array): Promise<Uint8Array> {
  if (envelope.algorithm === "chacha20poly1305") {
    const cipher = new ChaCha20Poly1305(keyBytes);
    const plain = cipher.open(envelope.nonce, envelope.ciphertext, envelope.header);
    cipher.clean();
    if (!plain) {
      throw new FilterError("decrypt_failed", "ChaCha20-Poly1305 decrypt failed");
    }
    return plain;
  }
  const subtle = await getSubtleCrypto();
  const key = await subtle.importKey("raw", toArrayBuffer(keyBytes), "AES-GCM", false, ["decrypt"]);
  try {
    const plain = await subtle.decrypt(
      {
        name: "AES-GCM",
        iv: toArrayBuffer(envelope.nonce),
        additionalData: toArrayBuffer(envelope.header),
        tagLength: 128
      },
      key,
      toArrayBuffer(envelope.ciphertext)
    );
    return new Uint8Array(plain);
  } catch {
    throw new FilterError("decrypt_failed", "AES-GCM decrypt failed");
  }
}

function algorithmId(algorithm: EncryptionAlgorithm): number {
  return algorithm === "chacha20poly1305" ? META_ENCRYPTION_CHACHA20_POLY1305 : META_ENCRYPTION_AES256_GCM;
}

function algorithmFromId(id: number | undefined): EncryptionAlgorithm {
  if (id === CHACHA20_POLY1305_ID) {
    return "chacha20poly1305";
  }
  if (id === AES256_GCM_ID) {
    return "aes256-gcm";
  }
  throw new FilterError("decrypt_failed", "unknown encryption algorithm");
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

async function getSubtleCrypto(): Promise<SubtleCrypto> {
  if (globalThis.crypto?.subtle) {
    return globalThis.crypto.subtle;
  }
  try {
    const nodeCrypto = await import("node:crypto");
    return nodeCrypto.webcrypto.subtle as unknown as SubtleCrypto;
  } catch {
    throw new FilterError("invalid_config", "WebCrypto subtle API is not available");
  }
}

function toArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}
