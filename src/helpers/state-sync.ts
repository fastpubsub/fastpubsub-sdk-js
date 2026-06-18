import { toBytes, utf8Decode, utf8Encode, writeU32, readU32 } from "../bytes.js";
import { StateSyncError } from "../errors.js";
import type { SharedFastPubSub } from "../client/client.js";
import type { Transport } from "../transport/types.js";

const ENVELOPE_VERSION = 1;
const ENVELOPE_HEADER_LEN = 5;

export type CleanupPolicy =
  | { readonly type: "manual" }
  | { readonly type: "afterIdle"; readonly maxAgeMs: number };

export interface LatestStateSyncOptions {
  readonly queueCapacity?: number;
  readonly cleanupPolicy?: CleanupPolicy;
}

interface StateEntry {
  readonly state: Uint8Array;
  readonly updatedAt: number;
}

interface StateEnvelope {
  readonly key: string;
  readonly state: Uint8Array;
}

/**
 * Latest state sync for one tenant and channel.
 */
export class LatestStateSync<T extends Transport = Transport> {
  private readonly states = new Map<string, StateEntry>();
  private cleanupTimer?: ReturnType<typeof setInterval>;
  private stopped = false;

  private constructor(
    private readonly client: SharedFastPubSub<T>,
    private readonly tenant: string,
    private readonly channel: string
  ) {}

  /**
   * Creates state sync on top of a shared client.
   */
  static async connect<T extends Transport>(
    client: SharedFastPubSub<T>,
    tenant: string,
    channel: string,
    options: LatestStateSyncOptions = {}
  ): Promise<LatestStateSync<T>> {
    const sync = new LatestStateSync(client, tenant, channel);
    const queue = await client.subscribe(tenant, channel, { queueCapacity: options.queueCapacity ?? 256 });
    void sync.readLoop(queue);
    const policy = options.cleanupPolicy ?? { type: "manual" as const };
    if (policy.type === "afterIdle") {
      sync.cleanupTimer = setInterval(() => {
        sync.pruneStale(policy.maxAgeMs);
      }, 1000);
    }
    return sync;
  }

  /**
   * Publishes a new state value for a key.
   */
  async push(key: string, state: Uint8Array | ArrayBuffer | ArrayBufferView | string): Promise<void> {
    await this.client.publish(this.tenant, this.channel, encodeStateEnvelope(key, toBytes(state)));
  }

  /**
   * Returns the latest state for one key.
   */
  getState(key: string): Uint8Array | undefined {
    const entry = this.states.get(key);
    return entry ? new Uint8Array(entry.state) : undefined;
  }

  /**
   * Returns a snapshot of all states.
   */
  getAllStates(): Map<string, Uint8Array> {
    const out = new Map<string, Uint8Array>();
    for (const [key, entry] of this.states) {
      out.set(key, new Uint8Array(entry.state));
    }
    return out;
  }

  /**
   * Removes stale keys.
   */
  pruneStale(maxAgeMs: number): number {
    const now = Date.now();
    let removed = 0;
    for (const [key, entry] of this.states) {
      if (now - entry.updatedAt > maxAgeMs) {
        this.states.delete(key);
        removed += 1;
      }
    }
    return removed;
  }

  /**
   * Returns number of stored keys.
   */
  len(): number {
    return this.states.size;
  }

  /**
   * Returns true when the store is empty.
   */
  isEmpty(): boolean {
    return this.states.size === 0;
  }

  /**
   * Stops background cleanup.
   */
  close(): void {
    this.stopped = true;
    if (this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
    }
  }

  private async readLoop(queue: AsyncIterable<{ payload: Uint8Array }>): Promise<void> {
    for await (const message of queue) {
      if (this.stopped) {
        break;
      }
      try {
        const envelope = decodeStateEnvelope(message.payload);
        this.states.set(envelope.key, { state: envelope.state, updatedAt: Date.now() });
      } catch {
        // Bad state envelopes are ignored, same as the Rust helper.
      }
    }
  }
}

/**
 * Encodes one state envelope.
 */
export function encodeStateEnvelope(key: string, state: Uint8Array): Uint8Array {
  if (key.length === 0) {
    throw new StateSyncError("key is empty");
  }
  const keyBytes = utf8Encode(key);
  const out = new Uint8Array(ENVELOPE_HEADER_LEN + keyBytes.length + state.length);
  out[0] = ENVELOPE_VERSION;
  writeU32(out, 1, keyBytes.length);
  out.set(keyBytes, ENVELOPE_HEADER_LEN);
  out.set(state, ENVELOPE_HEADER_LEN + keyBytes.length);
  return out;
}

/**
 * Decodes one state envelope.
 */
export function decodeStateEnvelope(payload: Uint8Array): StateEnvelope {
  if (payload.length < ENVELOPE_HEADER_LEN) {
    throw new StateSyncError("payload is too short");
  }
  if (payload[0] !== ENVELOPE_VERSION) {
    throw new StateSyncError("unsupported envelope version");
  }
  const keyLen = readU32(payload, 1);
  if (ENVELOPE_HEADER_LEN + keyLen > payload.length) {
    throw new StateSyncError("key is truncated");
  }
  const key = utf8Decode(payload.slice(ENVELOPE_HEADER_LEN, ENVELOPE_HEADER_LEN + keyLen));
  if (key.length === 0) {
    throw new StateSyncError("key is empty");
  }
  return {
    key,
    state: payload.slice(ENVELOPE_HEADER_LEN + keyLen)
  };
}
