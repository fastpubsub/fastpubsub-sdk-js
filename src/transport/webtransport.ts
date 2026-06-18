import { TransportError } from "../errors.js";
import type { SdkMessage } from "../metadata.js";
import { AsyncQueue } from "./queue.js";
import type { PublishOptions, SubscribeOptions, Transport, TransportConnectParams } from "./types.js";

/**
 * WebTransport API placeholder.
 *
 * WebTransport is not implemented in contract v0.1 yet. The class stays in
 * the public API so the SDK shape matches the Rust SDK and future work does
 * not break user code.
 *
 * @example
 * ```ts
 * const builder = createWebTransport("globaltest", "AT_token");
 * // For now, build fails with an unsupported error.
 * ```
 */
export class WebTransport implements Transport {
  readonly kind = "webtransport" as const;

  async connect(_endpoint: string, _params: TransportConnectParams): Promise<void> {
    throw new TransportError("unsupported", "WebTransport is not implemented in contract v0.1");
  }

  async publish(_tenant: string, _channel: string, _payload: Uint8Array, _options: PublishOptions = {}): Promise<void> {
    throw new TransportError("unsupported", "WebTransport is not implemented in contract v0.1");
  }

  async subscribe(_tenant: string, _channelPattern: string, _options: SubscribeOptions = {}): Promise<AsyncQueue<SdkMessage>> {
    throw new TransportError("unsupported", "WebTransport is not implemented in contract v0.1");
  }

  async unsubscribe(_tenant: string, _channelPattern: string): Promise<void> {
    throw new TransportError("unsupported", "WebTransport is not implemented in contract v0.1");
  }

  close(): void {
    // Nothing is open in the placeholder.
  }
}
