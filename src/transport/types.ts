import type { SdkMessage } from "../metadata.js";
import type { FilterRegistration, FilterTimerMode } from "../filters/index.js";
import type { AsyncQueue } from "./queue.js";

/**
 * SDK transport type.
 */
export type TransportKind = "websocket" | "webtransport";

/**
 * Publish delivery mode.
 */
export type PublishDeliveryMode = "broadcast" | "deliverOneLowLatency" | "deliverOneRandom";

/**
 * Publish options.
 *
 * @example
 * ```ts
 * await client.publishWithOptions("tenant_1", "public.chat", "hello", {
 *   delivery: "broadcast"
 * });
 * ```
 */
export interface PublishOptions {
  readonly delivery?: PublishDeliveryMode;
}

/**
 * Subscribe options.
 *
 * `queueCapacity` sets the local message queue size.
 *
 * @example
 * ```ts
 * const queue = await client.subscribe("tenant_1", "public.#", {
 *   queueCapacity: 512
 * });
 * ```
 */
export interface SubscribeOptions {
  readonly queueCapacity?: number;
}

/**
 * Transport connection parameters.
 *
 * Users normally do not create this object by hand. The builder creates it.
 */
export interface TransportConnectParams {
  readonly filters?: FilterRegistration[];
  readonly filterTimerMode?: FilterTimerMode;
  readonly metaMode?: "none" | "stages";
  readonly accessToken: string;
  readonly onWebSocketEvent?: (event: WebSocketEvent) => void;
  readonly webSocketFactory?: WebSocketFactory;
  /** WS ping interval: 1, 3, or 5 seconds. */
  readonly pingIntervalSec?: 1 | 3 | 5;
}

/**
 * Common transport contract.
 *
 * Users normally work through `FastPubSub`, not this interface directly.
 * Direct transport usage is useful for tests or custom integration.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .endpoint("wss://edge.example/ws")
 *   .build();
 *
 * await client.publish("tenant_1", "public.chat", "hello");
 * const queue = await client.subscribe("tenant_1", "public.#");
 * ```
 */
export interface Transport {
  readonly kind: TransportKind;
  connect(endpoint: string, params: TransportConnectParams): Promise<void>;
  publish(tenant: string, channel: string, payload: Uint8Array, options?: PublishOptions): Promise<void>;
  subscribe(tenant: string, channelPattern: string, options?: SubscribeOptions): Promise<AsyncQueue<SdkMessage>>;
  unsubscribe(tenant: string, channelPattern: string): Promise<void>;
  close(): void;
}

/**
 * Minimal WebSocket-like object.
 *
 * It can be used in tests to provide a fake socket.
 */
export interface WebSocketLike {
  binaryType?: string;
  readonly readyState: number;
  send(data: string | Uint8Array): void;
  close(code?: number, reason?: string): void;
  addEventListener?: (type: string, listener: (event: unknown) => void) => void;
  removeEventListener?: (type: string, listener: (event: unknown) => void) => void;
  on?: (type: string, listener: (...args: unknown[]) => void) => void;
  off?: (type: string, listener: (...args: unknown[]) => void) => void;
}

/**
 * WebSocket factory.
 *
 * Use it in tests or when WebSocket must be created in a custom way.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .webSocketFactory((url, protocols) => new WebSocket(url, protocols))
 *   .build();
 * ```
 */
export type WebSocketFactory = (url: string, protocols: string[], accessToken: string) => WebSocketLike;

/**
 * Subscribe or unsubscribe acknowledgement from the wire protocol.
 */
export type SubWireAck =
  | { readonly kind: "sub"; readonly tenant: string; readonly channelPattern: string }
  | { readonly kind: "unsub"; readonly tenant: string; readonly channelPattern: string };

/**
 * WebSocket transport events.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .onWebSocketEvent((event) => {
 *     if (event.type === "reconnectReady") {
 *       console.log("connection is ready again");
 *     }
 *   })
 *   .build();
 * ```
 */
export type WebSocketEvent =
  | { readonly type: "error"; readonly error: WebSocketError }
  | { readonly type: "filterNotice"; readonly level: "info" | "warning"; readonly message: string }
  | { readonly type: "reconnectStarted" }
  | { readonly type: "reconnectReady" }
  | { readonly type: "subscriptionConfirmed"; readonly tenant: string; readonly channelPattern: string }
  | { readonly type: "unsubscriptionConfirmed"; readonly tenant: string; readonly channelPattern: string }
  | { readonly type: "duplicateDropped" }
  | { readonly type: "rttMeasured"; readonly rttMs: number };

/**
 * Error or warning from the WebSocket transport.
 */
export type WebSocketError =
  | { readonly type: "server"; readonly message: string }
  | { readonly type: "reconnect"; readonly connectionId: number; readonly message: string }
  | { readonly type: "read"; readonly connectionId: number; readonly message: string }
  | { readonly type: "transport"; readonly operation: string; readonly message: string }
  | { readonly type: "decode"; readonly message: string }
  | { readonly type: "inboundFilter"; readonly message: string }
  | { readonly type: "subscriptionQueueFull"; readonly tenant: string; readonly channelPattern: string }
  | { readonly type: "missingSubscription"; readonly tenant: string; readonly channelPatterns: string[] }
  | { readonly type: "emptyDelivery"; readonly tenant: string; readonly channel: string };

export const defaultSubscribeOptions: Required<SubscribeOptions> = {
  queueCapacity: 256
};

export const defaultPublishOptions: Required<PublishOptions> = {
  delivery: "broadcast"
};
