import { toBytes } from "../bytes.js";
import { BuildError, PublishError } from "../errors.js";
import { FilterRegistration, defaultFilterTimerMode, type Filter, type FilterTimerMode } from "../filters/index.js";
import type { MetaMode, SdkMessage } from "../metadata.js";
import { WebSocketTransport } from "../transport/websocket.js";
import type { LinkQualitySnapshot } from "../transport/linkQuality.js";
import { WebTransport } from "../transport/webtransport.js";
import type {
  PublishOptions,
  SubscribeOptions,
  Transport,
  TransportConnectParams,
  WebSocketEvent,
  WebSocketFactory
} from "../transport/types.js";
import { AsyncQueue } from "../transport/queue.js";
import { ping, type EdgeCandidate, type SelectedEdge } from "./discovery.js";
import type { HttpClientConfig } from "./http.js";
import { SubscriptionRegistry, SubscriptionSpec } from "./subscriptions.js";

/** Selected transport endpoints supplied by a discovery-aware session. */
export interface ResolvedTransportEndpoint {
  readonly endpoint: string;
  readonly apiBase: string;
}

/**
 * Builds a fallback WebSocket URL from the overlay name.
 *
 * Application code should use `open(overlay).webSocket(token).build()` so the
 * session can resolve a real edge automatically.
 */
export function overlayNetworkEndpoint(overlay: string): string {
  return `wss://${overlay}.fastpubsub.invalid/ws`;
}

/**
 * Builder for one SDK client.
 *
 * Use it to set filters, filter timer, and event handler. A builder returned
 * by `FastPubSubSession.webSocket()` resolves its endpoint during `build()`.
 *
 * @example
 * ```ts
 * const session = open("globaltest");
 * const client = await session.webSocket("AT_token")
 *   .addFilter("tenant_1", "public.", new CompressedFilter())
 *   .build();
 * ```
 */
export class FastPubSubBuilder<T extends Transport = Transport> {
  private endpointValue?: string;
  private apiBaseValue?: string;
  private readonly filtersValue: FilterRegistration[] = [];
  private filterTimerModeValue: FilterTimerMode = defaultFilterTimerMode;
  private metaModeValue: MetaMode = "none";
  private onWebSocketEventValue: ((event: WebSocketEvent) => void) | undefined;
  private httpConfigValue: HttpClientConfig | undefined;
  private webSocketFactoryValue: WebSocketFactory | undefined;
  private endpointResolverValue: (() => Promise<ResolvedTransportEndpoint>) | undefined;
  private pingIntervalSecValue: 1 | 3 | 5 | undefined;

  constructor(
    private readonly overlay: string,
    private readonly accessToken: string,
    private readonly transportFactory: () => T
  ) {}

  /**
   * Sets an explicit transport endpoint.
   */
  endpoint(url: string): this {
    this.endpointValue = url;
    return this;
  }

  /**
   * Defers endpoint resolution until `build()`.
   *
   * @internal Used by `FastPubSubSession`; applications normally should not
   * need to set an edge endpoint themselves.
   */
  resolveEndpoint(resolver: () => Promise<ResolvedTransportEndpoint>): this {
    this.endpointResolverValue = resolver;
    return this;
  }

  /**
   * Sets REST API base URL.
   */
  apiBase(url: string): this {
    this.apiBaseValue = url;
    return this;
  }

  /**
   * Stores HTTP settings for REST helpers.
   */
  httpConfig(config: HttpClientConfig): this {
    this.httpConfigValue = config;
    return this;
  }

  /**
   * Adds a filter for an exact tenant and static channel prefix.
   *
   * @example
   * ```ts
   * builder.addFilter("tenant_1", "private.", new EncryptionFilter(keys));
   * ```
   */
  addFilter(tenant: string, prefix: string, filter: Filter): this {
    this.filtersValue.push(new FilterRegistration(tenant, prefix, filter));
    return this;
  }

  /**
   * Sets the filter timer rate.
   *
   * The timer is used by filters that send messages later.
   */
  filterTimerMode(mode: FilterTimerMode): this {
    this.filterTimerModeValue = mode;
    return this;
  }

  /**
   * Sets metadata mode.
   */
  metaMode(mode: MetaMode): this {
    this.metaModeValue = mode;
    return this;
  }

  /**
   * Receives WebSocket transport events.
   */
  onWebSocketEvent(handler: (event: WebSocketEvent) => void): this {
    this.onWebSocketEventValue = handler;
    return this;
  }

  /**
   * WS PING interval in seconds: 1, 3, or 5.
   */
  pingIntervalSec(seconds: 1 | 3 | 5): this {
    this.pingIntervalSecValue = seconds;
    return this;
  }

  /**
   * Overrides WebSocket creation.
   *
   * This is useful for tests or custom integration.
   */
  webSocketFactory(factory: WebSocketFactory): this {
    this.webSocketFactoryValue = factory;
    return this;
  }

  /**
   * Connects the transport and returns a ready client.
   */
  async build(): Promise<FastPubSub<T>> {
    let endpoint = this.endpointValue;
    let apiBase = this.apiBaseValue;
    if (!endpoint && this.endpointResolverValue) {
      const resolved = await this.endpointResolverValue();
      endpoint = resolved.endpoint;
      apiBase ??= resolved.apiBase;
    }
    endpoint ??= overlayNetworkEndpoint(this.overlay);
    apiBase ??= `https://${this.overlay}.fastpubsub.com`;
    const transport = this.transportFactory();
    const params: TransportConnectParams = {
      filters: this.filtersValue,
      filterTimerMode: this.filterTimerModeValue,
      metaMode: this.metaModeValue,
      accessToken: this.accessToken,
      ...(this.onWebSocketEventValue ? { onWebSocketEvent: this.onWebSocketEventValue } : {}),
      ...(this.webSocketFactoryValue ? { webSocketFactory: this.webSocketFactoryValue } : {}),
      ...(this.pingIntervalSecValue ? { pingIntervalSec: this.pingIntervalSecValue } : {})
    };
    try {
      await transport.connect(endpoint, params);
    } catch (error) {
      throw new BuildError(error instanceof Error ? error.message : String(error));
    }
    return new FastPubSub(transport, this.overlay, apiBase, this.httpConfigValue);
  }
}

/**
 * Ready SDK client.
 *
 * The app uses it to publish messages, subscribe to channels, and close
 * the connection.
 */
export class FastPubSub<T extends Transport = Transport> {
  private readonly registry: SubscriptionRegistry;

  constructor(
    private readonly transport: T,
    private readonly overlay: string,
    private readonly apiBaseValue: string,
    private readonly httpConfigValue: HttpClientConfig = {}
  ) {
    this.registry = new SubscriptionRegistry();
  }

  /**
   * Returns overlay network name.
   */
  overlayNetworkName(): string {
    return this.overlay;
  }

  /**
   * Returns REST API base URL.
   */
  apiBase(): string {
    return this.apiBaseValue;
  }

  /**
   * Calls GET /ping on the selected edge.
   */
  async ping(): Promise<void> {
    await ping(this.apiBaseValue, this.httpConfigValue);
  }

  /**
   * WebSocket link quality from PING/PONG (WebSocket transport only).
   */
  linkQuality(windowSec = 30): LinkQualitySnapshot {
    if (this.transport.kind !== "websocket") {
      return { lastRttMs: undefined, medianRttMs: undefined };
    }
    return (this.transport as unknown as WebSocketTransport).linkQuality(windowSec);
  }

  /**
   * Publishes a payload with default options.
   *
   * @example
   * ```ts
   * await client.publish("tenant_1", "public.chat", "hello");
   * ```
   */
  async publish(tenant: string, channel: string, payload: Uint8Array | ArrayBuffer | ArrayBufferView | string): Promise<void> {
    await this.publishWithOptions(tenant, channel, payload, {});
  }

  /**
   * Publishes a payload with explicit options.
   */
  async publishWithOptions(
    tenant: string,
    channel: string,
    payload: Uint8Array | ArrayBuffer | ArrayBufferView | string,
    options: PublishOptions
  ): Promise<void> {
    try {
      await this.transport.publish(tenant, channel, toBytes(payload), options);
    } catch (error) {
      throw new PublishError(error instanceof Error ? error.message : String(error));
    }
  }

  /**
   * Subscribes to one channel pattern.
   *
   * @example
   * ```ts
   * const queue = await client.subscribe("tenant_1", "public.#");
   * const message = await queue.recv();
   * ```
   */
  async subscribe(tenant: string, channelPattern: string, options: SubscribeOptions = {}): Promise<AsyncQueue<SdkMessage>> {
    const queue = await this.transport.subscribe(tenant, channelPattern, options);
    this.registry.insert(new SubscriptionSpec(tenant, channelPattern, options));
    return queue;
  }

  /**
   * Removes one subscription.
   */
  async unsubscribe(tenant: string, channelPattern: string): Promise<void> {
    await this.transport.unsubscribe(tenant, channelPattern);
    this.registry.remove(tenant, channelPattern);
  }

  /**
   * Returns active subscriptions.
   */
  subscriptions(): SubscriptionSpec[] {
    return this.registry.subscriptions();
  }

  /**
   * Returns the subscription registry.
   */
  subscriptionRegistry(): SubscriptionRegistry {
    return this.registry;
  }

  /**
   * Returns a cloneable shared handle.
   */
  intoShared(): SharedFastPubSub<T> {
    return new SharedFastPubSub(this);
  }

  /**
   * Closes the transport.
   */
  close(): void {
    this.transport.close();
  }
}

/**
 * Small shared handle around one client.
 *
 * In TypeScript this is a thin wrapper around the client.
 */
export class SharedFastPubSub<T extends Transport = Transport> {
  constructor(private readonly client: FastPubSub<T>) {}

  /**
   * Publishes a payload.
   */
  async publish(tenant: string, channel: string, payload: Uint8Array | ArrayBuffer | ArrayBufferView | string): Promise<void> {
    await this.client.publish(tenant, channel, payload);
  }

  /**
   * Publishes a payload with options.
   */
  async publishWithOptions(
    tenant: string,
    channel: string,
    payload: Uint8Array | ArrayBuffer | ArrayBufferView | string,
    options: PublishOptions
  ): Promise<void> {
    await this.client.publishWithOptions(tenant, channel, payload, options);
  }

  /**
   * Subscribes by pattern.
   */
  async subscribe(tenant: string, channelPattern: string, options: SubscribeOptions = {}): Promise<AsyncQueue<SdkMessage>> {
    return this.client.subscribe(tenant, channelPattern, options);
  }

  /**
   * Removes one subscription.
   */
  async unsubscribe(tenant: string, channelPattern: string): Promise<void> {
    await this.client.unsubscribe(tenant, channelPattern);
  }
}

/**
 * Starts the WebSocket builder chain.
 *
 * This is the main way to create an SDK client for Node.js or a browser.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .endpoint("wss://edge.example/ws")
 *   .build();
 * ```
 */
export function createWebSocket(overlayNetworkName: string, accessToken: string): FastPubSubBuilder<WebSocketTransport> {
  return new FastPubSubBuilder(overlayNetworkName, accessToken, () => new WebSocketTransport());
}

/**
 * Starts the WebTransport builder chain.
 *
 * WebTransport is a contract v0.1 placeholder for now.
 */
export function createWebTransport(overlayNetworkName: string, accessToken: string): FastPubSubBuilder<WebTransport> {
  return new FastPubSubBuilder(overlayNetworkName, accessToken, () => new WebTransport());
}

export type { EdgeCandidate, SelectedEdge };
export const create_web_socket = createWebSocket;
export const create_web_transport = createWebTransport;
export const overlay_network_endpoint = overlayNetworkEndpoint;
