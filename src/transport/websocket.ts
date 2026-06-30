import { toBytes, utf8Encode, viewBytes, xxHash32LengthPrefixedParts } from "../bytes.js";
import { TransportError } from "../errors.js";
import { MessageMeta, MetaWriter, SdkMessage } from "../metadata.js";
import {
  applyInboundFilters,
  applyOutboundFilters,
  applyOutboundFiltersUntil,
  defaultFilterTimerMode,
  filterTimerContext,
  type FilterRegistration,
  type FilterSendMessage,
  type FilterTimerMode
} from "../filters/index.js";
import { AsyncQueue } from "./queue.js";
import {
  decodeDeliverFrame,
  encodePublishFrame,
  formatSubscribe,
  formatUnsubscribe,
  isPongLine,
  makeRouteSubscriptionKey,
  parseErrLine,
  parseSubAckLine,
  validateChannelPattern,
  WS_PING_LINE
} from "./protocol.js";
import { LinkQuality, type LinkQualitySnapshot } from "./linkQuality.js";
import {
  defaultPublishOptions,
  defaultSubscribeOptions,
  type PublishOptions,
  type SubscribeOptions,
  type Transport,
  type TransportConnectParams,
  type WebSocketEvent,
  type WebSocketFactory,
  type WebSocketLike
} from "./types.js";

const WS_OPEN = 1;
const OVERLAP_GRACE_MS = 5000;
const OVERLAP_DEDUP_TTL_MS = OVERLAP_GRACE_MS + 1000;
const DEDUP_SEED_LO = 0x9e3779b1;
const DEDUP_SEED_HI = 0x85ebca77;

interface LocalSubscription {
  readonly tenant: string;
  readonly channelPattern: string;
  readonly queue: AsyncQueue<SdkMessage>;
}

/**
 * WebSocket transport for contract v0.1.
 *
 * You usually do not create it directly. Use `createWebSocket`.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .endpoint("wss://edge.example/ws")
 *   .build();
 *
 * await client.publish("tenant_1", "public.chat", "hello");
 * ```
 */
export class WebSocketTransport implements Transport {
  readonly kind = "websocket" as const;

  private endpoint = "";
  private accessToken = "";
  private ws: WebSocketLike | undefined;
  private connectionId = 0;
  private filters: FilterRegistration[] = [];
  private filterTimerMode: FilterTimerMode = defaultFilterTimerMode;
  private metaMode: "none" | "stages" = "none";
  private onEvent: ((event: WebSocketEvent) => void) | undefined;
  private factory: WebSocketFactory | undefined;
  private readonly subscriptions = new Map<string, LocalSubscription>();
  private readonly dedup = new Map<bigint, number>();
  private filterTimer: ReturnType<typeof setInterval> | undefined;
  private filterTimerRunning = false;
  private overlapDedupEnabled = false;
  private overlapTimer: ReturnType<typeof setTimeout> | undefined;
  private closedByUser = false;
  private reconnecting = false;
  private readonly linkQualityTracker = new LinkQuality();
  private pingTimer: ReturnType<typeof setInterval> | undefined;
  private pingIntervalSec: 1 | 3 | 5 | undefined;

  /**
   * Opens the WebSocket connection.
   *
   * The builder usually calls this method.
   */
  async connect(endpoint: string, params: TransportConnectParams): Promise<void> {
    this.endpoint = endpoint;
    this.accessToken = params.accessToken;
    this.filters = params.filters ? [...params.filters] : [];
    this.filterTimerMode = params.filterTimerMode ?? defaultFilterTimerMode;
    this.metaMode = params.metaMode ?? "none";
    this.onEvent = params.onWebSocketEvent;
    this.factory = params.webSocketFactory;
    this.pingIntervalSec = normalizePingInterval(params.pingIntervalSec);
    this.closedByUser = false;
    await this.openSocket(false);
    this.startFilterTimer();
    this.startPingTimer();
  }

  /**
   * Snapshot of WebSocket link quality (PING/PONG).
   */
  linkQuality(windowSec = 30): LinkQualitySnapshot {
    return this.linkQualityTracker.snapshot(windowSec);
  }

  /**
   * Publishes one payload.
   *
   * Success means that the transport accepted the message locally and sent it to the socket.
   */
  async publish(tenant: string, channel: string, payload: Uint8Array, options: PublishOptions = {}): Promise<void> {
    const socket = this.requireOpenSocket();
    const delivery = options.delivery ?? defaultPublishOptions.delivery;
    const ctx = { tenant, channel };
    const meta = new MetaWriter();
    const payloads = await applyOutboundFilters(this.filters, ctx, payload, meta);
    for (const item of payloads) {
      socket.send(encodePublishFrame(tenant, channel, item, delivery));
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
    validateChannelPattern(channelPattern);
    const key = makeRouteSubscriptionKey(tenant, channelPattern);
    if (this.subscriptions.has(key)) {
      throw new TransportError("duplicate_subscription", "subscription with this tenant and pattern already exists");
    }
    const queue = new AsyncQueue<SdkMessage>(options.queueCapacity ?? defaultSubscribeOptions.queueCapacity);
    this.subscriptions.set(key, { tenant, channelPattern, queue });
    this.requireOpenSocket().send(formatSubscribe(tenant, channelPattern));
    return queue;
  }

  /**
   * Removes one subscription.
   */
  async unsubscribe(tenant: string, channelPattern: string): Promise<void> {
    const key = makeRouteSubscriptionKey(tenant, channelPattern);
    const sub = this.subscriptions.get(key);
    if (sub) {
      sub.queue.close();
      this.subscriptions.delete(key);
    }
    this.requireOpenSocket().send(formatUnsubscribe(tenant, channelPattern));
  }

  /**
   * Closes the transport and local subscription queues.
   */
  close(): void {
    this.closedByUser = true;
    this.stopFilterTimer();
    this.disableOverlapDedup();
    for (const sub of this.subscriptions.values()) {
      sub.queue.close();
    }
    this.subscriptions.clear();
    this.ws?.close();
    this.ws = undefined;
  }

  private requireOpenSocket(): WebSocketLike {
    const socket = this.ws;
    if (!socket || socket.readyState !== WS_OPEN) {
      throw new TransportError("not_connected", "transport is not connected");
    }
    return socket;
  }

  private async openSocket(isReconnect: boolean): Promise<void> {
    const socket = await createSocket(this.endpoint, this.accessToken, this.factory);
    this.connectionId += 1;
    const currentId = this.connectionId;
    this.ws = socket;
    socket.binaryType = "arraybuffer";
    this.attachSocket(socket, currentId);
    await waitForOpen(socket);
    if (isReconnect) {
      for (const sub of this.subscriptions.values()) {
        socket.send(formatSubscribe(sub.tenant, sub.channelPattern));
      }
      this.enableOverlapDedup();
      this.emit({ type: "reconnectReady" });
    }
  }

  private attachSocket(socket: WebSocketLike, connectionId: number): void {
    addSocketListener(socket, "message", (event) => {
      void this.handleMessage(connectionId, event);
    });
    addSocketListener(socket, "close", () => {
      if (!this.closedByUser && this.ws === socket) {
        void this.reconnectLoop();
      }
    });
    addSocketListener(socket, "error", (event) => {
      this.emit({
        type: "error",
        error: { type: "read", connectionId, message: eventToMessage(event) }
      });
    });
  }

  private async reconnectLoop(): Promise<void> {
    if (this.reconnecting || this.closedByUser) {
      return;
    }
    this.reconnecting = true;
    this.emit({ type: "reconnectStarted" });
    let delayMs = 100;
    while (!this.closedByUser) {
      try {
        await sleep(delayMs);
        await this.openSocket(true);
        this.reconnecting = false;
        return;
      } catch (error) {
        this.emit({
          type: "error",
          error: { type: "reconnect", connectionId: this.connectionId, message: errorToMessage(error) }
        });
        delayMs = Math.min(delayMs * 2, 2000);
      }
    }
    this.reconnecting = false;
  }

  private async handleMessage(connectionId: number, event: unknown): Promise<void> {
    const data = messageData(event);
    if (typeof data === "string") {
      this.handleText(data);
      return;
    }
    try {
      await this.handleBinary(connectionId, viewBytes(data));
    } catch (error) {
      this.emit({
        type: "error",
        error: { type: "decode", message: errorToMessage(error) }
      });
    }
  }

  private handleText(text: string): void {
    if (isPongLine(text)) {
      const rttMs = this.linkQualityTracker.recordPong();
      if (rttMs !== undefined) {
        this.emit({ type: "rttMeasured", rttMs });
      }
      return;
    }
    const serverError = parseErrLine(text);
    if (serverError !== undefined) {
      this.emit({ type: "error", error: { type: "server", message: serverError } });
      return;
    }
    const ack = parseSubAckLine(text);
    if (!ack) {
      return;
    }
    if (ack.kind === "sub") {
      this.emit({ type: "subscriptionConfirmed", tenant: ack.tenant, channelPattern: ack.channelPattern });
    } else {
      this.emit({ type: "unsubscriptionConfirmed", tenant: ack.tenant, channelPattern: ack.channelPattern });
    }
  }

  private async handleBinary(connectionId: number, data: Uint8Array): Promise<void> {
    const deliver = decodeDeliverFrame(data);
    if (deliver.matchedPatterns.length === 0) {
      this.emit({ type: "error", error: { type: "emptyDelivery", tenant: deliver.tenant, channel: deliver.channel } });
      return;
    }
    const notices: Array<{ level: "info" | "warning"; message: string }> = [];
    const ctx = {
      tenant: deliver.tenant,
      channel: deliver.channel,
      emitFilterNotice: (notice: { level: "info" | "warning"; message: string }) => {
        notices.push(notice);
      }
    };
    const meta = new MetaWriter();
    let result: Awaited<ReturnType<typeof applyInboundFilters>>;
    try {
      result = await applyInboundFilters(this.filters, ctx, deliver.payload, meta);
    } catch (error) {
      this.emit({ type: "error", error: { type: "inboundFilter", message: errorToMessage(error) } });
      return;
    }
    for (const notice of notices) {
      this.emit({ type: "filterNotice", level: notice.level, message: notice.message });
    }
    for (const message of result.messages) {
      await this.publish(message.tenant, message.channel, message.payload);
    }
    if (result.payloads.length === 0) {
      return;
    }
    const dedupPayload = result.payloads.length === 1 ? result.payloads[0]! : deliver.payload;
    if (this.isDuplicate(deliver.tenant, deliver.channel, dedupPayload)) {
      this.emit({ type: "duplicateDropped" });
      return;
    }
    const missing: string[] = [];
    for (const pattern of deliver.matchedPatterns) {
      const key = makeRouteSubscriptionKey(deliver.tenant, pattern);
      const sub = this.subscriptions.get(key);
      if (!sub) {
        missing.push(pattern);
        continue;
      }
      for (const payload of result.payloads) {
        const sdkMessage = new SdkMessage({
          tenant: deliver.tenant,
          channel: deliver.channel,
          matchedPattern: pattern,
          receivedAt: new Date(),
          payload,
          meta: this.metaMode === "stages" ? meta.finish() : MessageMeta.none()
        });
        if (!sub.queue.push(sdkMessage)) {
          this.emit({
            type: "error",
            error: { type: "subscriptionQueueFull", tenant: deliver.tenant, channelPattern: pattern }
          });
        }
      }
    }
    if (missing.length > 0) {
      this.emit({ type: "error", error: { type: "missingSubscription", tenant: deliver.tenant, channelPatterns: missing } });
    }
    void connectionId;
    void this.filterTimerMode;
  }

  private isDuplicate(tenant: string, channel: string, payload: Uint8Array): boolean {
    if (!this.overlapDedupEnabled) {
      return false;
    }
    const now = Date.now();
    for (const [key, expiresAt] of this.dedup) {
      if (expiresAt <= now) {
        this.dedup.delete(key);
      }
    }
    const key = overlapDedupKey(tenant, channel, payload);
    if (this.dedup.has(key)) {
      return true;
    }
    this.dedup.set(key, now + OVERLAP_DEDUP_TTL_MS);
    return false;
  }

  private startFilterTimer(): void {
    this.stopFilterTimer();
    const intervalMs = filterTimerContext(this.filterTimerMode).intervalMs;
    this.filterTimer = setInterval(() => {
      void this.tickFilterTimer();
    }, intervalMs);
    (this.filterTimer as { unref?: () => void }).unref?.();
  }

  private stopFilterTimer(): void {
    if (this.filterTimer) {
      clearInterval(this.filterTimer);
      this.filterTimer = undefined;
    }
    this.filterTimerRunning = false;
  }

  private async tickFilterTimer(): Promise<void> {
    if (this.filterTimerRunning || this.closedByUser) {
      return;
    }
    this.filterTimerRunning = true;
    try {
      const ctx = filterTimerContext(this.filterTimerMode);
      for (let index = 0; index < this.filters.length; index += 1) {
        const registration = this.filters[index];
        const onTimer = registration?.filter.onTimer;
        if (!registration || !onTimer) {
          continue;
        }
        let messages: FilterSendMessage[];
        try {
          messages = await onTimer.call(registration.filter, ctx);
        } catch (error) {
          this.emit({
            type: "error",
            error: { type: "transport", operation: "filter_timer", message: errorToMessage(error) }
          });
          continue;
        }
        for (const message of messages) {
          await this.publishTimerMessage(index, message);
        }
      }
    } finally {
      this.filterTimerRunning = false;
    }
  }

  private async publishTimerMessage(endIndex: number, message: FilterSendMessage): Promise<void> {
    const socket = this.ws;
    if (!socket || socket.readyState !== WS_OPEN) {
      return;
    }
    const meta = new MetaWriter();
    const ctx = { tenant: message.tenant, channel: message.channel };
    try {
      const payloads = await applyOutboundFiltersUntil(this.filters, endIndex, ctx, message.payload, meta);
      for (const payload of payloads) {
        socket.send(encodePublishFrame(message.tenant, message.channel, payload, "broadcast"));
      }
    } catch (error) {
      this.emit({
        type: "error",
        error: { type: "transport", operation: "publish_until_filter_index", message: errorToMessage(error) }
      });
    }
  }

  private enableOverlapDedup(): void {
    this.disableOverlapDedup();
    this.overlapDedupEnabled = true;
    this.overlapTimer = setTimeout(() => {
      this.disableOverlapDedup();
    }, OVERLAP_GRACE_MS);
  }

  private disableOverlapDedup(): void {
    this.overlapDedupEnabled = false;
    this.dedup.clear();
    if (this.overlapTimer) {
      clearTimeout(this.overlapTimer);
      this.overlapTimer = undefined;
    }
  }

  private emit(event: WebSocketEvent): void {
    this.onEvent?.(event);
  }

  private startPingTimer(): void {
    this.stopPingTimer();
    if (!this.pingIntervalSec) {
      return;
    }
    const intervalMs = this.pingIntervalSec * 1000;
    this.pingTimer = setInterval(() => {
      void this.maybeSendPing();
    }, intervalMs);
  }

  private stopPingTimer(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = undefined;
    }
  }

  private async maybeSendPing(): Promise<void> {
    const socket = this.ws;
    if (!socket || socket.readyState !== WS_OPEN) {
      return;
    }
    if (!this.linkQualityTracker.beginPing()) {
      this.linkQualityTracker.expirePending(10_000);
      return;
    }
    try {
      socket.send(WS_PING_LINE);
    } catch (error) {
      this.linkQualityTracker.expirePending(0);
      this.emit({
        type: "error",
        error: { type: "transport", operation: "ping", message: errorToMessage(error) }
      });
    }
  }
}

function normalizePingInterval(value: number | undefined): 1 | 3 | 5 | undefined {
  if (value === 1 || value === 3 || value === 5) {
    return value;
  }
  return undefined;
}

function overlapDedupKey(tenant: string, channel: string, payload: Uint8Array): bigint {
  const parts = [utf8Encode(tenant), utf8Encode(channel), payload];
  const lo = xxHash32LengthPrefixedParts(parts, DEDUP_SEED_LO);
  const hi = xxHash32LengthPrefixedParts(parts, DEDUP_SEED_HI);
  return (BigInt(hi) << 32n) | BigInt(lo);
}

async function createSocket(endpoint: string, accessToken: string, factory?: WebSocketFactory): Promise<WebSocketLike> {
  const protocols = ["llps.v1", `at.${accessToken}`];
  if (factory) {
    return factory(endpoint, protocols, accessToken);
  }
  const BrowserWebSocket = globalThis.WebSocket;
  if (BrowserWebSocket) {
    return new BrowserWebSocket(endpoint, protocols);
  }
  const importer = new Function("name", "return import(name)") as (name: string) => Promise<{ WebSocket: new (...args: unknown[]) => WebSocketLike }>;
  const mod = await importer("ws");
  return new mod.WebSocket(endpoint, protocols, {
    headers: { Authorization: `Bearer ${accessToken}` }
  });
}

function addSocketListener(socket: WebSocketLike, type: string, listener: (event: unknown) => void): void {
  if (socket.addEventListener) {
    socket.addEventListener(type, listener);
    return;
  }
  socket.on?.(type, listener);
}

function waitForOpen(socket: WebSocketLike): Promise<void> {
  if (socket.readyState === WS_OPEN) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    const onOpen = (): void => {
      cleanup();
      resolve();
    };
    const onError = (event: unknown): void => {
      cleanup();
      reject(new TransportError("connect_failed", eventToMessage(event)));
    };
    const cleanup = (): void => {
      socket.removeEventListener?.("open", onOpen);
      socket.removeEventListener?.("error", onError);
      socket.off?.("open", onOpen);
      socket.off?.("error", onError);
    };
    addSocketListener(socket, "open", onOpen);
    addSocketListener(socket, "error", onError);
  });
}

function messageData(event: unknown): string | Uint8Array | ArrayBuffer | ArrayBufferView {
  if (typeof event === "object" && event !== null && "data" in event) {
    const data = (event as { data: unknown }).data;
    if (typeof data === "string" || data instanceof ArrayBuffer || ArrayBuffer.isView(data)) {
      return data;
    }
  }
  if (typeof event === "string" || event instanceof ArrayBuffer || ArrayBuffer.isView(event)) {
    return event;
  }
  if (Array.isArray(event) && event.length > 0) {
    return toBytes(event[0] as Uint8Array);
  }
  throw new Error("unsupported WebSocket message data");
}

function eventToMessage(event: unknown): string {
  if (event instanceof Error) {
    return event.message;
  }
  if (typeof event === "string") {
    return event;
  }
  return "WebSocket event";
}

function errorToMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}
