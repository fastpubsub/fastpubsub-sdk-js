import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  createWebSocket,
  decodePublishFrame,
  encodeDeliverFrameForTest,
  LatestOnlyFilter,
  open,
  type Filter,
  type FilterInboundResult,
  type FilterSendMessage,
  type FilterTimerContext,
  type RouteContext,
  type WebSocketEvent,
  type WebSocketLike
} from "../src/index.js";

class FakeSocket implements WebSocketLike {
  binaryType?: string;
  readyState = 0;
  readonly sent: Array<string | Uint8Array> = [];
  private readonly listeners = new Map<string, Array<(event: unknown) => void>>();

  constructor() {
    setTimeout(() => {
      this.readyState = 1;
      this.emit("open", {});
    }, 0);
  }

  send(data: string | Uint8Array): void {
    this.sent.push(data);
  }

  close(): void {
    this.readyState = 3;
    this.emit("close", {});
  }

  addEventListener(type: string, listener: (event: unknown) => void): void {
    const list = this.listeners.get(type) ?? [];
    list.push(listener);
    this.listeners.set(type, list);
  }

  removeEventListener(type: string, listener: (event: unknown) => void): void {
    const list = this.listeners.get(type) ?? [];
    this.listeners.set(
      type,
      list.filter((item) => item !== listener)
    );
  }

  emitBinary(data: Uint8Array): void {
    this.emit("message", { data });
  }

  emitText(data: string): void {
    this.emit("message", { data });
  }

  private emit(type: string, event: unknown): void {
    const list = this.listeners.get(type) ?? [];
    for (const listener of list) {
      listener(event);
    }
  }
}

class AppendOutboundFilter implements Filter {
  constructor(private readonly value: number) {}

  outbound(_ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    return [new Uint8Array([...payload, this.value])];
  }
}

class OneShotTimerFilter implements Filter {
  private sent = false;

  constructor(private readonly message: FilterSendMessage) {}

  onTimer(_ctx: FilterTimerContext): FilterSendMessage[] {
    if (this.sent) {
      return [];
    }
    this.sent = true;
    return [this.message];
  }

  outbound(_ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    return [new Uint8Array([...payload, 9])];
  }
}

class ReplyFilter implements Filter {
  inbound(ctx: RouteContext, payload: Uint8Array): FilterInboundResult {
    return {
      payloads: [payload],
      messages: [{ tenant: ctx.tenant, channel: "public.reply", payload: new Uint8Array([7]) }]
    };
  }
}

class ThrowInboundFilter implements Filter {
  inbound(_ctx: RouteContext, _payload: Uint8Array): FilterInboundResult {
    throw new Error("filter boom");
  }
}

describe("WebSocketTransport", () => {
  it("resolves an edge automatically when a session builder is built", async () => {
    const socket = new FakeSocket();
    const session = open("globaltest", {
      fetchImpl: async (url: string | URL | Request, init?: RequestInit) => {
        const value = String(url);
        if (isBootstrapRequest(value, "https://globaltest.fastpubsub.workers.dev/", init)) {
          return new Response(JSON.stringify({ edges: ["fra.test"] }), { status: 200 });
        }
        assertPingRequest(value, "https://fra.test/ping", init);
        return new Response("pong", { status: 200 });
      }
    });

    const client = await session
      .webSocket("AT_token")
      .webSocketFactory((url) => {
        assert.equal(url, "wss://fra.test/ws");
        return socket;
      })
      .build();

    assert.equal(client.apiBase(), "https://fra.test");
    client.close();
  });

  it("subscribes and delivers inbound messages", async () => {
    const socket = new FakeSocket();
    const client = await createWebSocket("globaltest", "AT_token")
      .endpoint("wss://edge.test/ws")
      .webSocketFactory(() => socket)
      .build();

    const queue = await client.subscribe("t1", "public.#");
    assert.equal(socket.sent[0], "SUB:t1:public.#");

    socket.emitBinary(
      encodeDeliverFrameForTest({
        tenant: "t1",
        channel: "public.chat",
        payload: new Uint8Array([1, 2, 3]),
        matchedPatterns: ["public.#"]
      })
    );

    const message = await queue.recv();

    assert.equal(message?.tenant, "t1");
    assert.equal(message?.channel, "public.chat");
    assert.equal(message?.matchedPattern, "public.#");
    assert.deepEqual(Array.from(message?.payload ?? []), [1, 2, 3]);
    client.close();
  });

  it("publishes timer messages through filters before the producer", async () => {
    const socket = new FakeSocket();
    const client = await createWebSocket("globaltest", "AT_token")
      .endpoint("wss://edge.test/ws")
      .webSocketFactory(() => socket)
      .filterTimerMode("ultraLowLatency1000Hz")
      .addFilter("t1", "public.", new AppendOutboundFilter(1))
      .addFilter(
        "t1",
        "public.",
        new OneShotTimerFilter({ tenant: "t1", channel: "public.timer", payload: new Uint8Array([0]) })
      )
      .build();

    await waitFor(() => socket.sent.some((item) => item instanceof Uint8Array));
    const frame = socket.sent.find((item): item is Uint8Array => item instanceof Uint8Array);
    assert.ok(frame);
    const decoded = decodePublishFrame(frame);

    assert.equal(decoded.tenant, "t1");
    assert.equal(decoded.channel, "public.timer");
    assert.deepEqual(Array.from(decoded.payload), [0, 1]);
    client.close();
  });

  it("deduplicates only during reconnect overlap", async () => {
    const sockets = [new FakeSocket(), new FakeSocket()];
    const events: WebSocketEvent[] = [];
    let index = 0;
    const client = await createWebSocket("globaltest", "AT_token")
      .endpoint("wss://edge.test/ws")
      .webSocketFactory(() => sockets[index++]!)
      .onWebSocketEvent((event) => events.push(event))
      .addFilter("t1", "public.", new ReplyFilter())
      .build();
    const queue = await client.subscribe("t1", "public.#");
    const frame = encodeDeliverFrameForTest({
      tenant: "t1",
      channel: "public.chat",
      payload: new Uint8Array([1, 2, 3]),
      matchedPatterns: ["public.#"]
    });

    sockets[0]!.emitBinary(frame);
    sockets[0]!.emitBinary(frame);
    assert.deepEqual(Array.from((await queue.recv())?.payload ?? []), [1, 2, 3]);
    assert.deepEqual(Array.from((await queue.recv())?.payload ?? []), [1, 2, 3]);

    sockets[0]!.close();
    await waitFor(() => events.some((event) => event.type === "reconnectReady"));
    sockets[1]!.emitBinary(frame);
    sockets[1]!.emitBinary(frame);

    assert.deepEqual(Array.from((await queue.recv())?.payload ?? []), [1, 2, 3]);
    await waitFor(() => events.some((event) => event.type === "duplicateDropped"));
    assert.equal(queue.tryRecv(), undefined);

    const binaryReplies = sockets[1]!.sent.filter((item): item is Uint8Array => item instanceof Uint8Array);
    assert.equal(binaryReplies.length, 2);
    client.close();
  });

  it("reports inbound filter errors as inboundFilter events", async () => {
    const socket = new FakeSocket();
    const events: WebSocketEvent[] = [];
    const client = await createWebSocket("globaltest", "AT_token")
      .endpoint("wss://edge.test/ws")
      .webSocketFactory(() => socket)
      .onWebSocketEvent((event) => events.push(event))
      .addFilter("t1", "public.", new ThrowInboundFilter())
      .build();

    socket.emitBinary(
      encodeDeliverFrameForTest({
        tenant: "t1",
        channel: "public.chat",
        payload: new Uint8Array([1, 2, 3]),
        matchedPatterns: ["public.#"]
      })
    );

    await waitFor(() =>
      events.some((event) => event.type === "error" && event.error.type === "inboundFilter" && event.error.message.includes("filter boom"))
    );
    client.close();
  });

  it("reports latest only stale drops as filterNotice events", async () => {
    const socket = new FakeSocket();
    const events: WebSocketEvent[] = [];
    const senderFilter = LatestOnlyFilter.fromMillis(1000);
    const receiverFilter = LatestOnlyFilter.fromMillis(1000);
    const client = await createWebSocket("globaltest", "AT_token")
      .endpoint("wss://edge.test/ws")
      .webSocketFactory(() => socket)
      .onWebSocketEvent((event) => events.push(event))
      .addFilter("t1", "public.", receiverFilter)
      .build();
    const queue = await client.subscribe("t1", "public.#");
    const first = senderFilter.outbound({ tenant: "t1", channel: "public.chat" }, new Uint8Array([1]))[0]!;
    const second = senderFilter.outbound({ tenant: "t1", channel: "public.chat" }, new Uint8Array([2]))[0]!;

    socket.emitBinary(
      encodeDeliverFrameForTest({
        tenant: "t1",
        channel: "public.chat",
        payload: second,
        matchedPatterns: ["public.#"]
      })
    );
    assert.deepEqual(Array.from((await queue.recv())?.payload ?? []), [2]);

    socket.emitBinary(
      encodeDeliverFrameForTest({
        tenant: "t1",
        channel: "public.chat",
        payload: first,
        matchedPatterns: ["public.#"]
      })
    );

    await waitFor(() =>
      events.some(
        (event) =>
          event.type === "filterNotice" &&
          event.level === "warning" &&
          event.message.includes("latest only dropped stale message")
      )
    );
    assert.equal(queue.tryRecv(), undefined);
    client.close();
  });
});

async function waitFor(check: () => boolean, timeoutMs = 1000): Promise<void> {
  const started = Date.now();
  while (!check()) {
    if (Date.now() - started > timeoutMs) {
      throw new Error("timeout while waiting for test condition");
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function assertPingRequest(value: string, expectedPath: string, init?: RequestInit): void {
  const url = new URL(value);
  assert.equal(`${url.origin}${url.pathname}`, expectedPath);
  assert.ok(url.searchParams.has("_fps_ping"));
  assert.equal(init?.method, "GET");
  assert.equal(init?.headers, undefined);
}

function isBootstrapRequest(value: string, expectedPath: string, init?: RequestInit): boolean {
  const url = new URL(value);
  const matches = `${url.origin}${url.pathname}` === expectedPath && url.searchParams.has("_fps_bootstrap");
  if (matches) {
    assert.equal(init?.method, "GET");
    assert.equal(init?.headers, undefined);
  }
  return matches;
}
