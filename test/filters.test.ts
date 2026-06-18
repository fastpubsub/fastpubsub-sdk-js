import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  BandwidthLimiterFilter,
  ChannelBatchFilter,
  CompressedFilter,
  CryptoKeyManager,
  Delta32Filter,
  EncryptionFilter,
  FilterRegistration,
  FragmentFilter,
  InvalidPrefixPolicy,
  LatestOnlyFilter,
  MetaWriter,
  SendRateFilter,
  applyInboundFilters,
  applyOutboundFilters,
  readU64,
  writeU64,
  type Filter,
  type RouteContext
} from "../src/index.js";

class TraceFilter implements Filter {
  constructor(private readonly value: number) {}

  outbound(_ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    return [new Uint8Array([...payload, this.value])];
  }

  inbound(_ctx: RouteContext, payload: Uint8Array) {
    return {
      payloads: [new Uint8Array([...payload, this.value])],
      messages: []
    };
  }
}

describe("filter pipeline", () => {
  it("runs outbound in reverse registration order", async () => {
    const filters = [
      new FilterRegistration("t1", "public.", new TraceFilter(1)),
      new FilterRegistration("t1", "public.", new TraceFilter(2))
    ];

    const result = await applyOutboundFilters(filters, { tenant: "t1", channel: "public.chat" }, new Uint8Array([0]), new MetaWriter());

    assert.deepEqual(Array.from(result[0]!), [0, 2, 1]);
  });

  it("runs inbound in registration order", async () => {
    const filters = [
      new FilterRegistration("t1", "public.", new TraceFilter(1)),
      new FilterRegistration("t1", "public.", new TraceFilter(2))
    ];

    const result = await applyInboundFilters(filters, { tenant: "t1", channel: "public.chat" }, new Uint8Array([0]), new MetaWriter());

    assert.deepEqual(Array.from(result.payloads[0]!), [0, 1, 2]);
  });
});

describe("real filters", () => {
  const ctx = { tenant: "t1", channel: "public.chat" };

  it("reads and writes u64 values in network byte order", () => {
    const data = new Uint8Array(8);

    writeU64(data, 0, 0x0102030405060708n);

    assert.equal(readU64(data, 0), 0x0102030405060708n);
    assert.deepEqual(Array.from(data), [1, 2, 3, 4, 5, 6, 7, 8]);
  });

  it("compresses and decompresses deflate-raw payloads", async () => {
    const filter = new CompressedFilter();
    const original = new TextEncoder().encode("payload payload payload payload");

    const [compressed] = await filter.outbound(ctx, original);
    assert.ok(compressed);
    assert.notDeepEqual(Array.from(compressed), Array.from(original));

    const restored = await filter.inbound(ctx, compressed, new MetaWriter());
    assert.deepEqual(Array.from(restored.payloads[0]!), Array.from(original));
  });

  it("batches messages and restores them in order", () => {
    const filter = ChannelBatchFilter.withMaxBytes(1000, 23);

    assert.deepEqual(filter.outbound(ctx, new Uint8Array([1])), []);
    const sent = filter.outbound(ctx, new Uint8Array([2]));

    assert.equal(sent.length, 1);
    const restored = filter.inbound(ctx, sent[0]!, new MetaWriter());
    assert.deepEqual(restored.payloads.map((item) => Array.from(item)), [[1], [2]]);
  });

  it("splits and assembles large payloads", () => {
    const filter = new FragmentFilter(8, 32, 250, 1000);
    const payload = new TextEncoder().encode("abcdefghijklmnopqrstuvwxyz");

    const fragments = filter.outbound(ctx, payload);
    assert.ok(fragments.length > 1);

    let restored: Uint8Array[] = [];
    for (const fragment of fragments) {
      restored = filter.inbound(ctx, fragment, new MetaWriter()).payloads;
    }

    assert.deepEqual(Array.from(restored[0]!), Array.from(payload));
  });

  it("encodes and decodes delta32 payloads", () => {
    const filter = new Delta32Filter(60_000);
    const first = new Uint8Array([1, 0, 0, 0, 2, 0, 0, 0]);
    const second = new Uint8Array([1, 0, 0, 0, 3, 0, 0, 0]);

    const [snapshot] = filter.outbound(ctx, first);
    const restoredFirst = filter.inbound(ctx, snapshot!, new MetaWriter()).payloads[0]!;
    const [delta] = filter.outbound(ctx, second);
    const restoredSecond = filter.inbound(ctx, delta!, new MetaWriter()).payloads[0]!;

    assert.deepEqual(Array.from(restoredFirst), Array.from(first));
    assert.deepEqual(Array.from(restoredSecond), Array.from(second));
    assert.ok(delta!.length < snapshot!.length);
  });

  it("encrypts and decrypts with AES-GCM", async () => {
    const keys = new CryptoKeyManager();
    keys.addCurrent(7, new Uint8Array(32).fill(9));
    const filter = EncryptionFilter.withAlgorithm(keys, "aes256-gcm");
    const payload = new TextEncoder().encode("private message");

    const [encrypted] = await filter.outbound(ctx, payload);
    assert.ok(encrypted);
    assert.notDeepEqual(Array.from(encrypted), Array.from(payload));

    const restored = await filter.inbound(ctx, encrypted, new MetaWriter());
    assert.deepEqual(Array.from(restored.payloads[0]!), Array.from(payload));
  });

  it("encrypts and decrypts with default ChaCha20-Poly1305", async () => {
    const keys = new CryptoKeyManager();
    keys.addCurrent(1, new Uint8Array(32).fill(3));
    const filter = new EncryptionFilter(keys);
    const payload = new TextEncoder().encode("default private message");

    const [encrypted] = await filter.outbound(ctx, payload);
    const restored = await filter.inbound(ctx, encrypted!, new MetaWriter());

    assert.deepEqual(Array.from(restored.payloads[0]!), Array.from(payload));
  });

  it("send rate keeps only the latest pending payload", async () => {
    const filter = SendRateFilter.fromMillis(20);

    assert.deepEqual(Array.from(filter.outbound(ctx, new Uint8Array([1]))[0]!), [1]);
    assert.deepEqual(filter.outbound(ctx, new Uint8Array([2])), []);
    assert.deepEqual(filter.outbound(ctx, new Uint8Array([3])), []);
    await new Promise((resolve) => setTimeout(resolve, 25));

    const sent = filter.onTimer({ mode: "sdkDefault100Hz", intervalMs: 10 });
    assert.deepEqual(Array.from(sent[0]!.payload), [3]);
  });

  it("latest only creates warning for older messages from the same client", () => {
    const sender = LatestOnlyFilter.fromMillis(1000);
    const receiver = LatestOnlyFilter.fromMillis(1000);
    const notices: Array<{ level: "info" | "warning"; message: string }> = [];
    const receiverCtx = { ...ctx, emitFilterNotice: (notice: { level: "info" | "warning"; message: string }) => notices.push(notice) };
    const first = sender.outbound(ctx, new Uint8Array([1]))[0]!;
    const second = sender.outbound(ctx, new Uint8Array([2]))[0]!;

    const newer = receiver.inbound(receiverCtx, second);
    const older = receiver.inbound(receiverCtx, first);

    assert.deepEqual(Array.from(newer.payloads[0]!), [2]);
    assert.equal(older.payloads.length, 0);
    assert.equal(notices[0]?.level, "warning");
    assert.match(notices[0]?.message ?? "", /latest only dropped stale message/);
  });

  it("latest only keeps separate counters per route", () => {
    const sender = LatestOnlyFilter.fromMillis(1000);
    const receiver = LatestOnlyFilter.fromMillis(1000);
    const firstRoute = { tenant: "t1", channel: "public.one" };
    const secondRoute = { tenant: "t1", channel: "public.two" };
    const first = sender.outbound(firstRoute, new Uint8Array([1]))[0]!;
    const second = sender.outbound(secondRoute, new Uint8Array([2]))[0]!;

    const firstResult = receiver.inbound(firstRoute, first);
    const secondResult = receiver.inbound(secondRoute, second);

    assert.deepEqual(Array.from(firstResult.payloads[0]!), [1]);
    assert.deepEqual(Array.from(secondResult.payloads[0]!), [2]);
  });

  it("latest only resets inbound counters after timeout", async () => {
    const sender = LatestOnlyFilter.fromMillis(1000);
    const receiver = LatestOnlyFilter.fromMillis(5);
    const first = sender.outbound(ctx, new Uint8Array([1]))[0]!;
    const second = sender.outbound(ctx, new Uint8Array([2]))[0]!;

    assert.deepEqual(Array.from(receiver.inbound(ctx, second).payloads[0]!), [2]);
    await new Promise((resolve) => setTimeout(resolve, 10));
    receiver.onTimer({ mode: "sdkDefault100Hz", intervalMs: 10 });
    assert.deepEqual(Array.from(receiver.inbound(ctx, first).payloads[0]!), [1]);
  });

  it("latest only passes invalid prefix by default", () => {
    const filter = LatestOnlyFilter.fromMillis(1000);

    const result = filter.inbound(ctx, new Uint8Array([9]));

    assert.deepEqual(Array.from(result.payloads[0]!), [9]);
  });

  it("latest only can drop invalid prefix", () => {
    const filter = LatestOnlyFilter.fromMillis(1000).withInvalidPrefixPolicy(InvalidPrefixPolicy.Drop);

    const result = filter.inbound(ctx, new Uint8Array([9]));

    assert.equal(result.payloads.length, 0);
  });

  it("latest only can return error for invalid prefix", () => {
    const filter = LatestOnlyFilter.fromMillis(1000).withInvalidPrefixPolicy(InvalidPrefixPolicy.ErrorEventAndDrop);

    assert.throws(() => filter.inbound(ctx, new Uint8Array([9])), /latest only prefix/);
  });

  it("bandwidth limiter queues when tokens are missing", async () => {
    const filter = BandwidthLimiterFilter.withMaxBurst(1000, 3, 1000, 10, 1000);

    assert.deepEqual(Array.from(filter.outbound(ctx, new Uint8Array([1, 1, 1]))[0]!), [1, 1, 1]);
    assert.deepEqual(filter.outbound(ctx, new Uint8Array([2, 2, 2])), []);
    await new Promise((resolve) => setTimeout(resolve, 10));

    const sent = filter.onTimer({ mode: "sdkDefault100Hz", intervalMs: 10 });
    assert.deepEqual(Array.from(sent[0]!.payload), [2, 2, 2]);
  });
});
