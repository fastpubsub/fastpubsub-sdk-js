import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  decodeDeliverFrame,
  decodePublishFrame,
  encodeDeliverFrameForTest,
  encodePublishFrame,
  formatOkSubscribe,
  formatOkUnsubscribe,
  parseSubAckLine
} from "../src/index.js";

describe("WebSocket protocol", () => {
  it("encodes publish v2 with delivery mode", () => {
    const frame = encodePublishFrame("t1", "public.chat", new Uint8Array([1]), "deliverOneLowLatency");
    assert.equal(frame[0], 0x02);
    assert.equal(frame[1], 1);
  });

  it("keeps publish frame fields", () => {
    const frame = encodePublishFrame("t1", "public.chat", new Uint8Array([1, 2, 3]));
    const decoded = decodePublishFrame(frame);

    assert.equal(decoded.tenant, "t1");
    assert.equal(decoded.channel, "public.chat");
    assert.deepEqual(Array.from(decoded.payload), [1, 2, 3]);
  });

  it("keeps deliver frame fields", () => {
    const frame = encodeDeliverFrameForTest({
      tenant: "t1",
      channel: "a.b.c",
      payload: new Uint8Array([9, 8, 7]),
      matchedPatterns: ["a.#", "a.b.*"]
    });
    const decoded = decodeDeliverFrame(frame);

    assert.equal(decoded.tenant, "t1");
    assert.equal(decoded.channel, "a.b.c");
    assert.deepEqual(Array.from(decoded.payload), [9, 8, 7]);
    assert.deepEqual(decoded.matchedPatterns, ["a.#", "a.b.*"]);
  });

  it("parses subscription acks", () => {
    assert.deepEqual(parseSubAckLine(formatOkSubscribe("t1", "public.#")), {
      kind: "sub",
      tenant: "t1",
      channelPattern: "public.#"
    });
    assert.deepEqual(parseSubAckLine(formatOkUnsubscribe("t1", "public.#")), {
      kind: "unsub",
      tenant: "t1",
      channelPattern: "public.#"
    });
  });
});
