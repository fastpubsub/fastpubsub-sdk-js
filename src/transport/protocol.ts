import { readU16, readU32, utf8Decode, utf8Encode, writeU16, writeU32 } from "../bytes.js";
import type { PublishDeliveryMode } from "./types.js";
import type { SubWireAck } from "./types.js";

export const FRAME_TAG_DELIVER = 0x01;
export const FRAME_TAG_PUBLISH_V2 = 0x02;
export const WS_PING_LINE = "PING";
export const WS_PONG_LINE = "PONG";

export function isPongLine(text: string): boolean {
  return text === WS_PONG_LINE;
}

function deliveryToWire(mode: PublishDeliveryMode): number {
  switch (mode) {
    case "deliverOneLowLatency":
      return 1;
    case "deliverOneRandom":
      return 2;
    default:
      return 0;
  }
}

/**
 * Builds a binary publish frame (v1 broadcast or v2 with delivery).
 */
export function encodePublishFrame(
  tenant: string,
  channel: string,
  payload: Uint8Array,
  delivery: PublishDeliveryMode = "broadcast"
): Uint8Array {
  const tenantBytes = utf8Encode(tenant);
  const channelBytes = utf8Encode(channel);
  if (tenantBytes.length === 0 || channelBytes.length === 0) {
    throw new Error("tenant and channel cannot be empty");
  }
  if (tenantBytes.length > 0xffff || channelBytes.length > 0xffff) {
    throw new Error("tenant or channel is too long");
  }
  const headerLen = delivery === "broadcast" ? 0 : 2;
  const out = new Uint8Array(headerLen + 4 + tenantBytes.length + channelBytes.length + payload.length);
  let offset = 0;
  if (delivery !== "broadcast") {
    out[offset] = FRAME_TAG_PUBLISH_V2;
    offset += 1;
    out[offset] = deliveryToWire(delivery);
    offset += 1;
  }
  writeU16(out, offset, tenantBytes.length);
  offset += 2;
  out.set(tenantBytes, offset);
  offset += tenantBytes.length;
  writeU16(out, offset, channelBytes.length);
  offset += 2;
  out.set(channelBytes, offset);
  offset += channelBytes.length;
  out.set(payload, offset);
  return out;
}

export interface InboundDeliverFrame {
  readonly tenant: string;
  readonly channel: string;
  readonly payload: Uint8Array;
  readonly matchedPatterns: string[];
}

/**
 * Decodes a binary publish frame.
 */
export function decodePublishFrame(data: Uint8Array): { tenant: string; channel: string; payload: Uint8Array } {
  const first = readUtf8Blob(data, 0, "tenant");
  const second = readUtf8Blob(data, first.nextOffset, "channel");
  return {
    tenant: first.value,
    channel: second.value,
    payload: data.slice(second.nextOffset)
  };
}

/**
 * Decodes an inbound delivery frame from the edge.
 */
export function decodeDeliverFrame(data: Uint8Array): InboundDeliverFrame {
  if (data.length === 0) {
    throw new Error("empty frame");
  }
  if (data[0] !== FRAME_TAG_DELIVER) {
    throw new Error("expected FRAME_TAG_DELIVER tag");
  }
  const tenantPart = readUtf8Blob(data, 1, "tenant");
  const channelPart = readUtf8Blob(data, tenantPart.nextOffset, "channel");
  let offset = channelPart.nextOffset;
  if (offset + 4 > data.length) {
    throw new Error("missing payload length");
  }
  const payloadLen = readU32(data, offset);
  offset += 4;
  if (offset + payloadLen > data.length) {
    throw new Error("truncated payload");
  }
  const payload = data.slice(offset, offset + payloadLen);
  offset += payloadLen;
  if (offset + 2 > data.length) {
    throw new Error("missing pattern count");
  }
  const patternCount = readU16(data, offset);
  offset += 2;
  const matchedPatterns: string[] = [];
  for (let i = 0; i < patternCount; i += 1) {
    const patternPart = readUtf8Blob(data, offset, "pattern");
    if (patternPart.value.length === 0) {
      throw new Error("empty pattern in list");
    }
    matchedPatterns.push(patternPart.value);
    offset = patternPart.nextOffset;
  }
  if (offset !== data.length) {
    throw new Error("extra bytes after pattern list");
  }
  if (matchedPatterns.length === 0) {
    throw new Error("pattern list is empty");
  }
  return {
    tenant: tenantPart.value,
    channel: channelPart.value,
    payload,
    matchedPatterns
  };
}

/**
 * Builds subscribe text.
 */
export function formatSubscribe(tenant: string, channelPattern: string): string {
  return `SUB:${tenant}:${channelPattern}`;
}

/**
 * Builds unsubscribe text.
 */
export function formatUnsubscribe(tenant: string, channelPattern: string): string {
  return `UNSUB:${tenant}:${channelPattern}`;
}

/**
 * Builds subscribe ack text.
 */
export function formatOkSubscribe(tenant: string, channelPattern: string): string {
  return `OK:SUB:${tenant}:${channelPattern}`;
}

/**
 * Builds unsubscribe ack text.
 */
export function formatOkUnsubscribe(tenant: string, channelPattern: string): string {
  return `OK:UNSUB:${tenant}:${channelPattern}`;
}

/**
 * Parses `ERR:` server lines.
 */
export function parseErrLine(text: string): string | undefined {
  return text.startsWith("ERR:") ? text.slice(4) : undefined;
}

/**
 * Parses `OK:SUB:` and `OK:UNSUB:` lines.
 */
export function parseSubAckLine(text: string): SubWireAck | undefined {
  if (text.startsWith("OK:SUB:")) {
    const parsed = parseTenantPatternBody(text.slice("OK:SUB:".length));
    return parsed ? { kind: "sub", tenant: parsed.tenant, channelPattern: parsed.channelPattern } : undefined;
  }
  if (text.startsWith("OK:UNSUB:")) {
    const parsed = parseTenantPatternBody(text.slice("OK:UNSUB:".length));
    return parsed ? { kind: "unsub", tenant: parsed.tenant, channelPattern: parsed.channelPattern } : undefined;
  }
  return undefined;
}

/**
 * Builds the local subscription key.
 */
export function makeRouteSubscriptionKey(tenant: string, channelPattern: string): string {
  return `${tenant}:${channelPattern}`;
}

/**
 * Checks that a route pattern is not empty.
 */
export function validateChannelPattern(channelPattern: string): void {
  if (channelPattern.trim().length === 0) {
    throw new Error("channel pattern is invalid or empty");
  }
}

function parseTenantPatternBody(input: string): { tenant: string; channelPattern: string } | undefined {
  const colon = input.indexOf(":");
  if (colon < 0) {
    return undefined;
  }
  const tenant = input.slice(0, colon).trim();
  const channelPattern = input.slice(colon + 1).trim();
  if (tenant.length === 0 || channelPattern.length === 0) {
    return undefined;
  }
  return { tenant, channelPattern };
}

function readUtf8Blob(data: Uint8Array, offset: number, field: string): { value: string; nextOffset: number } {
  if (offset + 2 > data.length) {
    throw new Error(`missing ${field} length`);
  }
  const len = readU16(data, offset);
  offset += 2;
  if (len === 0) {
    throw new Error(`empty ${field}`);
  }
  if (offset + len > data.length) {
    throw new Error(`truncated ${field}`);
  }
  const value = utf8Decode(data.slice(offset, offset + len));
  return { value, nextOffset: offset + len };
}

/**
 * Builds a deliver frame for tests and local tools.
 */
export function encodeDeliverFrameForTest(input: InboundDeliverFrame): Uint8Array {
  const tenant = utf8Encode(input.tenant);
  const channel = utf8Encode(input.channel);
  const patterns = input.matchedPatterns.map((pattern) => utf8Encode(pattern));
  let size = 1 + 2 + tenant.length + 2 + channel.length + 4 + input.payload.length + 2;
  for (const pattern of patterns) {
    size += 2 + pattern.length;
  }
  const out = new Uint8Array(size);
  let offset = 0;
  out[offset] = FRAME_TAG_DELIVER;
  offset += 1;
  writeU16(out, offset, tenant.length);
  offset += 2;
  out.set(tenant, offset);
  offset += tenant.length;
  writeU16(out, offset, channel.length);
  offset += 2;
  out.set(channel, offset);
  offset += channel.length;
  writeU32(out, offset, input.payload.length);
  offset += 4;
  out.set(input.payload, offset);
  offset += input.payload.length;
  writeU16(out, offset, patterns.length);
  offset += 2;
  for (const pattern of patterns) {
    writeU16(out, offset, pattern.length);
    offset += 2;
    out.set(pattern, offset);
    offset += pattern.length;
  }
  return out;
}
