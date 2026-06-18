import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { utf8Encode, xxHash32, xxHash32LengthPrefixedParts } from "../src/index.js";

describe("bytes", () => {
  it("computes xxHash32 known vectors", () => {
    assert.equal(xxHash32(new Uint8Array()), 0x02cc5d05);
    assert.equal(xxHash32(utf8Encode("hello")), 0xfb0077f9);
  });

  it("matches Rust overlap dedup xxHash32x2 parts", () => {
    const parts = [utf8Encode("t1"), utf8Encode("a.b"), utf8Encode("hello")];

    assert.equal(xxHash32LengthPrefixedParts(parts, 0x9e3779b1), 0xecd0a68e);
    assert.equal(xxHash32LengthPrefixedParts(parts, 0x85ebca77), 0xd04a58a1);
  });
});
