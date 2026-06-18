import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { MessageMeta, MetaWriter, META_RECORD_COMPRESSION, META_RECORD_ENCRYPTION } from "../src/index.js";

describe("metadata", () => {
  it("keeps record order and duplicates", () => {
    const writer = new MetaWriter();
    writer.pushRecord(META_RECORD_ENCRYPTION, new Uint8Array([1]));
    writer.pushRecord(META_RECORD_COMPRESSION, new Uint8Array([2]));
    writer.pushRecord(META_RECORD_ENCRYPTION, new Uint8Array([3]));

    const meta = writer.finish();
    const records = meta.records();

    assert.equal(meta.stageCount(), 3);
    assert.deepEqual(records.map((record) => record.recordType), [
      META_RECORD_ENCRYPTION,
      META_RECORD_COMPRESSION,
      META_RECORD_ENCRYPTION
    ]);
    assert.deepEqual(records.map((record) => Array.from(record.data)), [[1], [2], [3]]);
  });

  it("returns empty metadata without records", () => {
    const meta = new MetaWriter().finish();

    assert.equal(meta.isEmpty(), true);
    assert.equal(meta.stageCount(), 0);
  });

  it("rejects trailing bytes", () => {
    const meta = MessageMeta.blob(new Uint8Array([1, 0, 1]));

    assert.throws(() => meta.records(), /corrupted/);
  });
});
