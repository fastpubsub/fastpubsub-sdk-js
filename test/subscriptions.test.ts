import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { SubscriptionRegistry, SubscriptionSpec } from "../src/index.js";

describe("subscription registry", () => {
  it("inserts and removes subscriptions", () => {
    const registry = new SubscriptionRegistry();
    registry.insert(new SubscriptionSpec("t1", "a.#", { queueCapacity: 10 }));

    assert.equal(registry.len(), 1);
    assert.equal(registry.contains("t1", "a.#"), true);
    assert.equal(registry.remove("t1", "a.#"), true);
    assert.equal(registry.isEmpty(), true);
  });

  it("replaces queue capacity for duplicate key", () => {
    const registry = new SubscriptionRegistry();
    registry.insert(new SubscriptionSpec("t1", "a.#", { queueCapacity: 10 }));
    registry.insert(new SubscriptionSpec("t1", "a.#", { queueCapacity: 20 }));

    assert.equal(registry.len(), 1);
    assert.equal(registry.subscriptions()[0]?.queueCapacity, 20);
  });
});
