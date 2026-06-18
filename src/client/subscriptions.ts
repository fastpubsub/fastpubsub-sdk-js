import { makeRouteSubscriptionKey } from "../transport/protocol.js";
import type { SubscribeOptions } from "../transport/types.js";

/**
 * Description of one subscription.
 */
export class SubscriptionSpec {
  readonly tenant: string;
  readonly channelPattern: string;
  readonly queueCapacity: number;

  constructor(tenant: string, channelPattern: string, options: SubscribeOptions = {}) {
    this.tenant = tenant;
    this.channelPattern = channelPattern;
    this.queueCapacity = options.queueCapacity ?? 256;
  }

  /**
   * Returns the route key used by the transport.
   */
  routeKey(): string {
    return makeRouteSubscriptionKey(this.tenant, this.channelPattern);
  }
}

/**
 * Set of active subscriptions.
 */
export class SubscriptionRegistry {
  private readonly items: Map<string, SubscriptionSpec>;

  constructor() {
    this.items = new Map();
  }

  /**
   * Returns number of records.
   */
  len(): number {
    return this.items.size;
  }

  /**
   * Returns true when the registry is empty.
   */
  isEmpty(): boolean {
    return this.items.size === 0;
  }

  /**
   * Returns ordered subscription list.
   */
  subscriptions(): SubscriptionSpec[] {
    return Array.from(this.items.values()).sort((a, b) => {
      const left = `${a.tenant}:${a.channelPattern}`;
      const right = `${b.tenant}:${b.channelPattern}`;
      return left.localeCompare(right);
    });
  }

  /**
   * Checks if a subscription exists.
   */
  contains(tenant: string, channelPattern: string): boolean {
    return this.items.has(makeRouteSubscriptionKey(tenant, channelPattern));
  }

  /**
   * Adds or replaces a subscription.
   */
  insert(spec: SubscriptionSpec): void {
    this.items.set(spec.routeKey(), spec);
  }

  /**
   * Removes a subscription.
   */
  remove(tenant: string, channelPattern: string): boolean {
    return this.items.delete(makeRouteSubscriptionKey(tenant, channelPattern));
  }
}
