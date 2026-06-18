import type { Filter, FilterInboundResult, RouteContext } from "./core.js";

/**
 * Empty filter.
 *
 * It does not change the payload. It is useful in tests or as a temporary
 * placeholder in a filter pipeline.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "public.", new DummyFilter())
 *   .build();
 * ```
 */
export class DummyFilter implements Filter {
  outbound(_ctx: RouteContext, payload: Uint8Array): Uint8Array[] {
    return [payload];
  }

  inbound(_ctx: RouteContext, payload: Uint8Array): FilterInboundResult {
    return { payloads: [payload], messages: [] };
  }
}
