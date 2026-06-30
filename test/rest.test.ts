import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  CreateAccessTokenBuilder,
  TenantGrant,
  createAccessToken,
  defaultBootstrapUrl,
  fetchEdgeCandidates,
  MemoryEdgeSelectionCache,
  open,
  parseExpiresAtInputClamp,
  selectFastestEdge
} from "../src/index.js";

describe("REST helpers", () => {
  it("builds default bootstrap URL", () => {
    assert.equal(defaultBootstrapUrl("globaltest"), "https://globaltest.fastpubsub.workers.dev/");
  });

  it("parses bootstrap edge records", async () => {
    const fetchImpl = async () =>
      new Response(
        JSON.stringify({
          edges: ["fra-01.globaltest.fastpubsub.com"]
        }),
        { status: 200 }
      );

    const candidates = await fetchEdgeCandidates("globaltest", "https://bootstrap.test/", { fetchImpl });

    assert.deepEqual(
      {
        id: candidates[0]?.id,
        apiBase: candidates[0]?.apiBase,
        wsEndpoint: candidates[0]?.wsEndpoint
      },
      {
      id: "edge-fra-01",
      apiBase: "https://fra-01.globaltest.fastpubsub.com",
      wsEndpoint: "wss://fra-01.globaltest.fastpubsub.com/ws"
      }
    );
  });

  it("builds token request JSON", () => {
    const request = new CreateAccessTokenBuilder()
      .createdBy("test")
      .expiresAt("+1h")
      .addTenantGrant(new TenantGrant(["tenant_1"]).allowPub(["public.#"]).allowSub(["public.#"]))
      .build();

    assert.equal(request.created_by, "test");
    assert.deepEqual(request.right.tenant_grants[0]?.tenant_ids, ["tenant_1"]);
  });

  it("creates access token with fetch", async () => {
    const fetchImpl = async (url: string | URL | Request, init?: RequestInit) => {
      assert.equal(String(url), "https://edge.test/v1/get-token");
      assert.equal(init?.method, "POST");
      return new Response(JSON.stringify({ token: "AT_test_secret" }), { status: 200 });
    };
    const request = new CreateAccessTokenBuilder()
      .createdBy("test")
      .expiresAt(parseExpiresAtInputClamp("+1h"))
      .addTenantGrant(new TenantGrant(["tenant_1"]))
      .build();

    const response = await createAccessToken("https://edge.test", "MT_secret", request, { fetchImpl });

    assert.equal(response.token, "AT_test_secret");
  });

  it("selects from responsive candidates without waiting for a slow edge timeout", async () => {
    let slowRequestAborted = false;
    const fetchImpl = (url: string | URL | Request, init?: RequestInit): Promise<Response> => {
      const value = String(url);
      if (value.includes("fast.test")) {
        return delayResponse(5, "pong");
      }
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => resolve(new Response("pong", { status: 200 })), 500);
        init?.signal?.addEventListener("abort", () => {
          slowRequestAborted = true;
          clearTimeout(timer);
          reject(new Error("aborted"));
        });
      });
    };
    const selected = await selectFastestEdge(
      [candidate("fast"), candidate("slow")],
      { fetchImpl },
      { selectionWindowMs: 20, pingTimeoutMs: 1000 }
    );

    assert.equal(selected.candidate.id, "fast");
    assert.equal(slowRequestAborted, true);
  });

  it("selects by the second ping after warming each edge", async () => {
    const calls = new Map<string, number>();
    const fetchImpl = (url: string | URL | Request): Promise<Response> => {
      const host = new URL(String(url)).hostname.split(".")[0] ?? "";
      const call = (calls.get(host) ?? 0) + 1;
      calls.set(host, call);
      if (host === "first-fast") {
        return delayResponse(call === 1 ? 1 : 80, "pong");
      }
      if (host === "second-fast") {
        return delayResponse(call === 1 ? 60 : 5, "pong");
      }
      return delayResponse(1000, "pong");
    };

    const selected = await selectFastestEdge(
      [candidate("first-fast"), candidate("second-fast")],
      { fetchImpl },
      { selectionWindowMs: 100, pingTimeoutMs: 1000 }
    );

    assert.equal(selected.candidate.id, "second-fast");
    assert.equal(calls.get("first-fast"), 2);
    assert.equal(calls.get("second-fast"), 2);
  });

  it("uses a validated cached edge without downloading bootstrap again", async () => {
    const edgeCache = new MemoryEdgeSelectionCache();
    let bootstrapCalls = 0;
    const initial = open("globaltest", {
      fetchImpl: async (url: string | URL | Request, init?: RequestInit) => {
        const value = String(url);
        if (isBootstrapRequest(value, "https://globaltest.fastpubsub.workers.dev/", init)) {
          bootstrapCalls += 1;
          return new Response(JSON.stringify({ edges: ["cached.test"] }), { status: 200 });
        }
        assertPingRequest(value, "https://cached.test/ping", init);
        return new Response("pong", { status: 200 });
      }
    });
    await initial.resolveEdge({ cache: "prefer", edgeCache, selectionWindowMs: 0 });
    assert.equal(bootstrapCalls, 1);

    const next = open("globaltest", {
      fetchImpl: async (url: string | URL | Request, init?: RequestInit) => {
        assertPingRequest(String(url), "https://cached.test/ping", init);
        return new Response("pong", { status: 200 });
      }
    });
    const selected = await next.resolveEdge({ cache: "prefer", edgeCache });
    assert.equal(selected.candidate.apiBase, "https://cached.test");
  });
});

function candidate(id: string) {
  return {
    id,
    apiBase: `https://${id}.test`,
    wsEndpoint: `wss://${id}.test/ws`
  };
}

function delayResponse(delayMs: number, body: string): Promise<Response> {
  return new Promise((resolve) => {
    setTimeout(() => resolve(new Response(body, { status: 200 })), delayMs);
  });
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
