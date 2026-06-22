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

  it("uses a validated cached edge without downloading bootstrap again", async () => {
    const edgeCache = new MemoryEdgeSelectionCache();
    let bootstrapCalls = 0;
    const initial = open("globaltest", {
      fetchImpl: async (url: string | URL | Request) => {
        const value = String(url);
        if (value === "https://globaltest.fastpubsub.workers.dev/") {
          bootstrapCalls += 1;
          return new Response(JSON.stringify({ edges: ["cached.test"] }), { status: 200 });
        }
        assert.equal(value, "https://cached.test/ping");
        return new Response("pong", { status: 200 });
      }
    });
    await initial.resolveEdge({ cache: "prefer", edgeCache, selectionWindowMs: 0 });
    assert.equal(bootstrapCalls, 1);

    const next = open("globaltest", {
      fetchImpl: async (url: string | URL | Request) => {
        assert.equal(String(url), "https://cached.test/ping");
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
