import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  CreateAccessTokenBuilder,
  TenantGrant,
  createAccessToken,
  defaultBootstrapUrl,
  fetchEdgeCandidates,
  parseExpiresAtInputClamp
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
});
