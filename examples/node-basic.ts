import {
  CreateAccessTokenBuilder,
  TenantGrant,
  createAccessToken,
  open
} from "../src/index.js";

async function main(): Promise<void> {
  const overlay = "globaltest";
  const masterToken = process.env.FASTPUBSUB_MASTER_TOKEN ?? "";

  const session = open(overlay);
  await session.resolveEdge();

  const tokenRequest = new CreateAccessTokenBuilder()
    .createdBy("node-example")
    .expiresAt("+1h")
    .addTenantGrant(new TenantGrant(["tenant_1"]).allowPub(["public.#"]).allowSub(["public.#"]))
    .build();

  const accessToken = await createAccessToken(session.apiBase(), masterToken, tokenRequest);
  const client = await session.webSocket(accessToken.token).build();
  const messages = await client.subscribe("tenant_1", "public.#");

  await client.publish("tenant_1", "public.chat", "hello from node");

  const message = await messages.recv();
  console.log(message ? new TextDecoder().decode(message.payload) : "no message");

  client.close();
}

void main();
