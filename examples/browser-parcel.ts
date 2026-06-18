import { createWebSocket } from "../src/index.js";

async function runBrowserExample(): Promise<void> {
  const client = await createWebSocket("globaltest", "AT_token_from_your_server")
    .endpoint("wss://edge.example/ws")
    .build();

  const messages = await client.subscribe("tenant_1", "public.#");
  await client.publish("tenant_1", "public.chat", "hello from browser");

  for await (const message of messages) {
    console.log(message.channel, new TextDecoder().decode(message.payload));
  }
}

void runBrowserExample();
