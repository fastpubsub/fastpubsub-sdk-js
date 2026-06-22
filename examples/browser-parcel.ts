import { open } from "../src/index.js";

async function runBrowserExample(): Promise<void> {
  const session = open("globaltest");
  const client = await session.webSocket("AT_token_from_your_server").build();

  const messages = await client.subscribe("tenant_1", "public.#");
  await client.publish("tenant_1", "public.chat", "hello from browser");

  for await (const message of messages) {
    console.log(message.channel, new TextDecoder().decode(message.payload));
  }
}

void runBrowserExample();
