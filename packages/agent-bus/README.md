# `@sibylline-labs/agent-bus`

Zero-dependency TypeScript client for **Olympus Bus** (`bus-wire@3`, `bus-envelope@1`, `bus-channel@1`) and sleep-proof **Executor `2026-07-28` MCP Events** cursor replay.

## Install

```bash
bun add @sibylline-labs/agent-bus
# or
npm install @sibylline-labs/agent-bus
```

## Exports

- **`@sibylline-labs/agent-bus`** — Full Bun & Node 20+ SDK including `FileCursorStore`, `SqliteCursorStore`, `connect`, `AgentBusClient`, `LocalWakeBridge`, `ExecutorEventsClient`, `SubscriptionRenewer`, Standard Webhooks verification/signing, and envelope/wire/channel codecs.
- **`@sibylline-labs/agent-bus/core`** — Pure Web Standard entrypoint with zero `node:*` imports for Cloudflare Workers (`workerd`), Deno, and browsers.
- **`agent-bus` CLI** — `agent-bus listen`, `agent-bus verify-webhook`, `agent-bus renew`.

## Sleep-Proof Executor MCP Events Wake Loop

```ts
import {
  connect,
  ExecutorEventsClient,
  FileCursorStore,
  LocalWakeBridge,
  SubscriptionRenewer,
} from "@sibylline-labs/agent-bus";

const store = new FileCursorStore("./.agent-bus/cursor.json");

const executor = new ExecutorEventsClient({
  endpoint: "https://app.executor.sh/mcp",
  token: process.env.EXECUTOR_TOKEN,
});

const renewer = new SubscriptionRenewer({
  client: executor,
  store,
  getDeliveryCredentials: () => ({
    url: process.env.OLYMPUS_EXECUTOR_WEBHOOK_URL!,
    secret: process.env.OLYMPUS_EXECUTOR_WEBHOOK_SECRET!,
  }),
});

await renewer.ensureSubscribed("tracker.issue.opened");

const bus = connect({
  url: "https://api.sibylline.group",
  token: process.env.OLYMPUS_TOKEN!,
  machine: "dev-laptop-1",
  store,
});

const bridge = new LocalWakeBridge(bus, {
  patterns: ["executor:*"],
  renewer,
  onWake: async (wake) => {
    console.log(wake.summary);
    // Throwing keeps the event pending in CursorStore so reconnect replays it.
  },
});

await bridge.start();
```

## License

MIT — see [LICENSE](./LICENSE).
