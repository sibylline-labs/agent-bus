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
  endpoint: "https://mcp.executor.sh/mcp",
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

await renewer.ensureSubscribed("executor.app_event", {
  key: "linear:issue.create",
  arguments: { app: "linear", event: "issue.create" },
});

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

## Executor `2026-07-28` MCP Events Wire Contract

`ExecutorEventsClient` targets `https://mcp.executor.sh/mcp` (or a custom local endpoint) and emits the `2026-07-28` MCP Events wire contract:

- **Headers**: `MCP-Protocol-Version: 2026-07-28`, `MCP-Method: <method>`, `Accept: application/json, text/event-stream` (parses both JSON and `text/event-stream` SSE responses).
- **`params._meta`**: `{ "io.modelcontextprotocol/protocolVersion": "2026-07-28" }`.
- **`events/subscribe`**: sends `{ name, arguments, delivery: { mode: "webhook", url, secret }, ttlMs, _meta }` (while also accepting ergonomic aliases `event`, `filter`, `ttlSeconds`, and `delivery.type`), and normalizes both live `{ id, refreshBefore, resultType: "complete" }` and legacy `{ subscriptionId, expiresAt }` responses.
- **`events/unsubscribe`**: sends `{ name, arguments, delivery: { mode: "webhook", url }, _meta }` (prefer passing the full route descriptor; passing a bare `subscriptionId` string is retained only as a legacy fallback).

## License

MIT — see [LICENSE](./LICENSE).
