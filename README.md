# Agent Bus

Sleep-proof **MCP Events** and **Olympus Bus** client SDK + deployable **Executor App** for local and cloud coding agents (OpenCode, Claude Code, Cursor, and custom SDK runtimes).

## Packages

| Package | Description |
| --- | --- |
| [`@sibylline-labs/agent-bus`](./packages/agent-bus) | Zero-dependency public Bus client & sleep-proof MCP Events cursor-replay adapter (`connect`, `subscribe`, `ack`, `replay`, Standard Webhooks `whsec_` verification, 7-day Executor `2026-07-28` subscription auto-renewal, local wake bridge, and `agent-bus` CLI). Works on Bun, Node 20+, and Cloudflare Workers (`/core`). |
| [`@sibylline-labs/agent-bus-executor-app`](./packages/executor-app) | Deployable Executor App (`defineApp`) with tools to subscribe/route Executor MCP Events to Olympus Bus, proactively renew 7-day subscriptions, send standing-gated wake (`agent.steer`/`agent.nudge`) and passive context (`duck.context`) notices to active coding sessions, and monitor live deliveries in a React 19 UI. |

## Why Sleep-Proof Cursor Replay?

Executor Cloud's `2026-07-28` MCP Events specification is webhook-only and does not offer cursor replay (`cursor` is `null`). When a developer closes their laptop or an agent process restarts, webhooks cannot reach `localhost`.

**Agent Bus** bridges that gap cleanly:

1. **Executor Cloud** posts signed Standard Webhooks (`whsec_` HMAC-SHA256) to your organization's Olympus Bus ingress (`POST /v1/webhooks/executor/:org/:token`).
2. **Olympus Bus** verifies the signature, strips payload prose into a content-free `bus-envelope@1` pointer, deduplicates retries on `delivery_id`, and appends it to your organization's ordered 30-day durable log.
3. **`@sibylline-labs/agent-bus`** connects over `bus-wire@3` WebSocket with a persistent `FileCursorStore` (or `SqliteCursorStore`), replays every missed sequence number in ascending order after laptop sleep or reconnect, wakes your local OpenCode / Claude Code / Cursor session, and advances the hub cursor **only** after explicit `ack(seq)`.

## Quick Example

```ts
import { connect, FileCursorStore, LocalWakeBridge } from "@sibylline-labs/agent-bus";

const store = new FileCursorStore("./.agent-bus/cursor.json");
const client = connect({
  url: "https://api.sibylline.group",
  token: process.env.OLYMPUS_TOKEN!,
  machine: "dev-laptop-1",
  store,
});

const bridge = new LocalWakeBridge(client, {
  patterns: ["executor:*"],
  onWake: async (event) => {
    console.log("Woke session:", event.envelope.facts.app, event.envelope.facts.event);
    // Return cleanly to explicitly ack(event.seq); throw to keep pending for replay.
  },
});

await bridge.start();
```

See the full [Executor Quickstart](https://docs.sibylline.group/bus/executor-quickstart) for end-to-end setup.

## Self-Hosting

[`examples/cloudflare-alchemy`](./examples/cloudflare-alchemy) deploys a single-tenant bus to your own Cloudflare account: one Worker and one SQLite Durable Object, deployed with Alchemy. It verifies signed webhooks, replays from per-machine cursors and wakes the same client over `bus-wire@3`.

## Development

```bash
bun install --frozen-lockfile
bun run ci
```

## License

MIT — see [LICENSE](./LICENSE).
