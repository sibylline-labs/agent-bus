# `@sibylline-labs/agent-bus-executor-app`

Deployable **Executor App** (`defineApp`) connecting Executor MCP Events (`2026-07-28`) to **Olympus Bus** with proactive 7-day subscription renewal, standing-gated agent wakes (`agent.steer`, `agent.nudge`, `duck.context`), Standard Webhooks verification, SQLite persistence, and a live React 19 delivery status UI.

## Tools

- `config.configure` / `config.get` — configure Olympus API URL, Executor MCP endpoint (defaults to `https://mcp.executor.sh/mcp`), and webhook URL (secrets are kept in memory / Executor secrets and never written to SQLite).
- `routes.subscribe` / `routes.unsubscribe` / `routes.list` / `routes.renewDue` — subscribe Executor `2026-07-28` MCP Events (`name`, `arguments`, `ttlMs`, `delivery.mode = "webhook"`) to Olympus Bus, store route descriptors (`event_name`, `arguments_json`, `webhook_url`) for clean `events/unsubscribe`, and renew before expiry.
- `channel.sendWake` — send standing-gated `agent.steer` or `agent.nudge` messages to active sessions (`session:`, `agent:`, `issue:`, `repo:`, `lane:`) via `POST /v1/bus/publish` with secret-prefix refusal.
- `channel.postContext` — send passive `duck.context` announcements without interrupting running turns.
- `webhooks.verify` — dry-run Standard Webhooks `whsec_` signature verification and content-free `bus-envelope@1` mapping.
- `deliveries.list` — inspect append-only wake, context, and renewal audit rows.

## License

MIT — see [LICENSE](./LICENSE).
