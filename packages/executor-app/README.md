# `@sibylline-labs/agent-bus-executor-app`

Deployable **Executor App** (`defineApp`) connecting Executor MCP Events (`2026-07-28`) to **Olympus Bus** with proactive 7-day subscription renewal, standing-gated agent wakes (`agent.steer`, `agent.nudge`, `duck.context`), Standard Webhooks verification, SQLite persistence, Executor `defineProvider` app-account credential storage, and a live React 19 delivery status UI.

## Credentials (`agentBus` App Account)

Connect an **Agent Bus** app account (`app.accounts.agentBus`, `.many()`) in Executor so credentials survive Cloudflare `workerd` isolate restarts without passing secrets through tool arguments or writing them to SQLite:

- `olympusToken` — sealed secret handle sent only to declared provider hosts (`api.sibylline.group`, `mcp.executor.sh`).
- `executorToken` — optional sealed secret handle for authenticated Executor MCP Events endpoints.
- `webhookSecret` — `raw()` Standard Webhooks `whsec_` signing secret used for `events/subscribe` and `webhooks.verify`.
- `olympusUrl`, `executorMcpUrl`, `webhookUrl` — optional `plain()` endpoint overrides.

Because the `agentBus` requirement uses `.many()`, unlinked installs still expose inspection/read tools (`config.get`, `routes.list`, `deliveries.list`) and non-secret `config.configure` cleanly.

## Tools

- `config.configure` / `config.get` — persist and hydrate non-secret Olympus API URL, Executor MCP endpoint (defaults to `https://mcp.executor.sh/mcp`), webhook URL, and `allowInsecureHttp` in SQLite (`bus_config`). Secret fields are never accepted as tool arguments or stored in SQLite.
- `routes.subscribe` / `routes.unsubscribe` / `routes.list` / `routes.renewDue` — subscribe Executor `2026-07-28` MCP Events (`name`, `arguments`, `ttlMs`, `delivery.mode = "webhook"`) to Olympus Bus, store route descriptors (`event_name`, `arguments_json`, `webhook_url`) for clean `events/unsubscribe`, and renew before expiry.
- `channel.sendWake` — send standing-gated `agent.steer` or `agent.nudge` messages to active sessions (`session:`, `agent:`, `issue:`, `repo:`, `lane:`) via `POST /v1/bus/publish` with secret-prefix refusal.
- `channel.postContext` — send passive `duck.context` announcements without interrupting running turns.
- `webhooks.verify` — dry-run Standard Webhooks `whsec_` signature verification using the linked app account secret and preview the content-free `bus-envelope@1` mapping.
- `deliveries.list` — inspect append-only wake, context, and renewal audit rows.

## Status UI

The UI in `ui/` uses [`@sibylline-labs/ui`](https://ui.sibylline.group) tokens and components. Deploy the whole `ui/` directory, and list these packages in your app's `package.json` `dependencies` beside `apps`, `react` and `react-dom`: `@sibylline-labs/ui`, `class-variance-authority`, `clsx` and `tailwind-merge`.

The components in `ui/components/` are copied from the `@sibylline-labs/ui` component registry and the faces in `ui/public/` are served as a static file, because Executor's compiler does not resolve package `#` imports or font files referenced by package CSS.

## License

MIT — see [LICENSE](./LICENSE).
