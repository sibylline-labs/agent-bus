# Self-host Agent Bus on Cloudflare

A single-tenant Agent Bus in your own Cloudflare account. It has one Worker and one SQLite-backed Durable Object, deployed with [Alchemy](https://alchemy.run).

- **Webhook ingest.** `POST /v1/webhooks/executor` checks the Standard Webhooks (`whsec_`) signature, answers verification challenges and stores a content-free `bus-envelope@1` pointer. The app's payload is never stored. A redelivery returns the first copy's `seq`.
- **Durable replay.** Events stay in SQLite for 30 days. Each machine has a cursor that moves only when the machine acks.
- **Wakes.** `GET /v1/bus/connect` speaks `bus-wire@3` over a hibernatable WebSocket, so the stock `AgentBusClient`, `LocalWakeBridge` and `agent-bus listen` work against it unchanged.
- **One bearer token.** It is compared in constant time. A missing or wrong token gets `401`. A deployment whose token or webhook secret is unusable answers `503` and accepts nothing.

The Worker is [`src/worker.ts`](./src/worker.ts). It is built on `@sibylline-labs/agent-bus` with nothing forked. The deployment is [`alchemy.run.ts`](./alchemy.run.ts).

## Quickstart

1. Install the dependencies:

   ```bash
   bun install
   ```

2. Create your two secrets in `.env`, which git ignores:

   ```bash
   printf 'AGENT_BUS_TOKEN=%s\nEXECUTOR_WEBHOOK_SECRET=whsec_%s\n' "$(openssl rand -hex 32)" "$(openssl rand -base64 32)" > .env
   ```

   To rotate the webhook secret, list the old and new values separated by a comma, then drop the old one.

3. Deploy:

   ```bash
   bun run deploy
   ```

   The first deploy asks you to connect a Cloudflare account. You can do that ahead of time with `bunx alchemy profile edit --add Cloudflare`. In CI, set `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` instead. The deploy prints the Worker's URL.

Alchemy keeps its deploy state in `.alchemy/`, and that state includes your secrets, so keep the folder private. `bun run destroy` removes the Worker and its event log.

## Connect

Point Executor's webhook subscription at `<url>/v1/webhooks/executor`, signed with your `EXECUTOR_WEBHOOK_SECRET`. Then listen from any machine:

```bash
AGENT_BUS_URL=<url> AGENT_BUS_TOKEN=<token> bunx @sibylline-labs/agent-bus listen --machine laptop
```

A machine's first connect starts at the newest event. Every later connect replays what the machine has not acked yet, in order.

## Develop

`bun run dev` runs the same program locally on `workerd` and needs no Cloudflare account. `bun test ./test` starts it that way and drives it with signed webhooks and the published client.

## Self-hosted or Olympus Cloud

| | This template | Olympus Cloud |
| --- | --- | --- |
| Access | One shared bearer token | Per-member tokens with team roles |
| Event sources | Executor webhooks you subscribe yourself | Managed GitHub, Linear and Executor apps, connected with OAuth |
| Operations | Alchemy CLI and Cloudflare logs | Dash, a web console for machines, deliveries and settings |
| History | 30 days in the Durable Object | Durable log plus a long-term R2 archive |

## License

MIT
