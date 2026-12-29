# Agent Bus Repository Guide

Public MIT monorepo for `@sibylline-labs/agent-bus` and `@sibylline-labs/agent-bus-executor-app`.

## Layout

- `packages/agent-bus` — Zero-dependency public Bus client, `bus-envelope@1` / `bus-wire@3` / `bus-channel@1` codecs, Standard Webhooks verifier/signer, Executor `2026-07-28` MCP Events client + 7-day renewer, durable cursor stores (`MemoryCursorStore`, `FileCursorStore`, `SqliteCursorStore`), `LocalWakeBridge`, and `agent-bus` CLI.
- `packages/executor-app` — Deployable Executor App (`defineApp`) with SQLite persistence (`migrations/0001_agent_bus.sql`) and live React 19 delivery status UI (`ui/`).
- `examples/cloudflare-alchemy` — Standalone single-tenant self-hosting template (Alchemy: one Worker + one SQLite Durable Object) on the published client; own `bun.lock`, not a workspace member.
- `tests/` — Unit tests, Node smoke tests, npm tarball tests, live loopback sleep-proof E2E (`tests/e2e/sleep-proof-wake.test.ts`), and local `executor serve` workerd deployment test (`tests/e2e/executor-runtime.test.ts`).

## Commands

- `bun run build` — Compile both packages (`tsc`)
- `bun run typecheck` — Typecheck core (workerd lib), packages, and tests
- `bun run test:unit` — Unit test suite
- `bun run test:e2e` — Live sleep-proof wake E2E
- `bun run test:executor-e2e` — Live local `executor serve` workerd E2E
- `bun run test:node` — Node runtime smoke tests
- `bun run test:package` — npm tarball & clean-room import tests
- `bun run lint:pragma` — Architecture rules in `pragma.ts` (root and per package)
- `bun run lint:scrub` — Public-repo hygiene check (`--history`)
- `bun run test:example` — Install, typecheck and test the self-hosting template against `alchemy dev` (separate CI job)
- `bun run ci` — Full CI matrix

## Zero-dependency boundary

`@sibylline-labs/agent-bus` and `@sibylline-labs/agent-bus-executor-app` are published for outside consumers and keep `"dependencies": {}`. They are deliberately exempt from the Effect v4 + `@sibylline-labs/hera` runtime, the `agent-bus` CLI included: it uses `node:util` `parseArgs` and plain `fetch`. Adding a runtime dependency ends the exemption and needs a maintainer's decision.

`eris.config.ts` holds the CI gates and source paths; `pragma.ts` holds the architecture rules; `REVIEW.md` holds the review criteria.
