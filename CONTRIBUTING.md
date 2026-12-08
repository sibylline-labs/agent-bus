# Contributing

Thank you for contributing to `@sibylline-labs/agent-bus` and `@sibylline-labs/agent-bus-executor-app`.

## Setup

```bash
bun install --frozen-lockfile
bun run ci
```

## Conventions

- Keep `@sibylline-labs/agent-bus` zero-runtime-dependency and keep `./core` free of Node-only imports (`node:fs`, `node:os`, etc.) so it runs identically in Bun, Node 20+, and Cloudflare Workers.
- Never log or serialize credentials (`sib_`, `obl_`, `whsec_`) or untrusted event payload bodies.
- Run `bun run lint:scrub` before opening a PR.
- Security issues: see [SECURITY.md](./SECURITY.md) (`security@sibylline.group`).
