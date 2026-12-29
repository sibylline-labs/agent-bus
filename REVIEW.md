# Reviewing Agent Bus

Check a change against these.

## Trust and secrets

- Credentials (`sib_`, `obl_`, `whsec_`) and untrusted event payload bodies are never logged, printed or put in an error string.
- A webhook delivery is verified against its signature and timestamp before it is parsed or acted on.
- Untrusted input is `unknown` until validated. Malformed or unknown input is refused, never defaulted.
- A bearer token goes only to its configured host or the documented default.

## Delivery

- A cursor advances only past events the consumer has handled, so a restart replays rather than drops.
- A change to a wire or envelope codec states whether older peers still read it.

## Structure

- Published packages keep `"dependencies": {}`. This is a deliberate exemption from the Effect v4 + Hera runtime, CLI included.
- `@sibylline-labs/agent-bus/core` imports no `node:*` module, so it runs on Cloudflare Workers.
- A package declares in its `pragma.ts` what it owns (`bun run lint:pragma`).

## Releases and hygiene

- Release jobs publish with OIDC trusted publishing and hold no registry token.
- `.npmrc` supply-chain settings are not weakened.
- `bun run lint:scrub` passes: no private references in the tree or the history.
