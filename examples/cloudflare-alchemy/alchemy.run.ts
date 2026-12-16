/**
 * The whole deployment: one Worker that hosts one SQLite-backed Durable Object class.
 *
 *   bun run deploy    create or update it in your Cloudflare account
 *   bun run dev       run the same program locally, with no Cloudflare account
 *   bun run destroy   delete it, including the event log
 */

import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Alchemy from "alchemy";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import type { AgentBus } from "./src/worker.ts";

export default Alchemy.Stack(
  "AgentBus",
  {
    providers: Cloudflare.providers(),
    // Deploy state lives in `.alchemy/` and includes the secrets below: keep that folder private.
    state: Alchemy.localState(),
  },
  Effect.gen(function* () {
    const worker = yield* Cloudflare.Worker("Worker", {
      main: "./src/worker.ts",
      compatibility: { date: "2026-11-17" },
      env: {
        BUS: Cloudflare.DurableObject<AgentBus>("AgentBus"),
        // Read from the environment or `.env`. A missing value fails the deploy.
        AGENT_BUS_TOKEN: Config.Redacted("AGENT_BUS_TOKEN"),
        EXECUTOR_WEBHOOK_SECRET: Config.Redacted("EXECUTOR_WEBHOOK_SECRET"),
      },
    });
    return { url: worker.url };
  }),
);
