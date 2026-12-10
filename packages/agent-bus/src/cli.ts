#!/usr/bin/env node
/**
 * `agent-bus` CLI — zero-dependency companion binary for `@sibylline-labs/agent-bus`.
 *
 * Subcommands:
 *   agent-bus listen --url <url> --machine <id> --pattern <pat> [--store <path>] [--json]
 *   agent-bus verify-webhook --secret <whsec_...> --id <id> --timestamp <sec> --signature <v1,...> [--body <json>]
 *   agent-bus renew [--endpoint <url>] --store <path> --webhook-url <url>
 *   agent-bus help
 *
 * Secrets may be supplied via environment variables (`AGENT_BUS_TOKEN`, `EXECUTOR_TOKEN`,
 * `EXECUTOR_WEBHOOK_SECRET`) and are never printed to stdout or stderr.
 */

import { readFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { LEASE_PREFIX } from "./channel.js";
import { connect } from "./client.js";
import { DEFAULT_EXECUTOR_MCP_URL, ExecutorEventsClient, SubscriptionRenewer } from "./executor-events.js";
import { parseExecutorWebhookDelivery, verifyStandardWebhook } from "./standard-webhooks.js";
import { FileCursorStore } from "./store.js";
import { LocalWakeBridge } from "./wake-bridge.js";

const USAGE = `Usage: agent-bus <command> [options]

Commands:
  listen          Connect to Olympus Bus with durable cursor replay and print wake events
  verify-webhook  Verify a Standard Webhooks signature and parse an Executor event envelope
  renew           Run a proactive 7-day renewal pass over stored Executor MCP Event subscriptions
  help            Show this usage text

Run 'agent-bus <command> --help' for subcommand options.

Environment variables:
  AGENT_BUS_URL            Default Olympus API URL (https://api.sibylline.group)
  AGENT_BUS_TOKEN          Olympus Bus member bearer token (sib_...; never logged)
  EXECUTOR_MCP_URL         Default Executor MCP endpoint (https://mcp.executor.sh/mcp)
  EXECUTOR_TOKEN           Optional Executor MCP bearer token (never logged)
  EXECUTOR_WEBHOOK_SECRET  Default whsec_ signing secret (never logged)
`;

const LISTEN_USAGE = `Usage: agent-bus listen [options]

Connect to Olympus Bus with durable cursor replay and print wake events.
Requires a sib_ member bearer token in AGENT_BUS_TOKEN (obl_ leases are channel-only).

Options:
  --url <url>        Olympus API URL (default: AGENT_BUS_URL or https://api.sibylline.group)
  --machine <id>     Stable machine identifier (default: AGENT_BUS_MACHINE or local-agent)
  --store <path>     Cursor store JSON file path (default: ./.agent-bus/cursor.json)
  --pattern <pat>    Subject or glob pattern to subscribe to (repeatable; default: executor:*)
  --from-now         Skip pre-existing unhandled backlog and print only new events
  --json             Print full JSON wake payloads instead of one-line summaries
  -h, --help         Show this help text

Environment variables:
  AGENT_BUS_TOKEN    Required sib_ member bearer token (never logged)
  AGENT_BUS_URL      Default Olympus API URL
  AGENT_BUS_MACHINE  Default machine identifier
`;

const VERIFY_WEBHOOK_USAGE = `Usage: agent-bus verify-webhook [options]

Verify a Standard Webhooks signature and parse an Executor event envelope.

Options:
  --secret <whsec_...>      Standard Webhooks signing secret (or EXECUTOR_WEBHOOK_SECRET env var)
  --id <id>                 Required webhook-id header value
  --timestamp <sec>         Required webhook-timestamp header value (Unix seconds)
  --signature <v1,...>      Required webhook-signature header value
  --subscription-id <id>    Optional x-mcp-subscription-id header value
  --body <json>             Raw JSON body (reads stdin when omitted)
  -h, --help                Show this help text

Environment variables:
  EXECUTOR_WEBHOOK_SECRET   Default whsec_ signing secret (never logged)
`;

const RENEW_USAGE = `Usage: agent-bus renew [options]

Run a proactive 7-day renewal pass over stored Executor MCP Event subscriptions.

Options:
  --endpoint <url>          Executor MCP endpoint (default: EXECUTOR_MCP_URL or https://mcp.executor.sh/mcp)
  --store <path>            Cursor store JSON file path (default: ./.agent-bus/cursor.json)
  --webhook-url <url>       Required webhook delivery URL for renewed subscriptions
  -h, --help                Show this help text

Environment variables:
  EXECUTOR_WEBHOOK_SECRET   Required whsec_ signing secret (never logged)
  EXECUTOR_MCP_URL          Default Executor MCP endpoint
  EXECUTOR_TOKEN            Optional Executor MCP bearer token (never logged)
`;

const SUBCOMMAND_USAGE: Readonly<Record<string, string>> = {
  listen: LISTEN_USAGE,
  "verify-webhook": VERIFY_WEBHOOK_USAGE,
  renew: RENEW_USAGE,
};

function readStdinUtf8(): string {
  return readFileSync(0, "utf8");
}

async function runListen(argv: string[]): Promise<number> {
  const { values } = parseArgs({
    args: argv,
    options: {
      url: { type: "string", default: process.env.AGENT_BUS_URL ?? "https://api.sibylline.group" },
      machine: { type: "string", default: process.env.AGENT_BUS_MACHINE ?? "local-agent" },
      store: { type: "string", default: "./.agent-bus/cursor.json" },
      pattern: { type: "string", multiple: true },
      "from-now": { type: "boolean", default: false },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
    },
    strict: true,
  });
  if (values.help) {
    process.stdout.write(LISTEN_USAGE);
    return 0;
  }
  const token = process.env.AGENT_BUS_TOKEN;
  if (!token) {
    process.stderr.write("error: set AGENT_BUS_TOKEN in the environment\n");
    return 1;
  }
  if (token.startsWith(LEASE_PREFIX)) {
    process.stderr.write(
      "error: AGENT_BUS_TOKEN starts with obl_ (channel-only sandbox lease); `agent-bus listen` replays the durable event log and requires a sib_ member bearer token\n",
    );
    return 1;
  }
  const patterns = values.pattern && values.pattern.length > 0 ? values.pattern : ["executor:*"];
  const store = new FileCursorStore(values.store);
  const client = connect({
    url: values.url,
    token,
    machine: values.machine,
    store,
    autoConnect: false,
    onRefused: (ref) => {
      process.stderr.write(`refused: HTTP ${ref.status}${ref.code ? ` (${ref.code})` : ""}\n`);
    },
  });
  const bridge = new LocalWakeBridge(client, {
    patterns,
    fromNow: values["from-now"],
    onWake: (wake) => {
      process.stdout.write(values.json ? `${JSON.stringify(wake)}\n` : `${wake.summary}\n`);
    },
  });
  const stop = () => {
    void bridge.stop().finally(() => process.exit(0));
  };
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
  await bridge.start();
  // Keep running until signal.
  await new Promise<void>(() => {});
  return 0;
}

async function runVerifyWebhook(argv: string[]): Promise<number> {
  const { values } = parseArgs({
    args: argv,
    options: {
      secret: { type: "string" },
      id: { type: "string" },
      timestamp: { type: "string" },
      signature: { type: "string" },
      "subscription-id": { type: "string" },
      body: { type: "string" },
      help: { type: "boolean", short: "h", default: false },
    },
    strict: true,
  });
  if (values.help) {
    process.stdout.write(VERIFY_WEBHOOK_USAGE);
    return 0;
  }
  const secret = values.secret ?? process.env.EXECUTOR_WEBHOOK_SECRET;
  if (!secret || !values.id || !values.timestamp || !values.signature) {
    process.stderr.write("error: --id, --timestamp, --signature, and --secret (or EXECUTOR_WEBHOOK_SECRET) are required\n");
    return 1;
  }
  const rawBody = values.body ?? readStdinUtf8();
  const verified = await verifyStandardWebhook(
    [secret],
    {
      "webhook-id": values.id,
      "webhook-timestamp": values.timestamp,
      "webhook-signature": values.signature,
      ...(values["subscription-id"] ? { "x-mcp-subscription-id": values["subscription-id"] } : {}),
    },
    rawBody,
  );
  if (!verified.ok) {
    process.stderr.write(`${JSON.stringify({ ok: false, reason: verified.reason })}\n`);
    return 1;
  }
  const delivery = await parseExecutorWebhookDelivery(rawBody, {
    webhookId: verified.headers.id,
    subscriptionId: verified.headers.subscriptionId,
  });
  process.stdout.write(`${JSON.stringify({ ok: true, delivery })}\n`);
  return 0;
}

async function runRenew(argv: string[]): Promise<number> {
  const { values } = parseArgs({
    args: argv,
    options: {
      endpoint: { type: "string", default: process.env.EXECUTOR_MCP_URL ?? DEFAULT_EXECUTOR_MCP_URL },
      store: { type: "string", default: "./.agent-bus/cursor.json" },
      "webhook-url": { type: "string" },
      help: { type: "boolean", short: "h", default: false },
    },
    strict: true,
  });
  if (values.help) {
    process.stdout.write(RENEW_USAGE);
    return 0;
  }
  const secret = process.env.EXECUTOR_WEBHOOK_SECRET;
  if (!values["webhook-url"] || !secret) {
    process.stderr.write("error: --webhook-url and EXECUTOR_WEBHOOK_SECRET env var are required\n");
    return 1;
  }
  const client = new ExecutorEventsClient({
    endpoint: values.endpoint,
    ...(process.env.EXECUTOR_TOKEN ? { token: process.env.EXECUTOR_TOKEN } : {}),
  });
  const store = new FileCursorStore(values.store);
  const renewer = new SubscriptionRenewer({
    client,
    store,
    getDeliveryCredentials: () => ({ url: values["webhook-url"]!, secret }),
  });
  const result = await renewer.renewDue();
  process.stdout.write(`${JSON.stringify(result)}\n`);
  return result.failed.length > 0 ? 1 : 0;
}

export async function main(argv: string[] = process.argv.slice(2)): Promise<number> {
  const [cmd, ...rest] = argv;
  if (!cmd || cmd === "--help" || cmd === "-h") {
    process.stdout.write(USAGE);
    return 0;
  }
  if (cmd === "help") {
    const topic = rest[0];
    if (topic && topic in SUBCOMMAND_USAGE) {
      process.stdout.write(SUBCOMMAND_USAGE[topic]!);
      return 0;
    }
    process.stdout.write(USAGE);
    return 0;
  }
  if (cmd === "listen") return runListen(rest);
  if (cmd === "verify-webhook") return runVerifyWebhook(rest);
  if (cmd === "renew") return runRenew(rest);
  process.stderr.write(`unknown command: ${cmd}\n${USAGE}`);
  return 1;
}

const isEntrypoint =
  typeof process !== "undefined" &&
  Array.isArray(process.argv) &&
  typeof process.argv[1] === "string" &&
  (process.argv[1].endsWith("/cli.js") || process.argv[1].endsWith("/cli.ts") || process.argv[1].endsWith("/agent-bus"));

if (isEntrypoint) {
  main().then(
    (code) => {
      if (code !== 0) process.exit(code);
    },
    (err) => {
      process.stderr.write(`error: ${err instanceof Error ? err.message : String(err)}\n`);
      process.exit(1);
    },
  );
}
