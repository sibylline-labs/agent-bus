/**
 * `@sibylline-labs/agent-bus-executor-app` — deployable Executor App (`defineApp`) for Olympus Bus.
 *
 * Bridges Executor `2026-07-28` MCP Events to Olympus Bus with:
 *  - Proactive 7-day subscription management (`routes.subscribe`, `routes.unsubscribe`, `routes.list`, `routes.renewDue`)
 *  - Standing-gated wake (`channel.sendWake`) and passive context (`channel.postContext`) over `POST /v1/bus/publish`
 *  - Standard Webhooks dry-run verification (`webhooks.verify`)
 *  - Append-only SQLite delivery & renewal history (`deliveries.list`)
 *  - Declared MCP Events (`route.updated`, `wake.sent`)
 *
 * Security & state-machine invariants:
 *  - Secrets (`olympusToken`, `webhookSecret`, `executorToken`) stay in memory / Executor secrets and are never persisted to SQLite.
 *  - All outbound HTTP egress (`events/subscribe`, `events/unsubscribe`, `POST /v1/bus/publish`) completes OUTSIDE `ctx.sql.transaction`.
 *  - Outbound channel messages pass `refuseSecretPrefixes` before any network call.
 */

import {
  type App,
  type AppDefinition,
  type JsonObject,
  array,
  boolean,
  defineApp,
  event,
  json,
  mutation,
  number,
  object,
  query,
  record,
  router,
  string,
} from "apps";
import {
  BUS_CHANNEL_SCHEMA,
  BUS_PUBLISH_PATH,
  ExecutorEventsClient,
  type ExecutorEventFilter,
  computeRefreshBeforeIso,
  parseChannelSubject,
  parseExecutorWebhookDelivery,
  refuseSecretPrefixes,
  verifyStandardWebhook,
} from "@sibylline-labs/agent-bus/core";
import {
  BusConfigView,
  DeliveryRecord,
  EventRouteRecord,
  RenewalSummary,
  WakeDeliveryResult,
  WebhookVerifyResult,
} from "./schema.js";

export * from "./schema.js";

export interface AgentBusExecutorAppConfig {
  /** Base Olympus API URL (default: `https://api.sibylline.group`). */
  readonly olympusUrl?: string;
  /** Organization bearer token (`sib_...`) or sandbox lease (`obl_...`). Kept in memory only. */
  readonly olympusToken?: string;
  /** Executor MCP endpoint URL (default: `https://mcp.executor.sh/mcp`). */
  readonly executorMcpUrl?: string;
  /** Optional Executor MCP bearer token. Kept in memory only. */
  readonly executorToken?: string;
  /** Organization's Olympus Executor webhook URL (`https://api.sibylline.group/v1/webhooks/executor/...`). */
  readonly webhookUrl?: string;
  /** Organization's Standard Webhooks signing secret (`whsec_...`). Kept in memory only. */
  readonly webhookSecret?: string;
  /** Allow plain `http://` endpoints for local development & E2E tests (default: `false`). */
  readonly allowInsecureHttp?: boolean;
  /** Custom `fetch` implementation (for tests or runtime overrides). */
  readonly fetchImpl?: typeof fetch;
  /** Clock function for deterministic tests (default: `Date.now`). */
  readonly now?: () => number;
}

interface RuntimeConfig {
  olympusUrl: string;
  olympusToken: string | null;
  executorMcpUrl: string;
  executorToken: string | null;
  webhookUrl: string | null;
  webhookSecret: string | null;
  allowInsecureHttp: boolean;
  updatedAt: string;
}

const DEFAULT_OLYMPUS_URL = "https://api.sibylline.group";
const DEFAULT_EXECUTOR_MCP_URL = "https://mcp.executor.sh/mcp";

function parseArgumentsJson(raw: string | null | undefined): JsonObject {
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      return parsed as JsonObject;
    }
  } catch {
    // Fallback to empty arguments object when legacy rows have invalid JSON.
  }
  return {};
}

function assertSafeUrl(raw: string, allowInsecureHttp: boolean, label: string): string {
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error(`${label} must be a valid URL`);
  }
  const isLoopback = parsed.hostname === "127.0.0.1" || parsed.hostname === "localhost" || parsed.hostname === "::1";
  if (parsed.protocol !== "https:" && !(parsed.protocol === "http:" && (allowInsecureHttp || isLoopback))) {
    throw new Error(`${label} must use https:// (or loopback http:// in local dev)`);
  }
  return parsed.toString().replace(/\/+$/, "");
}

export const AGENT_BUS_EVENTS = {
  "route.updated": event({
    description: "Emitted when an Executor-to-Olympus Bus event route is subscribed, renewed, or unsubscribed.",
    filters: {
      eventName: string(),
      status: string(),
    },
    payload: object({
      routeKey: string(),
      eventName: string(),
      subscriptionId: string(),
      status: string(),
      expiresAt: string(),
    }),
  }),
  "wake.sent": event({
    description: "Emitted when a wake or passive context message is published to an Olympus Bus channel.",
    filters: {
      kind: string(),
      status: string(),
    },
    payload: object({
      deliveryId: string(),
      kind: string(),
      target: string(),
      status: string(),
    }),
  }),
} as const;

export const listRoutes = query(
  {
    description: "List configured Executor-to-Olympus Bus event routes.",
    input: object({ limit: number().default(50) }),
    output: array(EventRouteRecord),
  },
  async (ctx, { limit }) => {
    const safeLimit = Math.max(1, Math.min(200, Math.floor(limit)));
    return ctx.sql
      .exec<{
        route_key: string;
        event_name: string;
        arguments_json?: string;
        subscription_id: string;
        webhook_url: string;
        status: string;
        expires_at: string;
        refresh_before: string;
        updated_at: string;
      }>("SELECT * FROM event_routes ORDER BY updated_at DESC LIMIT ?", safeLimit)
      .toArray()
      .map((r) => ({
        routeKey: r.route_key,
        eventName: r.event_name,
        arguments: parseArgumentsJson(r.arguments_json),
        subscriptionId: r.subscription_id,
        webhookUrl: r.webhook_url,
        status: r.status,
        expiresAt: r.expires_at,
        refreshBefore: r.refresh_before,
        updatedAt: r.updated_at,
      }));
  },
);

export const listDeliveries = query(
  {
    description: "List append-only Agent Bus wake, context, and renewal delivery records.",
    input: object({ limit: number().default(30) }),
    output: array(DeliveryRecord),
  },
  async (ctx, { limit }) => {
    const safeLimit = Math.max(1, Math.min(200, Math.floor(limit)));
    return ctx.sql
      .exec<{
        id: string;
        kind: string;
        target: string;
        status: string;
        detail: string;
        created_at: string;
      }>("SELECT * FROM deliveries ORDER BY created_at DESC LIMIT ?", safeLimit)
      .toArray()
      .map((r) => ({
        id: r.id,
        kind: r.kind,
        target: r.target,
        status: r.status,
        detail: r.detail,
        createdAt: r.created_at,
      }));
  },
);

function makeGetConfigQuery(
  readView: () => {
    olympusUrl: string;
    executorMcpUrl: string;
    webhookUrl?: string;
    allowInsecureHttp: boolean;
    hasOlympusToken: boolean;
    hasWebhookSecret: boolean;
    hasExecutorToken: boolean;
    updatedAt: string;
  },
) {
  return query(
    {
      description: "Read the active non-secret Agent Bus configuration.",
      input: object({}),
      output: BusConfigView,
    },
    async () => readView(),
  );
}

export type GetBusConfigQuery = ReturnType<typeof makeGetConfigQuery>;
export type ListRoutesQuery = typeof listRoutes;
export type ListDeliveriesQuery = typeof listDeliveries;

export type AgentBusAppRequirements = { readonly events: typeof AGENT_BUS_EVENTS };
export type AgentBusExecutorApp = App<AgentBusAppRequirements, AppDefinition<AgentBusAppRequirements>>;

export function createAgentBusExecutorApp(initialConfig: AgentBusExecutorAppConfig = {}): AgentBusExecutorApp {
  const nowFn = initialConfig.now ?? (() => Date.now());
  const fetchImpl = initialConfig.fetchImpl ?? globalThis.fetch.bind(globalThis);
  const nowIso = () => new Date(nowFn()).toISOString();

  const runtime: RuntimeConfig = {
    olympusUrl: (initialConfig.olympusUrl ?? DEFAULT_OLYMPUS_URL).replace(/\/+$/, ""),
    olympusToken: initialConfig.olympusToken ?? null,
    executorMcpUrl: (initialConfig.executorMcpUrl ?? DEFAULT_EXECUTOR_MCP_URL).replace(/\/+$/, ""),
    executorToken: initialConfig.executorToken ?? null,
    webhookUrl: initialConfig.webhookUrl ?? null,
    webhookSecret: initialConfig.webhookSecret ?? null,
    allowInsecureHttp: initialConfig.allowInsecureHttp ?? false,
    updatedAt: nowIso(),
  };

  const viewConfig = () => ({
    olympusUrl: runtime.olympusUrl,
    executorMcpUrl: runtime.executorMcpUrl,
    ...(runtime.webhookUrl ? { webhookUrl: runtime.webhookUrl } : {}),
    allowInsecureHttp: runtime.allowInsecureHttp,
    hasOlympusToken: runtime.olympusToken !== null,
    hasWebhookSecret: runtime.webhookSecret !== null,
    hasExecutorToken: runtime.executorToken !== null,
    updatedAt: runtime.updatedAt,
  });

  const makeExecutorClient = () =>
    new ExecutorEventsClient({
      endpoint: runtime.executorMcpUrl,
      ...(runtime.executorToken ? { token: runtime.executorToken } : {}),
      fetchImpl,
    });

  return defineApp(
    { events: AGENT_BUS_EVENTS },
    {
      tools: router({
        config: router({
          configure: mutation(
            {
              description:
                "Configure Olympus Bus and Executor MCP endpoints. Secret fields remain in memory and are never persisted to SQLite.",
              input: object({
                olympusUrl: string().optional(),
                olympusToken: string().optional(),
                executorMcpUrl: string().optional(),
                executorToken: string().optional(),
                webhookUrl: string().optional(),
                webhookSecret: string().optional(),
                allowInsecureHttp: boolean().optional(),
              }),
              output: BusConfigView,
            },
            async (ctx, input) => {
              const allowHttp = input.allowInsecureHttp ?? runtime.allowInsecureHttp;
              if (input.olympusUrl !== undefined) {
                runtime.olympusUrl = assertSafeUrl(input.olympusUrl, allowHttp, "olympusUrl");
              }
              if (input.executorMcpUrl !== undefined) {
                runtime.executorMcpUrl = assertSafeUrl(input.executorMcpUrl, allowHttp, "executorMcpUrl");
              }
              if (input.webhookUrl !== undefined) {
                runtime.webhookUrl = input.webhookUrl === "" ? null : assertSafeUrl(input.webhookUrl, allowHttp, "webhookUrl");
              }
              if (input.olympusToken !== undefined) {
                runtime.olympusToken = input.olympusToken === "" ? null : input.olympusToken;
              }
              if (input.executorToken !== undefined) {
                runtime.executorToken = input.executorToken === "" ? null : input.executorToken;
              }
              if (input.webhookSecret !== undefined) {
                if (input.webhookSecret !== "" && !input.webhookSecret.startsWith("whsec_")) {
                  throw new Error("webhookSecret must start with whsec_");
                }
                runtime.webhookSecret = input.webhookSecret === "" ? null : input.webhookSecret;
              }
              runtime.allowInsecureHttp = allowHttp;
              runtime.updatedAt = nowIso();

              // Only non-secret URLs and flags are persisted to SQLite.
              ctx.sql.transaction((tx) => {
                tx.exec(
                  `INSERT INTO bus_config (id, olympus_url, executor_mcp_url, webhook_url, allow_insecure_http, updated_at)
                   VALUES (1, ?, ?, ?, ?, ?)
                   ON CONFLICT(id) DO UPDATE SET
                     olympus_url = excluded.olympus_url,
                     executor_mcp_url = excluded.executor_mcp_url,
                     webhook_url = excluded.webhook_url,
                     allow_insecure_http = excluded.allow_insecure_http,
                     updated_at = excluded.updated_at`,
                  runtime.olympusUrl,
                  runtime.executorMcpUrl,
                  runtime.webhookUrl,
                  runtime.allowInsecureHttp ? 1 : 0,
                  runtime.updatedAt,
                );
              });

              return viewConfig();
            },
          ),

          get: makeGetConfigQuery(viewConfig),
        }),

        routes: router({
          subscribe: mutation(
            {
              description:
                "Subscribe an Executor MCP Event (`2026-07-28`) to the org's Olympus Bus webhook and record its 7-day renewal schedule.",
              input: object({
                eventName: string({ minLength: 3 }),
                arguments: record(json()).optional(),
                routeKey: string().optional(),
                webhookUrl: string().optional(),
                webhookSecret: string().optional(),
                ttlMs: number().optional(),
                ttlSeconds: number().optional(),
              }),
              output: EventRouteRecord,
            },
            async (ctx, input) => {
              const targetWebhookUrl = input.webhookUrl ?? runtime.webhookUrl;
              const targetSecret = input.webhookSecret ?? runtime.webhookSecret;
              if (!targetWebhookUrl || !targetSecret) {
                throw new Error("Configure webhookUrl and webhookSecret first (from `eris org webhooks executor`).");
              }
              const safeWebhookUrl = assertSafeUrl(targetWebhookUrl, runtime.allowInsecureHttp, "webhookUrl");
              const routeKey = input.routeKey ?? input.eventName;
              const routeArgs: JsonObject = input.arguments ?? {};
              const argumentsJson = JSON.stringify(routeArgs);

              // Perform external HTTP egress strictly outside SQLite transaction.
              const client = makeExecutorClient();
              const sub = await client.subscribe({
                name: input.eventName,
                arguments: routeArgs,
                delivery: { mode: "webhook", url: safeWebhookUrl, secret: targetSecret },
                ...(input.ttlMs !== undefined
                  ? { ttlMs: input.ttlMs }
                  : input.ttlSeconds !== undefined
                    ? { ttlSeconds: input.ttlSeconds }
                    : {}),
              });

              const refreshBefore = sub.refreshBefore ?? computeRefreshBeforeIso(sub.expiresAt);
              const updatedAt = nowIso();

              ctx.sql.transaction((tx) => {
                tx.exec(
                  `INSERT INTO event_routes (route_key, event_name, arguments_json, subscription_id, webhook_url, status, expires_at, refresh_before, updated_at)
                   VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?)
                   ON CONFLICT(route_key) DO UPDATE SET
                     event_name = excluded.event_name,
                     arguments_json = excluded.arguments_json,
                     subscription_id = excluded.subscription_id,
                     webhook_url = excluded.webhook_url,
                     status = 'active',
                     expires_at = excluded.expires_at,
                     refresh_before = excluded.refresh_before,
                     updated_at = excluded.updated_at`,
                  routeKey,
                  input.eventName,
                  argumentsJson,
                  sub.subscriptionId,
                  safeWebhookUrl,
                  sub.expiresAt,
                  refreshBefore,
                  updatedAt,
                );
              });

              ctx.events.emit(
                "route.updated",
                {
                  routeKey,
                  eventName: input.eventName,
                  subscriptionId: sub.subscriptionId,
                  status: "active",
                  expiresAt: sub.expiresAt,
                },
                { filters: { eventName: input.eventName, status: "active" } },
              );

              return {
                routeKey,
                eventName: input.eventName,
                arguments: routeArgs,
                subscriptionId: sub.subscriptionId,
                webhookUrl: safeWebhookUrl,
                status: "active",
                expiresAt: sub.expiresAt,
                refreshBefore,
                updatedAt,
              };
            },
          ),

          unsubscribe: mutation(
            {
              description: "Unsubscribe a routed Executor MCP Event and mark the route unsubscribed in SQLite.",
              input: object({ routeKey: string({ minLength: 1 }) }),
              output: EventRouteRecord,
            },
            async (ctx, { routeKey }) => {
              const rows = ctx.sql
                .exec<{
                  route_key: string;
                  event_name: string;
                  arguments_json?: string;
                  subscription_id: string;
                  webhook_url: string;
                  status: string;
                  expires_at: string;
                  refresh_before: string;
                  updated_at: string;
                }>("SELECT * FROM event_routes WHERE route_key = ? LIMIT 1", routeKey)
                .toArray();
              const existing = rows[0];
              if (!existing) throw new Error(`Unknown event route: ${routeKey}`);
              const routeArgs = parseArgumentsJson(existing.arguments_json);

              // HTTP egress before SQLite write.
              await makeExecutorClient().unsubscribe({
                name: existing.event_name,
                arguments: routeArgs,
                delivery: { mode: "webhook", url: existing.webhook_url },
              });

              const updatedAt = nowIso();
              ctx.sql.transaction((tx) => {
                tx.exec(
                  "UPDATE event_routes SET status = 'unsubscribed', updated_at = ? WHERE route_key = ?",
                  updatedAt,
                  routeKey,
                );
              });

              ctx.events.emit(
                "route.updated",
                {
                  routeKey: existing.route_key,
                  eventName: existing.event_name,
                  subscriptionId: existing.subscription_id,
                  status: "unsubscribed",
                  expiresAt: existing.expires_at,
                },
                { filters: { eventName: existing.event_name, status: "unsubscribed" } },
              );

              return {
                routeKey: existing.route_key,
                eventName: existing.event_name,
                arguments: routeArgs,
                subscriptionId: existing.subscription_id,
                webhookUrl: existing.webhook_url,
                status: "unsubscribed",
                expiresAt: existing.expires_at,
                refreshBefore: existing.refresh_before,
                updatedAt,
              };
            },
          ),

          list: listRoutes,

          renewDue: mutation(
            {
              description:
                "Proactively renew active Executor MCP Event subscriptions approaching their 7-day expiry.",
              input: object({ force: boolean().default(false) }),
              output: RenewalSummary,
            },
            async (ctx, { force }) => {
              if (!runtime.webhookSecret) {
                throw new Error("Configure webhookSecret before renewing subscriptions.");
              }
              const active = ctx.sql
                .exec<{
                  route_key: string;
                  event_name: string;
                  arguments_json?: string;
                  subscription_id: string;
                  webhook_url: string;
                  expires_at: string;
                  refresh_before: string;
                }>(
                  "SELECT route_key, event_name, arguments_json, subscription_id, webhook_url, expires_at, refresh_before FROM event_routes WHERE status = 'active'",
                )
                .toArray();

              const client = makeExecutorClient();
              const nowMs = nowFn();
              const renewed: {
                routeKey: string;
                eventName: string;
                arguments: JsonObject;
                subscriptionId: string;
                webhookUrl: string;
                status: string;
                expiresAt: string;
                refreshBefore: string;
                updatedAt: string;
              }[] = [];
              const failed: { routeKey: string; error: string }[] = [];

              for (const row of active) {
                const refreshMs = Date.parse(row.refresh_before);
                if (!force && !Number.isNaN(refreshMs) && refreshMs > nowMs) continue;
                const routeArgs = parseArgumentsJson(row.arguments_json);
                try {
                  const fresh = await client.subscribe({
                    name: row.event_name,
                    arguments: routeArgs,
                    delivery: { mode: "webhook", url: row.webhook_url, secret: runtime.webhookSecret },
                  });
                  const refreshBefore = fresh.refreshBefore ?? computeRefreshBeforeIso(fresh.expiresAt);
                  const updatedAt = nowIso();
                  const delivId = `ren_${crypto.randomUUID()}`;

                  ctx.sql.transaction((tx) => {
                    tx.exec(
                      "UPDATE event_routes SET subscription_id = ?, expires_at = ?, refresh_before = ?, updated_at = ? WHERE route_key = ?",
                      fresh.subscriptionId,
                      fresh.expiresAt,
                      refreshBefore,
                      updatedAt,
                      row.route_key,
                    );
                    tx.exec(
                      "INSERT INTO deliveries (id, kind, target, status, detail, created_at) VALUES (?, 'route.renew', ?, 'renewed', ?, ?)",
                      delivId,
                      row.event_name,
                      `Renewed subscription to ${fresh.subscriptionId} (expires ${fresh.expiresAt})`,
                      updatedAt,
                    );
                  });

                  renewed.push({
                    routeKey: row.route_key,
                    eventName: row.event_name,
                    arguments: routeArgs,
                    subscriptionId: fresh.subscriptionId,
                    webhookUrl: row.webhook_url,
                    status: "active",
                    expiresAt: fresh.expiresAt,
                    refreshBefore,
                    updatedAt,
                  });
                } catch (err) {
                  failed.push({ routeKey: row.route_key, error: err instanceof Error ? err.message : String(err) });
                }
              }

              return { checked: active.length, renewed, failed };
            },
          ),
        }),

        channel: router({
          sendWake: mutation(
            {
              description:
                "Publish a standing-gated wake (`agent.steer` or `agent.nudge`) to an Olympus Bus channel target (`session:`, `agent:`, `issue:`, `repo:`, or `lane:`).",
              input: object({
                to: string({ minLength: 4 }),
                body: string({ minLength: 1 }),
                kind: string().default("agent.nudge"),
                delivery: string().default("queue"),
                replyTo: string().optional(),
                activeWithinSeconds: number().optional(),
              }),
              output: WakeDeliveryResult,
            },
            async (ctx, input) => {
              if (!runtime.olympusToken) {
                throw new Error("Configure olympusToken before publishing channel wakes.");
              }
              if (input.kind !== "agent.steer" && input.kind !== "agent.nudge") {
                throw new Error("sendWake kind must be 'agent.steer' or 'agent.nudge'");
              }
              if (input.delivery !== "queue" && input.delivery !== "steer") {
                throw new Error("sendWake delivery must be 'queue' or 'steer'");
              }
              if (parseChannelSubject(input.to) === null) {
                throw new Error(`Invalid bus channel subject: ${input.to}`);
              }
              const secretCheck = refuseSecretPrefixes(input.body);
              if (!secretCheck.ok) {
                throw new Error(`Refused wake body containing secret prefix: ${secretCheck.prefix}`);
              }

              const deliveryId = `wk_${crypto.randomUUID()}`;
              const payload: Record<string, unknown> = {
                id: deliveryId,
                message: {
                  channel: BUS_CHANNEL_SCHEMA,
                  kind: input.kind,
                  to: input.to,
                  delivery: input.delivery,
                  body: input.body,
                  reply_to: input.replyTo ?? null,
                },
              };
              if (input.activeWithinSeconds !== undefined) {
                payload.active_within_seconds = Math.floor(input.activeWithinSeconds);
              }

              // External HTTP egress completes outside SQLite transaction.
              const resp = await fetchImpl(`${runtime.olympusUrl}${BUS_PUBLISH_PATH}`, {
                method: "POST",
                headers: {
                  authorization: `Bearer ${runtime.olympusToken}`,
                  "content-type": "application/json",
                  accept: "application/json",
                },
                body: JSON.stringify(payload),
              });
              const respText = await resp.text();
              const status = resp.ok ? (input.delivery === "queue" ? "queued" : "delivered") : "failed";
              const detail = resp.ok
                ? `Published ${input.kind} (${input.delivery}) HTTP ${resp.status}`
                : `Olympus refused publish with HTTP ${resp.status}: ${respText.slice(0, 160)}`;
              const createdAt = nowIso();

              ctx.sql.transaction((tx) => {
                tx.exec(
                  "INSERT INTO deliveries (id, kind, target, status, detail, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                  deliveryId,
                  input.kind,
                  input.to,
                  status,
                  detail,
                  createdAt,
                );
              });

              ctx.events.emit(
                "wake.sent",
                { deliveryId, kind: input.kind, target: input.to, status },
                { filters: { kind: input.kind, status } },
              );

              return {
                deliveryId,
                kind: input.kind,
                to: input.to,
                delivery: input.delivery,
                status,
                httpStatus: resp.status,
                detail,
              };
            },
          ),

          postContext: mutation(
            {
              description:
                "Publish a passive context notice (`duck.context`, `delivery: context`) to an Olympus Bus channel without waking idle turns.",
              input: object({
                to: string({ minLength: 4 }),
                body: string({ minLength: 1 }),
                activeWithinSeconds: number().optional(),
              }),
              output: WakeDeliveryResult,
            },
            async (ctx, input) => {
              if (!runtime.olympusToken) {
                throw new Error("Configure olympusToken before publishing context notices.");
              }
              if (parseChannelSubject(input.to) === null) {
                throw new Error(`Invalid bus channel subject: ${input.to}`);
              }
              const secretCheck = refuseSecretPrefixes(input.body);
              if (!secretCheck.ok) {
                throw new Error(`Refused context body containing secret prefix: ${secretCheck.prefix}`);
              }

              const deliveryId = `ctx_${crypto.randomUUID()}`;
              const payload: Record<string, unknown> = {
                id: deliveryId,
                message: {
                  channel: BUS_CHANNEL_SCHEMA,
                  kind: "duck.context",
                  to: input.to,
                  delivery: "context",
                  body: input.body,
                  reply_to: null,
                },
              };
              if (input.activeWithinSeconds !== undefined) {
                payload.active_within_seconds = Math.floor(input.activeWithinSeconds);
              }

              const resp = await fetchImpl(`${runtime.olympusUrl}${BUS_PUBLISH_PATH}`, {
                method: "POST",
                headers: {
                  authorization: `Bearer ${runtime.olympusToken}`,
                  "content-type": "application/json",
                  accept: "application/json",
                },
                body: JSON.stringify(payload),
              });
              const status = resp.ok ? "delivered" : "failed";
              const detail = resp.ok
                ? `Posted passive duck.context HTTP ${resp.status}`
                : `Olympus refused duck.context with HTTP ${resp.status}`;
              const createdAt = nowIso();

              ctx.sql.transaction((tx) => {
                tx.exec(
                  "INSERT INTO deliveries (id, kind, target, status, detail, created_at) VALUES (?, 'duck.context', ?, ?, ?, ?)",
                  deliveryId,
                  input.to,
                  status,
                  detail,
                  createdAt,
                );
              });

              ctx.events.emit(
                "wake.sent",
                { deliveryId, kind: "duck.context", target: input.to, status },
                { filters: { kind: "duck.context", status } },
              );

              return {
                deliveryId,
                kind: "duck.context",
                to: input.to,
                delivery: "context",
                status,
                httpStatus: resp.status,
                detail,
              };
            },
          ),
        }),

        webhooks: router({
          verify: query(
            {
              description:
                "Verify a Standard Webhooks signature (`whsec_`) and preview the resulting content-free `bus-envelope@1` pointer.",
              input: object({
                webhookId: string({ minLength: 1 }),
                webhookTimestamp: string({ minLength: 1 }),
                webhookSignature: string({ minLength: 4 }),
                subscriptionId: string().optional(),
                rawBody: string({ minLength: 2 }),
                secret: string().optional(),
              }),
              output: WebhookVerifyResult,
            },
            async (_ctx, input) => {
              const activeSecret = input.secret ?? runtime.webhookSecret;
              if (!activeSecret) {
                return { verified: false, reason: "no_secret" };
              }
              const verified = await verifyStandardWebhook(
                [activeSecret],
                {
                  "webhook-id": input.webhookId,
                  "webhook-timestamp": input.webhookTimestamp,
                  "webhook-signature": input.webhookSignature,
                  ...(input.subscriptionId ? { "x-mcp-subscription-id": input.subscriptionId } : {}),
                },
                input.rawBody,
                { nowMs: nowFn() },
              );
              if (!verified.ok) {
                return { verified: false, reason: verified.reason };
              }
              const parsed = await parseExecutorWebhookDelivery(input.rawBody, {
                webhookId: verified.headers.id,
                subscriptionId: verified.headers.subscriptionId,
              });
              if (parsed.kind === "challenge") {
                return { verified: true, kind: "challenge", challenge: parsed.challenge };
              }
              if (parsed.kind === "drop") {
                return { verified: true, kind: "drop", reason: parsed.reason };
              }
              return {
                verified: true,
                kind: "event",
                ...(parsed.envelope.facts.app ? { app: parsed.envelope.facts.app } : {}),
                ...(parsed.envelope.facts.event ? { event: parsed.envelope.facts.event } : {}),
                deliveryId: parsed.envelope.delivery_id,
                subjects: [...parsed.envelope.subjects],
              };
            },
          ),
        }),

        deliveries: router({
          list: listDeliveries,
        }),
      }),
    },
  );
}

export type { ExecutorEventFilter };
const defaultApp: AgentBusExecutorApp = createAgentBusExecutorApp();
export default defaultApp;
