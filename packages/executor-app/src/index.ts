/**
 * `@sibylline-labs/agent-bus-executor-app` — deployable Executor App (`defineApp`) for Olympus Bus.
 *
 * Bridges Executor `2026-07-28` MCP Events to Olympus Bus with:
 *  - Proactive 7-day subscription management (`routes.subscribe`, `routes.unsubscribe`, `routes.list`, `routes.renewDue`)
 *  - Standing-gated wake (`channel.sendWake`) and passive context (`channel.postContext`) over `POST /v1/bus/publish`
 *  - Standard Webhooks dry-run verification (`webhooks.verify`)
 *  - Durable SQLite non-secret configuration (`bus_config`) and append-only delivery & renewal history (`deliveries.list`)
 *  - Declared MCP Events (`route.updated`, `wake.sent`)
 *
 * Security & state-machine invariants:
 *  - Non-secret settings (`olympusUrl`, `executorMcpUrl`, `webhookUrl`, `allowInsecureHttp`, `updatedAt`) persist in SQLite (`bus_config`) and hydrate lazily inside every handler — zero module-level mutable state or construction-time `Date.now()`.
 *  - Secrets (`olympusToken`, `executorToken`, `webhookSecret`) come from the Executor `defineProvider` app account (`ctx.app.accounts.agentBus`, with `initialConfig` fallback for embedded/test usage) and are never accepted in tool arguments or persisted to SQLite.
 *  - All outbound HTTP egress (`events/subscribe`, `events/unsubscribe`, `POST /v1/bus/publish`) completes strictly OUTSIDE `ctx.sql.transaction` via `ctx.fetch` (or `initialConfig.fetchImpl`).
 *  - Outbound channel messages pass `refuseSecretPrefixes` before any network call.
 */

import {
  type AccountOf,
  type App,
  type AppDefinition,
  type JsonObject,
  type ObjectSchema,
  type Provider,
  type QueryContext,
  type Schema,
  type SecretsMethod,
  type SqlReader,
  array,
  bearer,
  boolean,
  defineApp,
  defineProvider,
  event,
  json,
  mutation,
  number,
  oauth2,
  object,
  plain,
  query,
  raw,
  record,
  router,
  secrets,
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

export const DEFAULT_PROVIDER_HOSTS = ["api.sibylline.group", "mcp.executor.sh"] as const;

const DEFAULT_OLYMPUS_URL = "https://api.sibylline.group";
const DEFAULT_EXECUTOR_MCP_URL = "https://mcp.executor.sh/mcp";

export type AgentBusCredentialsFields = {
  readonly olympusToken: Schema<string | undefined, true>;
  readonly webhookSecret: ReturnType<typeof raw<Schema<string | undefined, true>>>;
  readonly executorToken: Schema<string | undefined, true>;
  readonly olympusUrl: ReturnType<typeof plain<Schema<string | undefined, true>>>;
  readonly executorMcpUrl: ReturnType<typeof plain<Schema<string | undefined, true>>>;
  readonly webhookUrl: ReturnType<typeof plain<Schema<string | undefined, true>>>;
};

export type AgentBusAuthMethods = {
  readonly credentials: SecretsMethod<ObjectSchema<AgentBusCredentialsFields>>;
};

export type AgentBusProvider = Provider<AgentBusAuthMethods>;
export type AgentBusAccount = AccountOf<AgentBusProvider>;

/**
 * Create the Executor `defineProvider` declaration for Agent Bus credentials.
 *
 * - `olympusToken` and `executorToken` remain unmarked so Executor delivers sealed handles
 *   that its outbound network substitutes only on requests to the declared `hosts`.
 * - `webhookSecret` is marked `raw()` so handlers can validate `whsec_`, pass `delivery.secret`
 *   on `events/subscribe`, and verify Standard Webhooks HMAC signatures in `webhooks.verify`.
 * - Optional endpoint URLs are marked `plain()` so the connect form displays them clearly.
 */
export function createAgentBusProvider(hosts: readonly string[] = DEFAULT_PROVIDER_HOSTS): AgentBusProvider {
  return defineProvider({
    name: "Agent Bus",
    hosts: [...hosts],
    auth: {
      credentials: secrets({
        label: "Agent Bus Credentials",
        guide: `
          Connect your organization's Olympus Bus bearer token and Standard Webhooks signing secret.
          Run \`eris org webhooks executor\` to inspect or rotate your webhook URL and \`whsec_\` signing secret.
        `,
        fields: object({
          olympusToken: string({
            title: "Olympus Bearer Token",
            description:
              "Organization bearer token (`sib_...`) or sandbox lease (`obl_...`) for publishing wakes and context notices to Olympus Bus.",
          }).optional(),
          webhookSecret: raw(
            string({
              title: "Webhook Signing Secret",
              description:
                "Standard Webhooks signing secret (`whsec_...`) used to sign Executor MCP Event subscriptions and verify incoming deliveries.",
            }).optional(),
          ),
          executorToken: string({
            title: "Executor MCP Bearer Token",
            description: "Optional bearer token for authenticated Executor MCP Events endpoints.",
          }).optional(),
          olympusUrl: plain(
            string({
              title: "Olympus API URL",
              description: "Optional base Olympus API URL (defaults to `https://api.sibylline.group`).",
            }).optional(),
          ),
          executorMcpUrl: plain(
            string({
              title: "Executor MCP URL",
              description: "Optional Executor MCP endpoint URL (defaults to `https://mcp.executor.sh/mcp`).",
            }).optional(),
          ),
          webhookUrl: plain(
            string({
              title: "Olympus Executor Webhook URL",
              description:
                "Optional organization webhook URL (`https://api.sibylline.group/v1/webhooks/executor/...`).",
            }).optional(),
          ),
        }),
      }),
    },
  });
}

export const AGENT_BUS_PROVIDER: AgentBusProvider = createAgentBusProvider();

export const DEFAULT_EXECUTOR_MCP_HOSTS = ["mcp.executor.sh"] as const;

/**
 * Create the Executor `defineProvider` OAuth 2.1 declaration for `https://mcp.executor.sh/mcp`.
 *
 * Uses RFC 9728 / RFC 8414 discovery with `offline_access` so Executor handles PKCE sign-in,
 * automatic refresh tokens, and host-scoped `Authorization: Bearer` handle substitution on
 * `events/subscribe` and `events/unsubscribe` without any manual static bearer token.
 */
export function createExecutorMcpProvider(
  discoverUrl: string = DEFAULT_EXECUTOR_MCP_URL,
  hosts: readonly string[] = DEFAULT_EXECUTOR_MCP_HOSTS,
) {
  return defineProvider({
    name: "Executor MCP",
    hosts: [...hosts],
    auth: {
      oauth: oauth2({
        discover: discoverUrl,
        scopes: ["mcp", "offline_access"],
        request: ({ access_token }) => bearer(access_token),
      }),
    },
  });
}

export const EXECUTOR_MCP_PROVIDER = createExecutorMcpProvider();
export type ExecutorMcpProvider = typeof EXECUTOR_MCP_PROVIDER;
export type ExecutorMcpAccount = AccountOf<ExecutorMcpProvider>;

export interface AgentBusExecutorAppConfig {
  /** Base Olympus API URL fallback (default: `https://api.sibylline.group`). */
  readonly olympusUrl?: string;
  /** Organization bearer token fallback (`sib_...` / `obl_...`) for embedded/test usage. Never persisted to SQLite. */
  readonly olympusToken?: string;
  /** Executor MCP endpoint URL fallback (default: `https://mcp.executor.sh/mcp`). */
  readonly executorMcpUrl?: string;
  /** Optional Executor MCP bearer token fallback for embedded/test usage. Never persisted to SQLite. */
  readonly executorToken?: string;
  /** Organization's Olympus Executor webhook URL fallback (`https://api.sibylline.group/v1/webhooks/executor/...`). */
  readonly webhookUrl?: string;
  /** Organization's Standard Webhooks signing secret fallback (`whsec_...`) for embedded/test usage. Never persisted to SQLite. */
  readonly webhookSecret?: string;
  /** Allow plain `http://` endpoints for local development & E2E tests (default: `false`). */
  readonly allowInsecureHttp?: boolean;
  /** Allowed hosts for Executor secret handles (default: `["api.sibylline.group", "mcp.executor.sh"]`). */
  readonly providerHosts?: readonly string[];
  /** Custom `fetch` implementation (for tests or runtime overrides; defaults to invocation `ctx.fetch`). */
  readonly fetchImpl?: typeof fetch;
  /** Clock function for deterministic tests (default: `Date.now`). Never evaluated at module/factory load. */
  readonly now?: () => number;
}

type HandlerFetch = (input: string | URL | Request, init?: RequestInit) => Promise<Response>;

interface ResolvedAccountFields {
  readonly olympusToken: string | null;
  readonly webhookSecret: string | null;
  readonly executorToken: string | null;
  readonly olympusUrl: string | null;
  readonly executorMcpUrl: string | null;
  readonly webhookUrl: string | null;
}

interface ResolvedConfig {
  readonly olympusUrl: string;
  readonly executorMcpUrl: string;
  readonly webhookUrl: string | null;
  readonly allowInsecureHttp: boolean;
  readonly updatedAt: string;
  readonly olympusToken: string | null;
  readonly webhookSecret: string | null;
  readonly executorToken: string | null;
}

function nonEmptySecret(value: string | null | undefined): string | null {
  if (typeof value !== "string") return null;
  return value.trim().length > 0 ? value : null;
}

function nonEmptyTrimmed(value: string | null | undefined): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : null;
}

function parseArgumentsJson(rawJson: string | null | undefined): JsonObject {
  if (!rawJson) return {};
  try {
    const parsed = JSON.parse(rawJson) as unknown;
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      return parsed as JsonObject;
    }
  } catch {
    // Fallback to empty arguments object when legacy rows have invalid JSON.
  }
  return {};
}

function assertSafeUrl(rawUrl: string, allowInsecureHttp: boolean, label: string): string {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    throw new Error(`${label} must be a valid URL`);
  }
  const isLoopback = parsed.hostname === "127.0.0.1" || parsed.hostname === "localhost" || parsed.hostname === "::1";
  if (parsed.protocol !== "https:" && !(parsed.protocol === "http:" && (allowInsecureHttp || isLoopback))) {
    throw new Error(`${label} must use https:// (or loopback http:// in local dev)`);
  }
  return parsed.toString().replace(/\/+$/, "");
}

const PROBLEM_CODE_RE = /^[a-z0-9_.-]{1,64}$/i;
const PROBLEM_BODY_MAX_CHARS = 65_536;

function parseProblemCode(body: string): string | undefined {
  if (body.length === 0 || body.length > PROBLEM_BODY_MAX_CHARS) return undefined;
  try {
    const parsed: unknown = JSON.parse(body);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return undefined;
    const code = (parsed as { readonly code?: unknown }).code;
    if (typeof code !== "string" || !PROBLEM_CODE_RE.test(code)) return undefined;
    return refuseSecretPrefixes(code).ok ? code : undefined;
  } catch {
    return undefined;
  }
}

function formatPublishRefusal(action: string, httpStatus: number, respText: string): string {
  const code = parseProblemCode(respText);
  return code
    ? `Olympus refused ${action} with HTTP ${httpStatus} (${code})`
    : `Olympus refused ${action} with HTTP ${httpStatus}`;
}

function toConfigView(cfg: ResolvedConfig) {
  return {
    olympusUrl: cfg.olympusUrl,
    executorMcpUrl: cfg.executorMcpUrl,
    ...(cfg.webhookUrl ? { webhookUrl: cfg.webhookUrl } : {}),
    allowInsecureHttp: cfg.allowInsecureHttp,
    hasOlympusToken: cfg.olympusToken !== null,
    hasWebhookSecret: cfg.webhookSecret !== null,
    hasExecutorToken: cfg.executorToken !== null,
    updatedAt: cfg.updatedAt,
  };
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

export type AgentBusAppRequirements = {
  readonly app: {
    readonly accounts: {
      readonly agentBus: ReturnType<AgentBusProvider["many"]>;
      readonly executorMcp: ReturnType<ExecutorMcpProvider["many"]>;
    };
  };
  readonly events: typeof AGENT_BUS_EVENTS;
};
export type AgentBusExecutorApp = App<AgentBusAppRequirements, AppDefinition<AgentBusAppRequirements>>;

function makeGetConfigQuery(
  hydrate: (
    sql: SqlReader,
    accounts: readonly AgentBusAccount[],
    executorMcpAccounts?: readonly ExecutorMcpAccount[],
  ) => ResolvedConfig,
) {
  return query(
    {
      description: "Read the active non-secret Agent Bus configuration and credential readiness flags.",
      input: object({}),
      output: BusConfigView,
    },
    async (ctx: QueryContext<AgentBusAppRequirements>) =>
      toConfigView(hydrate(ctx.sql, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp)),
  );
}

export type GetBusConfigQuery = ReturnType<typeof makeGetConfigQuery>;
export type ListRoutesQuery = typeof listRoutes;
export type ListDeliveriesQuery = typeof listDeliveries;

export function createAgentBusExecutorApp(initialConfig: AgentBusExecutorAppConfig = {}): AgentBusExecutorApp {
  const nowFn = initialConfig.now ?? (() => Date.now());
  const nowIso = () => new Date(nowFn()).toISOString();
  const provider =
    initialConfig.providerHosts && initialConfig.providerHosts.length > 0
      ? createAgentBusProvider(initialConfig.providerHosts)
      : AGENT_BUS_PROVIDER;
  const executorMcpProvider =
    initialConfig.executorMcpUrl || (initialConfig.providerHosts && initialConfig.providerHosts.length > 0)
      ? createExecutorMcpProvider(
          initialConfig.executorMcpUrl ?? DEFAULT_EXECUTOR_MCP_URL,
          initialConfig.providerHosts && initialConfig.providerHosts.length > 0
            ? initialConfig.providerHosts
            : DEFAULT_EXECUTOR_MCP_HOSTS,
        )
      : EXECUTOR_MCP_PROVIDER;

  const resolveAccountFields = (
    accounts: readonly AgentBusAccount[],
    executorMcpAccounts: readonly ExecutorMcpAccount[] = [],
  ): ResolvedAccountFields => {
    let olympusToken = nonEmptySecret(initialConfig.olympusToken);
    let webhookSecret = nonEmptySecret(initialConfig.webhookSecret);
    let executorToken = nonEmptySecret(initialConfig.executorToken);
    let olympusUrl = nonEmptyTrimmed(initialConfig.olympusUrl);
    let executorMcpUrl = nonEmptyTrimmed(initialConfig.executorMcpUrl);
    let webhookUrl = nonEmptyTrimmed(initialConfig.webhookUrl);

    for (const account of accounts ?? []) {
      const f = account.fields;
      const acctOlympusToken = nonEmptySecret(f.olympusToken);
      const acctWebhookSecret = nonEmptySecret(f.webhookSecret);
      const acctExecutorToken = nonEmptySecret(f.executorToken);
      const acctOlympusUrl = nonEmptyTrimmed(f.olympusUrl);
      const acctExecutorMcpUrl = nonEmptyTrimmed(f.executorMcpUrl);
      const acctWebhookUrl = nonEmptyTrimmed(f.webhookUrl);

      if (acctOlympusToken !== null) olympusToken = acctOlympusToken;
      if (acctWebhookSecret !== null) webhookSecret = acctWebhookSecret;
      if (acctExecutorToken !== null) executorToken = acctExecutorToken;
      if (acctOlympusUrl !== null) olympusUrl = acctOlympusUrl;
      if (acctExecutorMcpUrl !== null) executorMcpUrl = acctExecutorMcpUrl;
      if (acctWebhookUrl !== null) webhookUrl = acctWebhookUrl;
    }

    for (const oauthAccount of executorMcpAccounts ?? []) {
      const accessToken = nonEmptySecret(oauthAccount.fields.access_token);
      if (accessToken !== null) executorToken = accessToken;
    }

    return {
      olympusToken,
      webhookSecret,
      executorToken,
      olympusUrl,
      executorMcpUrl,
      webhookUrl,
    };
  };

  const hydrateConfig = (
    sql: SqlReader,
    accounts: readonly AgentBusAccount[],
    executorMcpAccounts: readonly ExecutorMcpAccount[] = [],
  ): ResolvedConfig => {
    const creds = resolveAccountFields(accounts, executorMcpAccounts);
    const rows = sql
      .exec<{
        olympus_url: string;
        executor_mcp_url: string;
        webhook_url: string | null;
        allow_insecure_http: number;
        updated_at: string;
      }>(
        "SELECT olympus_url, executor_mcp_url, webhook_url, allow_insecure_http, updated_at FROM bus_config WHERE id = 1 LIMIT 1",
      )
      .toArray();
    const row = rows[0];

    if (row) {
      return {
        olympusUrl: row.olympus_url,
        executorMcpUrl: row.executor_mcp_url,
        webhookUrl: row.webhook_url ?? creds.webhookUrl,
        allowInsecureHttp: Number(row.allow_insecure_http) === 1,
        updatedAt: row.updated_at,
        olympusToken: creds.olympusToken,
        webhookSecret: creds.webhookSecret,
        executorToken: creds.executorToken,
      };
    }

    return {
      olympusUrl: (creds.olympusUrl ?? DEFAULT_OLYMPUS_URL).replace(/\/+$/, ""),
      executorMcpUrl: (creds.executorMcpUrl ?? DEFAULT_EXECUTOR_MCP_URL).replace(/\/+$/, ""),
      webhookUrl: creds.webhookUrl ? creds.webhookUrl.replace(/\/+$/, "") : null,
      allowInsecureHttp: initialConfig.allowInsecureHttp ?? false,
      updatedAt: nowIso(),
      olympusToken: creds.olympusToken,
      webhookSecret: creds.webhookSecret,
      executorToken: creds.executorToken,
    };
  };

  const resolveFetch = (handlerFetch: HandlerFetch): HandlerFetch => initialConfig.fetchImpl ?? handlerFetch;

  const makeExecutorClient = (cfg: ResolvedConfig, handlerFetch: HandlerFetch) => {
    const safeEndpoint = assertSafeUrl(cfg.executorMcpUrl, cfg.allowInsecureHttp, "executorMcpUrl");
    const activeFetch = resolveFetch(handlerFetch);
    return new ExecutorEventsClient({
      endpoint: safeEndpoint,
      ...(cfg.executorToken ? { token: cfg.executorToken } : {}),
      fetchImpl: ((input: string | URL | Request, init?: RequestInit) => activeFetch(input, init)) as typeof fetch,
    });
  };

  const requirements: AgentBusAppRequirements = {
    app: {
      accounts: {
        agentBus: provider.many(),
        executorMcp: executorMcpProvider.many(),
      },
    },
    events: AGENT_BUS_EVENTS,
  };

  return defineApp(requirements, {
    tools: router({
      config: router({
        configure: mutation(
          {
            description:
              "Persist non-secret Olympus Bus and Executor MCP endpoints in SQLite. Supply secrets via the Agent Bus Executor app account.",
            input: object({
              olympusUrl: string().optional(),
              executorMcpUrl: string().optional(),
              webhookUrl: string().optional(),
              allowInsecureHttp: boolean().optional(),
            }),
            output: BusConfigView,
          },
          async (ctx, input) => {
            return ctx.sql.transaction((tx) => {
              const current = hydrateConfig(tx, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp);
              const allowHttp = input.allowInsecureHttp ?? current.allowInsecureHttp;
              const nextOlympusUrl = assertSafeUrl(
                input.olympusUrl !== undefined ? input.olympusUrl : current.olympusUrl,
                allowHttp,
                "olympusUrl",
              );
              const nextExecutorMcpUrl = assertSafeUrl(
                input.executorMcpUrl !== undefined ? input.executorMcpUrl : current.executorMcpUrl,
                allowHttp,
                "executorMcpUrl",
              );
              let nextWebhookUrl: string | null;
              if (input.webhookUrl !== undefined) {
                nextWebhookUrl =
                  input.webhookUrl === "" ? null : assertSafeUrl(input.webhookUrl, allowHttp, "webhookUrl");
              } else if (current.webhookUrl !== null) {
                nextWebhookUrl = assertSafeUrl(current.webhookUrl, allowHttp, "webhookUrl");
              } else {
                nextWebhookUrl = null;
              }
              const updatedAt = nowIso();

              tx.exec(
                `INSERT INTO bus_config (id, olympus_url, executor_mcp_url, webhook_url, allow_insecure_http, updated_at)
                 VALUES (1, ?, ?, ?, ?, ?)
                 ON CONFLICT(id) DO UPDATE SET
                   olympus_url = excluded.olympus_url,
                   executor_mcp_url = excluded.executor_mcp_url,
                   webhook_url = excluded.webhook_url,
                   allow_insecure_http = excluded.allow_insecure_http,
                   updated_at = excluded.updated_at`,
                nextOlympusUrl,
                nextExecutorMcpUrl,
                nextWebhookUrl,
                allowHttp ? 1 : 0,
                updatedAt,
              );

              return toConfigView(hydrateConfig(tx, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp));
            });
          },
        ),

        get: makeGetConfigQuery(hydrateConfig),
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
              ttlMs: number().optional(),
              ttlSeconds: number().optional(),
            }),
            output: EventRouteRecord,
          },
          async (ctx, input) => {
            const cfg = hydrateConfig(ctx.sql, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp);
            const targetWebhookUrl = input.webhookUrl ?? cfg.webhookUrl;
            const targetSecret = cfg.webhookSecret;
            if (!targetWebhookUrl || !targetSecret) {
              throw new Error(
                "Configure webhookUrl (via config.configure or app account) and link an Agent Bus app account with webhookSecret first.",
              );
            }
            if (!targetSecret.startsWith("whsec_")) {
              throw new Error("webhookSecret must start with whsec_");
            }
            const safeWebhookUrl = assertSafeUrl(targetWebhookUrl, cfg.allowInsecureHttp, "webhookUrl");
            const routeKey = input.routeKey ?? input.eventName;
            const routeArgs: JsonObject = input.arguments ?? {};
            const argumentsJson = JSON.stringify(routeArgs);

            // Perform external HTTP egress strictly outside SQLite transaction.
            const client = makeExecutorClient(cfg, ctx.fetch);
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
            const cfg = hydrateConfig(ctx.sql, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp);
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
            await makeExecutorClient(cfg, ctx.fetch).unsubscribe({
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
            const cfg = hydrateConfig(ctx.sql, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp);
            if (!cfg.webhookSecret) {
              throw new Error("Link an Agent Bus app account with webhookSecret before renewing subscriptions.");
            }
            if (!cfg.webhookSecret.startsWith("whsec_")) {
              throw new Error("webhookSecret must start with whsec_");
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

            const client = makeExecutorClient(cfg, ctx.fetch);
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
                  delivery: { mode: "webhook", url: row.webhook_url, secret: cfg.webhookSecret },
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
            const cfg = hydrateConfig(ctx.sql, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp);
            if (!cfg.olympusToken) {
              throw new Error("Link an Agent Bus app account with olympusToken before publishing channel wakes.");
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

            const safeOlympusUrl = assertSafeUrl(cfg.olympusUrl, cfg.allowInsecureHttp, "olympusUrl");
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
            const resp = await resolveFetch(ctx.fetch)(`${safeOlympusUrl}${BUS_PUBLISH_PATH}`, {
              method: "POST",
              headers: {
                authorization: `Bearer ${cfg.olympusToken}`,
                "content-type": "application/json",
                accept: "application/json",
              },
              body: JSON.stringify(payload),
            });
            const respText = await resp.text();
            const status = resp.ok ? (input.delivery === "queue" ? "queued" : "delivered") : "failed";
            const detail = resp.ok
              ? `Published ${input.kind} (${input.delivery}) HTTP ${resp.status}`
              : formatPublishRefusal("publish", resp.status, respText);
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
            const cfg = hydrateConfig(ctx.sql, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp);
            if (!cfg.olympusToken) {
              throw new Error("Link an Agent Bus app account with olympusToken before publishing context notices.");
            }
            if (parseChannelSubject(input.to) === null) {
              throw new Error(`Invalid bus channel subject: ${input.to}`);
            }
            const secretCheck = refuseSecretPrefixes(input.body);
            if (!secretCheck.ok) {
              throw new Error(`Refused context body containing secret prefix: ${secretCheck.prefix}`);
            }

            const safeOlympusUrl = assertSafeUrl(cfg.olympusUrl, cfg.allowInsecureHttp, "olympusUrl");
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

            const resp = await resolveFetch(ctx.fetch)(`${safeOlympusUrl}${BUS_PUBLISH_PATH}`, {
              method: "POST",
              headers: {
                authorization: `Bearer ${cfg.olympusToken}`,
                "content-type": "application/json",
                accept: "application/json",
              },
              body: JSON.stringify(payload),
            });
            const respText = await resp.text();
            const status = resp.ok ? "delivered" : "failed";
            const detail = resp.ok
              ? `Posted passive duck.context HTTP ${resp.status}`
              : formatPublishRefusal("duck.context", resp.status, respText);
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
              "Verify a Standard Webhooks signature (`whsec_`) using the linked Agent Bus app account and preview the resulting content-free `bus-envelope@1` pointer.",
            input: object({
              webhookId: string({ minLength: 1 }),
              webhookTimestamp: string({ minLength: 1 }),
              webhookSignature: string({ minLength: 4 }),
              subscriptionId: string().optional(),
              rawBody: string({ minLength: 2 }),
            }),
            output: WebhookVerifyResult,
          },
          async (ctx, input) => {
            const cfg = hydrateConfig(ctx.sql, ctx.app.accounts.agentBus, ctx.app.accounts.executorMcp);
            const activeSecret = cfg.webhookSecret;
            if (!activeSecret) {
              return { verified: false, reason: "no_secret" };
            }
            if (!activeSecret.startsWith("whsec_")) {
              return { verified: false, reason: "invalid_secret" };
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
  });
}

export type { ExecutorEventFilter };
const defaultApp: AgentBusExecutorApp = createAgentBusExecutorApp();
export default defaultApp;
