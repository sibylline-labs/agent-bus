import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import type { AppSqlStorage, SqlValue } from "apps/contracts";
import { createAppHandler, hostContext, type ResolvedAccountsInput } from "apps/host";
import { generateWebhookSecret, signStandardWebhook } from "@sibylline-labs/agent-bus/core";
import { createAgentBusExecutorApp } from "@sibylline-labs/agent-bus-executor-app";

const MIGRATION_0001_SQL = readFileSync(
  join(import.meta.dir, "../packages/executor-app/migrations/0001_agent_bus.sql"),
  "utf8",
);
const MIGRATION_0002_SQL = readFileSync(
  join(import.meta.dir, "../packages/executor-app/migrations/0002_event_route_arguments.sql"),
  "utf8",
);

function createSqliteStorage(db: Database): AppSqlStorage {
  return {
    sql: {
      exec(sql: string, ...bindings: SqlValue[]) {
        const stmt = db.query(sql);
        const trimmed = sql.trimStart().toUpperCase();
        const isRead = trimmed.startsWith("SELECT") || trimmed.startsWith("PRAGMA") || trimmed.startsWith("WITH");
        if (isRead) {
          const rows = stmt.all(...(bindings as [])) as Record<string, SqlValue>[];
          const cols = rows.length > 0 ? Object.keys(rows[0]!) : [];
          return {
            columnNames: cols,
            rowsRead: rows.length,
            rowsWritten: 0,
            toArray: () => rows,
          };
        }
        if (!isRead && bindings.length === 0) {
          db.exec(sql);
          return {
            columnNames: [],
            rowsRead: 0,
            rowsWritten: 0,
            toArray: () => [],
          };
        }
        const info = stmt.run(...(bindings as [])) as { changes?: number } | undefined;
        return {
          columnNames: [],
          rowsRead: 0,
          rowsWritten: Number(info?.changes ?? 0),
          toArray: () => [],
        };
      },
    },
    transactionSync<T>(work: () => T): T {
      return db.transaction(() => work())();
    },
  };
}

interface HostCallResponse {
  readonly ok: boolean;
  readonly value?: unknown;
  readonly error?: unknown;
  readonly events?: readonly { readonly name: string; readonly data: unknown; readonly filters?: unknown }[];
}

const APP_FILES = [
  { path: "migrations/0001_agent_bus.sql", content: MIGRATION_0001_SQL },
  { path: "migrations/0002_event_route_arguments.sql", content: MIGRATION_0002_SQL },
] as const;

const EMPTY_ACCOUNTS: ResolvedAccountsInput = { app: { agentBus: [], executorMcp: [] }, user: {} };

async function runMigrate(handler: ReturnType<typeof createAppHandler>, storage: AppSqlStorage): Promise<void> {
  const res = await handler(
    new Request("http://host/dispatch", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ operation: "migrate" }),
    }),
    { ...hostContext(EMPTY_ACCOUNTS), storage, files: APP_FILES },
  );
  if (!res.ok) {
    throw new Error(`migrate failed (HTTP ${res.status}): ${await res.text()}`);
  }
}

async function readRequirements(handler: ReturnType<typeof createAppHandler>): Promise<{
  readonly accounts: {
    readonly app: {
      readonly agentBus: {
        readonly cardinality: string;
        readonly definition: {
          readonly name: string;
          readonly hosts?: readonly string[];
          readonly auth: {
            readonly credentials: {
              readonly type: string;
              readonly label: string;
              readonly plain?: readonly string[];
              readonly raw?: readonly string[];
              readonly fields: Record<string, unknown>;
            };
          };
        };
      };
      readonly executorMcp: {
        readonly cardinality: string;
        readonly definition: {
          readonly name: string;
          readonly hosts?: readonly string[];
          readonly auth: {
            readonly oauth: {
              readonly type: string;
              readonly discover: string;
              readonly scopes?: readonly string[];
            };
          };
        };
      };
    };
  };
}> {
  const res = await handler(
    new Request("http://host/dispatch", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ operation: "requirements" }),
    }),
    { ...hostContext(EMPTY_ACCOUNTS), files: APP_FILES },
  );
  const body = (await res.json()) as HostCallResponse;
  if (!res.ok || !body.ok) {
    throw new Error(`requirements failed (HTTP ${res.status}): ${JSON.stringify(body)}`);
  }
  return body.value as ReturnType<typeof readRequirements> extends Promise<infer T> ? T : never;
}

async function readToolCatalog(
  handler: ReturnType<typeof createAppHandler>,
  accounts: ResolvedAccountsInput = EMPTY_ACCOUNTS,
): Promise<readonly { readonly name: string; readonly inputSchema?: { readonly properties?: Record<string, unknown> } }[]> {
  const res = await handler(
    new Request("http://host/dispatch", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ operation: "inspect" }),
    }),
    { ...hostContext(accounts), files: APP_FILES },
  );
  const body = (await res.json()) as HostCallResponse;
  if (!res.ok || !body.ok) {
    throw new Error(`tools listing failed (HTTP ${res.status}): ${JSON.stringify(body)}`);
  }
  const value = body.value as { readonly tools?: readonly { readonly name: string; readonly inputSchema?: { readonly properties?: Record<string, unknown> } }[] };
  return value.tools ?? [];
}

function makeLinkedAccounts(
  providerDefinition: Record<string, unknown>,
  fields: {
    readonly olympusToken?: string;
    readonly webhookSecret?: string;
    readonly executorToken?: string;
    readonly olympusUrl?: string;
    readonly executorMcpUrl?: string;
    readonly webhookUrl?: string;
  },
  id = "acc_agent_bus_1",
  oauth?: { readonly definition: Record<string, unknown>; readonly accessToken: string },
): ResolvedAccountsInput {
  return {
    app: {
      agentBus: [
        {
          id,
          provider: providerDefinition as never,
          method: "credentials",
          fields,
        },
      ],
      executorMcp: oauth
        ? [
            {
              id: "acc_executor_mcp_1",
              provider: oauth.definition as never,
              method: "oauth",
              fields: { access_token: oauth.accessToken },
            },
          ]
        : [],
    },
    user: {},
  };
}

async function invokeToolRaw(
  handler: ReturnType<typeof createAppHandler>,
  storage: AppSqlStorage,
  tool: string,
  input: Record<string, unknown>,
  accounts: ResolvedAccountsInput = EMPTY_ACCOUNTS,
): Promise<{ readonly status: number; readonly body: HostCallResponse }> {
  const ctx = { ...hostContext(accounts), storage, files: APP_FILES };
  const req = new Request("http://host/dispatch", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ operation: "call", tool, input }),
  });
  const res = await handler(req, ctx);
  const body = (await res.json()) as HostCallResponse;
  return { status: res.status, body };
}

async function invokeTool(
  handler: ReturnType<typeof createAppHandler>,
  storage: AppSqlStorage,
  tool: string,
  input: Record<string, unknown>,
  accounts: ResolvedAccountsInput = EMPTY_ACCOUNTS,
): Promise<HostCallResponse> {
  const { status, body } = await invokeToolRaw(handler, storage, tool, input, accounts);
  if (status < 200 || status >= 300 || !body.ok) {
    throw new Error(`Tool ${tool} failed (HTTP ${status}): ${JSON.stringify(body)}`);
  }
  return body;
}

describe("@sibylline-labs/agent-bus-executor-app tools and SQLite invariants", () => {
  let server: ReturnType<typeof Bun.serve>;
  let baseUrl = "";
  let subCounter = 0;
  let nextPublishStatus = 202;
  let nextPublishBody: string | Record<string, unknown> | null = null;
  let nextPublishContentType: string | null = null;
  const publishedBodies: unknown[] = [];
  const publishedAuthHeaders: (string | null)[] = [];
  const mcpCalls: { method: string; auth: string | null; params: Record<string, unknown> }[] = [];

  beforeAll(() => {
    server = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      async fetch(req) {
        const url = new URL(req.url);
        if (url.pathname === "/mcp" && req.method === "POST") {
          const body = (await req.json()) as { id: number; method: string; params?: Record<string, unknown> };
          expect(req.headers.get("mcp-protocol-version")).toBe("2026-07-28");
          expect(req.headers.get("mcp-method")).toBe(body.method);
          expect(req.headers.get("accept")).toBe("application/json, text/event-stream");
          expect((body.params?._meta as Record<string, unknown> | undefined)?.["io.modelcontextprotocol/protocolVersion"]).toBe(
            "2026-07-28",
          );
          mcpCalls.push({ method: body.method, auth: req.headers.get("authorization"), params: body.params ?? {} });

          if (body.method === "events/subscribe") {
            const p = body.params as {
              name: string;
              arguments: Record<string, unknown>;
              delivery: { mode: string; url: string; secret: string };
              ttlMs: number;
            };
            expect(typeof p.name).toBe("string");
            expect(typeof p.arguments).toBe("object");
            expect(p.delivery.mode).toBe("webhook");
            expect(typeof p.ttlMs).toBe("number");
            const subId = `evs_app_${++subCounter}`;
            const refreshBefore = new Date(Date.parse("2026-12-14T00:00:00.000Z")).toISOString();
            return new Response(
              `event: message\ndata: ${JSON.stringify({
                jsonrpc: "2.0",
                id: body.id,
                result: { id: subId, refreshBefore, resultType: "complete" },
              })}\n\n`,
              { headers: { "content-type": "text/event-stream" } },
            );
          }
          if (body.method === "events/unsubscribe") {
            const p = body.params as {
              name: string;
              arguments: Record<string, unknown>;
              delivery: { mode: string; url: string };
            };
            expect(typeof p.name).toBe("string");
            expect(typeof p.arguments).toBe("object");
            expect(p.delivery.mode).toBe("webhook");
            expect(typeof p.delivery.url).toBe("string");
            return Response.json({ jsonrpc: "2.0", id: body.id, result: { ok: true } });
          }
        }
        if (url.pathname === "/v1/bus/publish" && req.method === "POST") {
          publishedAuthHeaders.push(req.headers.get("authorization"));
          publishedBodies.push(await req.json());
          if (typeof nextPublishBody === "string") {
            return new Response(nextPublishBody, {
              status: nextPublishStatus,
              headers: { "content-type": nextPublishContentType ?? "text/plain" },
            });
          }
          if (nextPublishBody !== null) {
            return new Response(JSON.stringify(nextPublishBody), {
              status: nextPublishStatus,
              headers: { "content-type": nextPublishContentType ?? "application/problem+json" },
            });
          }
          return Response.json({ ok: nextPublishStatus < 300 }, { status: nextPublishStatus });
        }
        return new Response("not found", { status: 404 });
      },
    });
    baseUrl = `http://127.0.0.1:${server.port}`;
  });

  afterAll(() => {
    server.stop(true);
  });

  // admits: integration: exercises @sibylline-labs/agent-bus-executor-app through the real apps/host dispatcher with linked app.accounts.agentBus credentials, verifying provider exposure metadata, secret-free tool schemas, non-secret SQLite persistence, make-before-break renewal, standing-gated wakes, and emitted MCP Events.
  it("runs config, route subscribe/renew/unsubscribe, wake/context publish, and webhook verify without persisting secrets to SQLite", async () => {
    publishedBodies.length = 0;
    publishedAuthHeaders.length = 0;
    mcpCalls.length = 0;
    subCounter = 0;

    const db = new Database(":memory:");
    const storage = createSqliteStorage(db);
    const secret = generateWebhookSecret();
    const olympusToken = ["sib", "executorapptoken1234"].join("_");
    const executorToken = ["exc", "mcptoken1234567890"].join("_");
    let nowMs = Date.parse("2026-12-08T00:00:00.000Z");

    const defaultDb = new Database(":memory:");
    const defaultStorage = createSqliteStorage(defaultDb);
    const defaultHandler = createAppHandler(createAgentBusExecutorApp());
    await runMigrate(defaultHandler, defaultStorage);
    const defaultCfg = await invokeTool(defaultHandler, defaultStorage, "config.get", {});
    expect(defaultCfg.value).toMatchObject({
      olympusUrl: "https://api.sibylline.group",
      executorMcpUrl: "https://mcp.executor.sh/mcp",
      hasOlympusToken: false,
      hasWebhookSecret: false,
      hasExecutorToken: false,
    });
    defaultDb.close();

    const app = createAgentBusExecutorApp({ now: () => nowMs });
    const handler = createAppHandler(app);
    await runMigrate(handler, storage);

    // Assert Executor defineProvider app account contract (hosts, plain, raw, .many())
    const reqs = await readRequirements(handler);
    expect(reqs.accounts.app.agentBus.cardinality).toBe("many");
    expect(reqs.accounts.app.agentBus.definition.name).toBe("Agent Bus");
    expect(reqs.accounts.app.agentBus.definition.hosts).toEqual(["api.sibylline.group", "mcp.executor.sh"]);
    expect(reqs.accounts.app.agentBus.definition.auth.credentials.plain).toEqual([
      "executorMcpUrl",
      "olympusUrl",
      "webhookUrl",
    ]);
    expect(reqs.accounts.app.agentBus.definition.auth.credentials.raw).toEqual(["webhookSecret"]);
    expect(reqs.accounts.app.executorMcp.cardinality).toBe("many");
    expect(reqs.accounts.app.executorMcp.definition.name).toBe("Executor MCP");
    expect(reqs.accounts.app.executorMcp.definition.hosts).toEqual(["mcp.executor.sh"]);
    expect(reqs.accounts.app.executorMcp.definition.auth.oauth.type).toBe("oauth2");
    expect(reqs.accounts.app.executorMcp.definition.auth.oauth.discover).toBe("https://mcp.executor.sh/mcp");
    expect(reqs.accounts.app.executorMcp.definition.auth.oauth.scopes).toEqual(["mcp", "offline_access"]);

    // Assert zero secret fields in tool input schemas
    const tools = await readToolCatalog(handler);
    const configureProps = Object.keys(tools.find((t) => t.name === "config.configure")?.inputSchema?.properties ?? {});
    expect(configureProps.sort()).toEqual(["allowInsecureHttp", "executorMcpUrl", "olympusUrl", "webhookUrl"]);
    const subscribeProps = Object.keys(tools.find((t) => t.name === "routes.subscribe")?.inputSchema?.properties ?? {});
    expect(subscribeProps).not.toContain("webhookSecret");
    const verifyProps = Object.keys(tools.find((t) => t.name === "webhooks.verify")?.inputSchema?.properties ?? {});
    expect(verifyProps).not.toContain("secret");

    const linkedAccounts = makeLinkedAccounts(reqs.accounts.app.agentBus.definition, {
      olympusToken,
      webhookSecret: secret,
      executorToken,
    });

    const webhookUrl = `${baseUrl}/v1/webhooks/executor/01J00000000000000000000001/tok`;
    const cfgRes = await invokeTool(
      handler,
      storage,
      "config.configure",
      {
        olympusUrl: baseUrl,
        executorMcpUrl: `${baseUrl}/mcp`,
        webhookUrl,
        allowInsecureHttp: true,
      },
      linkedAccounts,
    );
    expect(cfgRes.value).toMatchObject({
      olympusUrl: baseUrl,
      executorMcpUrl: `${baseUrl}/mcp`,
      webhookUrl,
      allowInsecureHttp: true,
      hasOlympusToken: true,
      hasWebhookSecret: true,
      hasExecutorToken: true,
      updatedAt: "2026-12-08T00:00:00.000Z",
    });

    const readCfg = await invokeTool(handler, storage, "config.get", {}, linkedAccounts);
    expect(readCfg.value).toMatchObject({
      olympusUrl: baseUrl,
      webhookUrl,
      hasOlympusToken: true,
      hasWebhookSecret: true,
      hasExecutorToken: true,
      updatedAt: "2026-12-08T00:00:00.000Z",
    });

    // Confirm SQLite contains ZERO secrets!
    const rawConfigRow = JSON.stringify(db.query("SELECT * FROM bus_config").all());
    expect(rawConfigRow).not.toContain(olympusToken);
    expect(rawConfigRow).not.toContain(secret);
    expect(rawConfigRow).not.toContain(executorToken);

    // Subscribe with arguments + list + declared event emission
    const subRes = await invokeTool(
      handler,
      storage,
      "routes.subscribe",
      {
        eventName: "executor.app_event",
        routeKey: "tracker:issue.opened",
        arguments: { app: "tracker", event: "issue.opened" },
        ttlMs: 86_400_000,
      },
      linkedAccounts,
    );
    expect(subRes.value).toMatchObject({
      routeKey: "tracker:issue.opened",
      eventName: "executor.app_event",
      arguments: { app: "tracker", event: "issue.opened" },
      subscriptionId: "evs_app_1",
      status: "active",
    });
    expect(subRes.events?.some((e) => e.name === "route.updated")).toBe(true);
    expect(mcpCalls.at(-1)?.auth).toBe(`Bearer ${executorToken}`);

    const listRes = await invokeTool(handler, storage, "routes.list", { limit: 10 }, linkedAccounts);
    expect(listRes.value as unknown[]).toHaveLength(1);
    expect((listRes.value as { arguments?: unknown }[])[0]?.arguments).toEqual({ app: "tracker", event: "issue.opened" });

    // Advance clock past refreshBefore -> renewDue preserves arguments and refreshes route
    nowMs = Date.parse("2026-12-14T12:00:00.000Z");
    const renewed = await invokeTool(handler, storage, "routes.renewDue", { force: false }, linkedAccounts);
    expect(renewed.value).toMatchObject({
      checked: 1,
      failed: [],
    });
    expect((renewed.value as { renewed: { subscriptionId: string; arguments?: unknown }[] }).renewed[0]).toMatchObject({
      subscriptionId: "evs_app_2",
      arguments: { app: "tracker", event: "issue.opened" },
    });

    // Standing-gated wake & passive context
    const wakeRes = await invokeTool(
      handler,
      storage,
      "channel.sendWake",
      {
        to: "session:ses_local_1",
        body: "Issue opened on tracker",
        kind: "agent.steer",
        delivery: "steer",
      },
      linkedAccounts,
    );
    expect(wakeRes.value).toMatchObject({ status: "delivered", httpStatus: 202 });
    expect(wakeRes.events?.some((e) => e.name === "wake.sent")).toBe(true);
    expect(publishedAuthHeaders.at(-1)).toBe(`Bearer ${olympusToken}`);

    // Failed wake still writes audit row with status=failed
    nextPublishStatus = 403;
    const failedWake = await invokeTool(
      handler,
      storage,
      "channel.sendWake",
      {
        to: "agent:planner",
        body: "Blocked wake",
        kind: "agent.nudge",
        delivery: "queue",
      },
      linkedAccounts,
    );
    expect(failedWake.value).toMatchObject({ status: "failed", httpStatus: 403 });
    nextPublishStatus = 202;

    const ctxNotice = await invokeTool(
      handler,
      storage,
      "channel.postContext",
      {
        to: "repo:acme/web",
        body: "Build recovered",
      },
      linkedAccounts,
    );
    expect(ctxNotice.value).toMatchObject({ status: "delivered" });

    // Verify signed Standard Webhooks delivery using linked account webhookSecret
    const tsSec = Math.floor(nowMs / 1000);
    const rawBody = JSON.stringify({
      name: "tracker.issue.opened",
      eventId: "evt_verify_1",
      timestamp: "2026-12-14T12:00:00.000Z",
      data: { secretText: "never copied" },
    });
    const sig = await signStandardWebhook(secret, "msg_v1", tsSec, rawBody);
    const ver = await invokeTool(
      handler,
      storage,
      "webhooks.verify",
      {
        webhookId: "msg_v1",
        webhookTimestamp: String(tsSec),
        webhookSignature: sig,
        rawBody,
      },
      linkedAccounts,
    );
    expect(ver.value).toMatchObject({ verified: true, kind: "event", app: "tracker", event: "issue.opened" });

    // Unsubscribe passes canonical 2026-07-28 { name, arguments, delivery: { mode: "webhook", url } }
    const unsub = await invokeTool(
      handler,
      storage,
      "routes.unsubscribe",
      { routeKey: "tracker:issue.opened" },
      linkedAccounts,
    );
    expect(unsub.value).toMatchObject({ status: "unsubscribed", arguments: { app: "tracker", event: "issue.opened" } });
    expect(mcpCalls.at(-1)).toEqual({
      method: "events/unsubscribe",
      auth: `Bearer ${executorToken}`,
      params: {
        name: "executor.app_event",
        arguments: { app: "tracker", event: "issue.opened" },
        delivery: { mode: "webhook", url: webhookUrl },
        _meta: {
          "io.modelcontextprotocol/protocolVersion": "2026-07-28",
          "io.modelcontextprotocol/clientCapabilities": { extensions: { "io.modelcontextprotocol/events": {} } },
        },
      },
    });

    // Audit log recorded renewal + 2 wakes + 1 context = 4 rows
    const deliveries = await invokeTool(handler, storage, "deliveries.list", { limit: 20 }, linkedAccounts);
    expect((deliveries.value as unknown[]).length).toBe(4);

    // React 19 UI SSR sanity check
    const html = renderToStaticMarkup(createElement("div", { className: "ab-shell" }, "Agent Bus for Executor"));
    expect(html).toContain("Agent Bus for Executor");
    db.close();
  });

  // admits: integration: proves two fresh createAgentBusExecutorApp instances backed by the same SQLite DB and provider account preserve non-secret config and secrets across cold isolate recycling, never evaluate Date.now() during module construction, and keep unlinked .many() read tools working while failing closed on secret-requiring actions.
  it("persists non-secret config in SQLite and resolves provider secrets across cold isolate restarts without top-level Date.now()", async () => {
    publishedBodies.length = 0;
    publishedAuthHeaders.length = 0;
    mcpCalls.length = 0;

    const db = new Database(":memory:");
    const storage = createSqliteStorage(db);
    const secret = generateWebhookSecret();
    const olympusToken = ["sib", "coldrestarttoken1234"].join("_");
    const executorToken = ["exc", "coldrestartmcp12345"].join("_");
    const webhookUrl = `${baseUrl}/v1/webhooks/executor/01J00000000000000000000002/coldtok`;

    // Simulate Cloudflare workerd clock: Date.now() returns 0 at top-level module evaluation, real time during requests.
    const T0 = Date.parse("2026-12-08T11:59:00.000Z");
    const T1 = Date.parse("2026-12-08T12:00:00.000Z");
    const T2 = Date.parse("2026-12-08T12:05:00.000Z");
    let requestActive = false;
    let currentMs = T0;
    const workerdClock = () => (requestActive ? currentMs : 0);

    // Isolate A constructed while requestActive === false (workerd top-level Date.now() === 0)
    const isolateA = createAppHandler(createAgentBusExecutorApp({ now: workerdClock }));
    await runMigrate(isolateA, storage);
    const reqs = await readRequirements(isolateA);
    const linkedAccounts = makeLinkedAccounts(reqs.accounts.app.agentBus.definition, {
      olympusToken,
      webhookSecret: secret,
      executorToken,
    });

    // Unconfigured config.get during a request must NOT return 1970-01-01T00:00:00.000Z
    requestActive = true;
    const beforeCfg = await invokeTool(isolateA, storage, "config.get", {}, EMPTY_ACCOUNTS);
    expect(beforeCfg.value).toMatchObject({
      updatedAt: "2026-12-08T11:59:00.000Z",
      hasOlympusToken: false,
      hasWebhookSecret: false,
      hasExecutorToken: false,
    });

    // Configure non-secret settings on Isolate A at T1
    currentMs = T1;
    const configured = await invokeTool(
      isolateA,
      storage,
      "config.configure",
      {
        olympusUrl: baseUrl,
        executorMcpUrl: `${baseUrl}/mcp`,
        webhookUrl,
        allowInsecureHttp: true,
      },
      linkedAccounts,
    );
    expect(configured.value).toMatchObject({
      olympusUrl: baseUrl,
      executorMcpUrl: `${baseUrl}/mcp`,
      webhookUrl,
      allowInsecureHttp: true,
      updatedAt: "2026-12-08T12:00:00.000Z",
      hasOlympusToken: true,
      hasWebhookSecret: true,
      hasExecutorToken: true,
    });

    // Cold-restart Isolate B at T2 with NO initialConfig URLs or secrets, backed by the same SQLite DB + account
    requestActive = false;
    currentMs = T2;
    const isolateB = createAppHandler(createAgentBusExecutorApp({ now: workerdClock }));
    requestActive = true;

    const coldCfg = await invokeTool(isolateB, storage, "config.get", {}, linkedAccounts);
    expect(coldCfg.value).toEqual({
      olympusUrl: baseUrl,
      executorMcpUrl: `${baseUrl}/mcp`,
      webhookUrl,
      allowInsecureHttp: true,
      hasOlympusToken: true,
      hasWebhookSecret: true,
      hasExecutorToken: true,
      updatedAt: "2026-12-08T12:00:00.000Z",
    });

    // Every operational tool works on cold Isolate B without re-running config.configure
    const sub = await invokeTool(
      isolateB,
      storage,
      "routes.subscribe",
      { eventName: "executor.app_event", routeKey: "cold:route", arguments: { app: "linear" } },
      linkedAccounts,
    );
    expect(sub.value).toMatchObject({ routeKey: "cold:route", webhookUrl, status: "active" });
    expect(mcpCalls.at(-1)?.auth).toBe(`Bearer ${executorToken}`);

    const oauthAccessToken = ["oauth", "executormcptoken9876"].join("_");
    const oauthOnlyAccounts = makeLinkedAccounts(
      reqs.accounts.app.agentBus.definition,
      { olympusToken, webhookSecret: secret },
      "acc_agent_bus_oauth",
      { definition: reqs.accounts.app.executorMcp.definition, accessToken: oauthAccessToken },
    );
    const oauthSub = await invokeTool(
      isolateB,
      storage,
      "routes.subscribe",
      { eventName: "executor.app_event", routeKey: "oauth:route", arguments: { app: "mandate" } },
      oauthOnlyAccounts,
    );
    expect(oauthSub.value).toMatchObject({ routeKey: "oauth:route", status: "active" });
    expect(mcpCalls.at(-1)?.auth).toBe(`Bearer ${oauthAccessToken}`);

    const renew = await invokeTool(isolateB, storage, "routes.renewDue", { force: true }, linkedAccounts);
    expect(renew.value).toMatchObject({ checked: 2, failed: [] });

    const wake = await invokeTool(
      isolateB,
      storage,
      "channel.sendWake",
      { to: "session:ses_cold_1", body: "Cold isolate wake", kind: "agent.steer", delivery: "steer" },
      linkedAccounts,
    );
    expect(wake.value).toMatchObject({ status: "delivered", httpStatus: 202 });
    expect(publishedAuthHeaders.at(-1)).toBe(`Bearer ${olympusToken}`);

    const tsSec = Math.floor(T2 / 1000);
    const rawBody = JSON.stringify({
      name: "linear.issue.created",
      eventId: "evt_cold_1",
      timestamp: new Date(T2).toISOString(),
    });
    const sig = await signStandardWebhook(secret, "msg_cold_1", tsSec, rawBody);
    const verified = await invokeTool(
      isolateB,
      storage,
      "webhooks.verify",
      { webhookId: "msg_cold_1", webhookTimestamp: String(tsSec), webhookSignature: sig, rawBody },
      linkedAccounts,
    );
    expect(verified.value).toMatchObject({ verified: true, kind: "event", app: "linear", event: "issue.created" });

    const unsub = await invokeTool(isolateB, storage, "routes.unsubscribe", { routeKey: "cold:route" }, linkedAccounts);
    expect(unsub.value).toMatchObject({ status: "unsubscribed", webhookUrl });

    // Cold Isolate C with NO linked account (.many() === []): reads succeed, secret-requiring calls fail closed
    const isolateC = createAppHandler(createAgentBusExecutorApp({ now: workerdClock }));
    const unlinkedCfg = await invokeTool(isolateC, storage, "config.get", {}, EMPTY_ACCOUNTS);
    expect(unlinkedCfg.value).toEqual({
      olympusUrl: baseUrl,
      executorMcpUrl: `${baseUrl}/mcp`,
      webhookUrl,
      allowInsecureHttp: true,
      hasOlympusToken: false,
      hasWebhookSecret: false,
      hasExecutorToken: false,
      updatedAt: "2026-12-08T12:00:00.000Z",
    });
    const unlinkedRoutes = await invokeTool(isolateC, storage, "routes.list", { limit: 10 }, EMPTY_ACCOUNTS);
    expect((unlinkedRoutes.value as unknown[]).length).toBe(2);

    const unlinkedSub = await invokeToolRaw(
      isolateC,
      storage,
      "routes.subscribe",
      { eventName: "executor.app_event" },
      EMPTY_ACCOUNTS,
    );
    expect(unlinkedSub.body.ok).toBe(false);

    const unlinkedWake = await invokeToolRaw(
      isolateC,
      storage,
      "channel.sendWake",
      { to: "session:ses_cold_1", body: "No creds" },
      EMPTY_ACCOUNTS,
    );
    expect(unlinkedWake.body.ok).toBe(false);

    const unlinkedVerify = await invokeTool(
      isolateC,
      storage,
      "webhooks.verify",
      { webhookId: "msg_cold_1", webhookTimestamp: String(tsSec), webhookSignature: sig, rawBody },
      EMPTY_ACCOUNTS,
    );
    expect(unlinkedVerify.value).toEqual({ verified: false, reason: "no_secret" });

    // Fresh DB with plain() URLs supplied via linked account works immediately before config.configure
    const freshDb = new Database(":memory:");
    const freshStorage = createSqliteStorage(freshDb);
    const isolateD = createAppHandler(createAgentBusExecutorApp({ now: workerdClock }));
    await runMigrate(isolateD, freshStorage);
    const accountsWithPlainUrls = makeLinkedAccounts(reqs.accounts.app.agentBus.definition, {
      olympusToken,
      webhookSecret: secret,
      olympusUrl: baseUrl,
      executorMcpUrl: `${baseUrl}/mcp`,
      webhookUrl,
    });
    const plainCfg = await invokeTool(isolateD, freshStorage, "config.get", {}, accountsWithPlainUrls);
    expect(plainCfg.value).toMatchObject({
      olympusUrl: baseUrl,
      executorMcpUrl: `${baseUrl}/mcp`,
      webhookUrl,
      hasOlympusToken: true,
      hasWebhookSecret: true,
      hasExecutorToken: false,
    });

    freshDb.close();
    db.close();
  });

  // admits: integration: non-2xx POST /v1/bus/publish refusals through apps/host must surface validated RFC 7807 problem+json codes in channel.postContext and channel.sendWake without echoing raw upstream bodies or secret-prefixed values into responses or SQLite deliveries.
  it("surfaces safe problem+json refusal codes in channel.postContext and channel.sendWake without echoing raw bodies or tokens", async () => {
    const db = new Database(":memory:");
    const storage = createSqliteStorage(db);
    const olympusToken = ["sib", "refusaldetailtoken123"].join("_");
    const leakedSecret = ["sib", "neverechoedsecret9876"].join("_");
    const nowMs = Date.parse("2026-12-10T00:00:00.000Z");

    const handler = createAppHandler(
      createAgentBusExecutorApp({
        olympusUrl: baseUrl,
        olympusToken,
        allowInsecureHttp: true,
        now: () => nowMs,
      }),
    );
    await runMigrate(handler, storage);

    try {
      // RFC 7807 problem+json refusal on postContext surfaces `(member_required)`.
      nextPublishStatus = 403;
      nextPublishContentType = "application/problem+json";
      nextPublishBody = {
        type: "urn:hera:error:member_required",
        title: "Forbidden",
        status: 403,
        code: "member_required",
        detail: "Raw upstream prose that must not be echoed",
      };
      const ctxRefused = await invokeTool(handler, storage, "channel.postContext", {
        to: "repo:acme/web",
        body: "Passive context probe",
      });
      expect(ctxRefused.value).toMatchObject({
        status: "failed",
        httpStatus: 403,
        detail: "Olympus refused duck.context with HTTP 403 (member_required)",
      });

      // RFC 7807 problem+json refusal on sendWake surfaces `(scope_denied)` and drops raw body.
      nextPublishStatus = 403;
      nextPublishContentType = "application/problem+json";
      nextPublishBody = {
        type: "urn:hera:error:scope_denied",
        title: "Forbidden",
        status: 403,
        code: "scope_denied",
        detail: `Should never appear: ${leakedSecret}`,
      };
      const wakeRefused = await invokeTool(handler, storage, "channel.sendWake", {
        to: "agent:planner",
        body: "Wake probe",
        kind: "agent.nudge",
        delivery: "queue",
      });
      expect(wakeRefused.value).toMatchObject({
        status: "failed",
        httpStatus: 403,
        detail: "Olympus refused publish with HTTP 403 (scope_denied)",
      });

      // Mixed-case safe code (`/^[a-z0-9_.-]{1,64}$/i`) is preserved.
      nextPublishStatus = 429;
      nextPublishContentType = "application/problem+json";
      nextPublishBody = { code: "Rate_Limited.v2", status: 429 };
      const rateLimited = await invokeTool(handler, storage, "channel.postContext", {
        to: "repo:acme/web",
        body: "Rate limit probe",
      });
      expect(rateLimited.value).toMatchObject({
        status: "failed",
        httpStatus: 429,
        detail: "Olympus refused duck.context with HTTP 429 (Rate_Limited.v2)",
      });

      // Non-JSON raw upstream body echoing a token is never reflected in detail or SQLite.
      nextPublishStatus = 502;
      nextPublishContentType = "text/plain";
      nextPublishBody = `upstream proxy error echoing ${leakedSecret}`;
      const rawWake = await invokeTool(handler, storage, "channel.sendWake", {
        to: "agent:planner",
        body: "Raw error probe",
      });
      expect(rawWake.value).toMatchObject({
        status: "failed",
        httpStatus: 502,
        detail: "Olympus refused publish with HTTP 502",
      });
      const rawCtx = await invokeTool(handler, storage, "channel.postContext", {
        to: "repo:acme/web",
        body: "Raw ctx probe",
      });
      expect(rawCtx.value).toMatchObject({
        status: "failed",
        httpStatus: 502,
        detail: "Olympus refused duck.context with HTTP 502",
      });

      // Hostile JSON carrying a secret-prefixed or unsafe `code` is suppressed.
      nextPublishStatus = 403;
      nextPublishContentType = "application/problem+json";
      nextPublishBody = { code: leakedSecret };
      const secretCodeWake = await invokeTool(handler, storage, "channel.sendWake", {
        to: "agent:planner",
        body: "Secret code probe",
      });
      expect(secretCodeWake.value).toMatchObject({
        status: "failed",
        httpStatus: 403,
        detail: "Olympus refused publish with HTTP 403",
      });

      nextPublishBody = { code: "unsafe code with spaces!" };
      const unsafeCodeCtx = await invokeTool(handler, storage, "channel.postContext", {
        to: "repo:acme/web",
        body: "Unsafe code probe",
      });
      expect(unsafeCodeCtx.value).toMatchObject({
        status: "failed",
        httpStatus: 403,
        detail: "Olympus refused duck.context with HTTP 403",
      });

      const deliveriesJson = JSON.stringify(db.query("SELECT detail FROM deliveries").all());
      expect(deliveriesJson).toContain("(member_required)");
      expect(deliveriesJson).toContain("(scope_denied)");
      expect(deliveriesJson).not.toContain(leakedSecret);
      expect(deliveriesJson).not.toContain("Raw upstream prose");
      expect(deliveriesJson).not.toContain("upstream proxy error");
    } finally {
      nextPublishStatus = 202;
      nextPublishBody = null;
      nextPublishContentType = null;
      db.close();
    }
  });
});
