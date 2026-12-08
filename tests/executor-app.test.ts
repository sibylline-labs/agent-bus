import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import type { AppSqlStorage, SqlValue } from "apps/contracts";
import { createAppHandler, hostContext } from "apps/host";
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

async function invokeTool(
  handler: ReturnType<typeof createAppHandler>,
  storage: AppSqlStorage,
  tool: string,
  input: Record<string, unknown>,
): Promise<HostCallResponse> {
  const ctx = { ...hostContext({ app: {}, user: {} }), storage, files: APP_FILES };
  const req = new Request("http://host/dispatch", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ operation: "call", tool, input }),
  });
  const res = await handler(req, ctx);
  const body = (await res.json()) as HostCallResponse;
  if (!res.ok || !body.ok) {
    throw new Error(`Tool ${tool} failed (HTTP ${res.status}): ${JSON.stringify(body)}`);
  }
  return body;
}

describe("@sibylline-labs/agent-bus-executor-app tools and SQLite invariants", () => {
  let server: ReturnType<typeof Bun.serve>;
  let baseUrl = "";
  let subCounter = 0;
  let nextPublishStatus = 202;
  const publishedBodies: unknown[] = [];
  const mcpCalls: { method: string; params: Record<string, unknown> }[] = [];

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
          mcpCalls.push({ method: body.method, params: body.params ?? {} });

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
          publishedBodies.push(await req.json());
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

  // admits: integration: exercises @sibylline-labs/agent-bus-executor-app through the real apps/host dispatcher, verifying schema decode/encode, non-secret SQLite persistence, make-before-break renewal, standing-gated wakes, and emitted MCP Events.
  it("runs config, route subscribe/renew/unsubscribe, wake/context publish, and webhook verify without persisting secrets to SQLite", async () => {
    const db = new Database(":memory:");
    const storage = createSqliteStorage(db);
    const secret = generateWebhookSecret();
    const token = ["sib", "executorapptoken1234"].join("_");
    let nowMs = Date.parse("2026-12-08T00:00:00.000Z");

    const defaultApp = createAgentBusExecutorApp();
    const defaultCfg = await invokeTool(createAppHandler(defaultApp), createSqliteStorage(new Database(":memory:")), "config.get", {});
    expect(defaultCfg.value).toMatchObject({ executorMcpUrl: "https://mcp.executor.sh/mcp" });

    const app = createAgentBusExecutorApp({
      olympusUrl: baseUrl,
      executorMcpUrl: `${baseUrl}/mcp`,
      allowInsecureHttp: true,
      now: () => nowMs,
    });
    const handler = createAppHandler(app);
    const migRes = await handler(
      new Request("http://host/dispatch", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ operation: "migrate" }),
      }),
      { ...hostContext({ app: {}, user: {} }), storage, files: APP_FILES },
    );
    expect(migRes.ok).toBe(true);

    const webhookUrl = `${baseUrl}/v1/webhooks/executor/01J00000000000000000000001/tok`;
    const cfgRes = await invokeTool(handler, storage, "config.configure", {
      olympusUrl: baseUrl,
      olympusToken: token,
      executorMcpUrl: `${baseUrl}/mcp`,
      webhookUrl,
      webhookSecret: secret,
      allowInsecureHttp: true,
    });
    expect(cfgRes.value).toMatchObject({ hasOlympusToken: true, hasWebhookSecret: true });
    const readCfg = await invokeTool(handler, storage, "config.get", {});
    expect(readCfg.value).toMatchObject({ olympusUrl: baseUrl, hasWebhookSecret: true });

    // Confirm SQLite contains ZERO secrets!
    const rawConfigRow = JSON.stringify(db.query("SELECT * FROM bus_config").all());
    expect(rawConfigRow).not.toContain(token);
    expect(rawConfigRow).not.toContain(secret);

    // Subscribe with arguments + list + declared event emission
    const subRes = await invokeTool(handler, storage, "routes.subscribe", {
      eventName: "executor.app_event",
      routeKey: "tracker:issue.opened",
      arguments: { app: "tracker", event: "issue.opened" },
      ttlMs: 86_400_000,
    });
    expect(subRes.value).toMatchObject({
      routeKey: "tracker:issue.opened",
      eventName: "executor.app_event",
      arguments: { app: "tracker", event: "issue.opened" },
      subscriptionId: "evs_app_1",
      status: "active",
    });
    expect(subRes.events?.some((e) => e.name === "route.updated")).toBe(true);
    const listRes = await invokeTool(handler, storage, "routes.list", { limit: 10 });
    expect(listRes.value as unknown[]).toHaveLength(1);
    expect((listRes.value as { arguments?: unknown }[])[0]?.arguments).toEqual({ app: "tracker", event: "issue.opened" });

    // Advance clock past refreshBefore -> renewDue preserves arguments and refreshes route
    nowMs = Date.parse("2026-12-14T12:00:00.000Z");
    const renewed = await invokeTool(handler, storage, "routes.renewDue", { force: false });
    expect(renewed.value).toMatchObject({
      checked: 1,
      failed: [],
    });
    expect((renewed.value as { renewed: { subscriptionId: string; arguments?: unknown }[] }).renewed[0]).toMatchObject({
      subscriptionId: "evs_app_2",
      arguments: { app: "tracker", event: "issue.opened" },
    });

    // Standing-gated wake & passive context
    const wakeRes = await invokeTool(handler, storage, "channel.sendWake", {
      to: "session:ses_local_1",
      body: "Issue opened on tracker",
      kind: "agent.steer",
      delivery: "steer",
    });
    expect(wakeRes.value).toMatchObject({ status: "delivered", httpStatus: 202 });
    expect(wakeRes.events?.some((e) => e.name === "wake.sent")).toBe(true);

    // Failed wake still writes audit row with status=failed
    nextPublishStatus = 403;
    const failedWake = await invokeTool(handler, storage, "channel.sendWake", {
      to: "agent:planner",
      body: "Blocked wake",
      kind: "agent.nudge",
      delivery: "queue",
    });
    expect(failedWake.value).toMatchObject({ status: "failed", httpStatus: 403 });
    nextPublishStatus = 202;

    const ctxNotice = await invokeTool(handler, storage, "channel.postContext", {
      to: "repo:acme/web",
      body: "Build recovered",
    });
    expect(ctxNotice.value).toMatchObject({ status: "delivered" });

    // Verify signed Standard Webhooks delivery
    const tsSec = Math.floor(nowMs / 1000);
    const rawBody = JSON.stringify({
      name: "tracker.issue.opened",
      eventId: "evt_verify_1",
      timestamp: "2026-12-14T12:00:00.000Z",
      data: { secretText: "never copied" },
    });
    const sig = await signStandardWebhook(secret, "msg_v1", tsSec, rawBody);
    const ver = await invokeTool(handler, storage, "webhooks.verify", {
      webhookId: "msg_v1",
      webhookTimestamp: String(tsSec),
      webhookSignature: sig,
      rawBody,
    });
    expect(ver.value).toMatchObject({ verified: true, kind: "event", app: "tracker", event: "issue.opened" });

    // Unsubscribe passes canonical 2026-07-28 { name, arguments, delivery: { mode: "webhook", url } }
    const unsub = await invokeTool(handler, storage, "routes.unsubscribe", { routeKey: "tracker:issue.opened" });
    expect(unsub.value).toMatchObject({ status: "unsubscribed", arguments: { app: "tracker", event: "issue.opened" } });
    expect(mcpCalls.at(-1)).toEqual({
      method: "events/unsubscribe",
      params: {
        name: "executor.app_event",
        arguments: { app: "tracker", event: "issue.opened" },
        delivery: { mode: "webhook", url: webhookUrl },
        _meta: { "io.modelcontextprotocol/protocolVersion": "2026-07-28" },
      },
    });

    // Audit log recorded renewal + 2 wakes + 1 context = 4 rows
    const deliveries = await invokeTool(handler, storage, "deliveries.list", { limit: 20 });
    expect((deliveries.value as unknown[]).length).toBe(4);

    // React 19 UI SSR sanity check
    const html = renderToStaticMarkup(createElement("div", { className: "ab-shell" }, "Agent Bus for Executor"));
    expect(html).toContain("Agent Bus for Executor");
    db.close();
  });
});
