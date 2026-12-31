/**
 * Live local Executor `workerd` E2E test for `@sibylline-labs/agent-bus-executor-app`.
 *
 * Spawns an isolated `executor serve` instance on loopback, bundles and deploys
 * `@sibylline-labs/agent-bus-executor-app` (server bundle + SQLite migration + React 19 UI)
 * into real `workerd`, and invokes its MCP tools end to end against loopback Executor MCP
 * and Olympus Bus endpoints, including proving SQLite config persists across a fresh redeploy.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { join, relative, resolve } from "node:path";
import { generateWebhookSecret, signStandardWebhook } from "@sibylline-labs/agent-bus/core";

const REPO_ROOT = resolve(import.meta.dir, "../..");

function randomHex(byteCount: number): string {
  const buf = crypto.getRandomValues(new Uint8Array(byteCount));
  return [...buf].map((b) => b.toString(16).padStart(2, "0")).join("");
}

async function allocatePort(): Promise<number> {
  return new Promise((resolvePort, reject) => {
    const srv = createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      if (addr === null || typeof addr === "string") {
        srv.close(() => reject(new Error("Failed to allocate loopback port")));
        return;
      }
      const { port } = addr;
      srv.close(() => resolvePort(port));
    });
  });
}

function parseSseOrJson(text: string): Record<string, unknown> {
  const trimmed = text.trim();
  if (trimmed.startsWith("{")) return JSON.parse(trimmed) as Record<string, unknown>;
  const dataLines = trimmed
    .split("\n")
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(5).trim())
    .filter(Boolean);
  const last = dataLines.at(-1);
  if (!last) throw new Error(`Unexpected non-JSON MCP response: ${trimmed.slice(0, 200)}`);
  return JSON.parse(last) as Record<string, unknown>;
}

async function mcpPost(
  url: string,
  apiKey: string | undefined,
  body: Record<string, unknown>,
  sessionId?: string,
): Promise<{ readonly data: Record<string, unknown>; readonly sessionId: string | null }> {
  const headers: Record<string, string> = {
    "content-type": "application/json",
    accept: "application/json, text/event-stream",
  };
  if (apiKey) headers.authorization = `Bearer ${apiKey}`;
  if (sessionId) headers["mcp-session-id"] = sessionId;
  const res = await fetch(url, { method: "POST", headers, body: JSON.stringify(body) });
  const text = await res.text();
  if (!res.ok) throw new Error(`MCP HTTP ${res.status}: ${text.slice(0, 300)}`);
  return { data: parseSseOrJson(text), sessionId: res.headers.get("mcp-session-id") };
}

interface ExecutorCallResult {
  readonly ok: boolean;
  readonly value?: unknown;
  readonly error?: unknown;
}

async function callExecutorTool(
  mcpUrl: string,
  apiKey: string | undefined,
  sessionId: string,
  path: string,
  input: Record<string, unknown>,
  rpcId: number,
): Promise<ExecutorCallResult> {
  const { data: rpc } = await mcpPost(
    mcpUrl,
    apiKey,
    {
      jsonrpc: "2.0",
      id: rpcId,
      method: "tools/call",
      params: { name: "call", arguments: { calls: { path, input } } },
    },
    sessionId,
  );
  if (rpc.error) return { ok: false, error: rpc.error };
  const result = rpc.result as { content?: Array<{ text?: string }>; isError?: boolean };
  const firstText = result.content?.[0]?.text;
  if (!firstText) return { ok: !result.isError, value: result };
  const envelope = JSON.parse(firstText) as {
    status?: string;
    execution?: { ok?: boolean; value?: { ok?: boolean; value?: unknown; error?: unknown }; error?: unknown };
    error?: unknown;
  };
  if (envelope.execution) {
    if (!envelope.execution.ok) return { ok: false, error: envelope.execution.error ?? envelope };
    const inner = envelope.execution.value;
    if (inner && typeof inner === "object" && "ok" in inner) {
      return { ok: Boolean(inner.ok), value: inner.value, error: inner.error };
    }
    return { ok: true, value: inner };
  }
  return { ok: !result.isError && envelope.status === "completed", value: envelope, error: envelope.error };
}

async function waitForExecutorReady(mcpUrl: string, apiKey: string | undefined, timeoutMs = 20_000): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  let lastError = "not started";
  while (Date.now() < deadline) {
    try {
      const res = await mcpPost(mcpUrl, apiKey, {
        jsonrpc: "2.0",
        id: 1,
        method: "initialize",
        params: {
          protocolVersion: "2025-03-26",
          capabilities: {},
          clientInfo: { name: "agent-bus-e2e", version: "0.1.0" },
        },
      });
      if (res.data.result && res.sessionId) return res.sessionId;
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
    }
    await Bun.sleep(200);
  }
  throw new Error(`executor serve did not become ready within ${timeoutMs}ms: ${lastError}`);
}

async function buildDeployFiles(
  scratchDir: string,
  tag: string,
  initialConfigSource: string,
): Promise<{ path: string; content: string }[]> {
  const entryShim = join(scratchDir, `app-entry-${tag}.ts`);
  writeFileSync(
    entryShim,
    `import { createAgentBusExecutorApp } from ${JSON.stringify(join(REPO_ROOT, "packages/executor-app/src/index.ts"))};\n` +
      `export default createAgentBusExecutorApp(${initialConfigSource});\n`,
    "utf8",
  );
  const built = await Bun.build({
    entrypoints: [entryShim],
    target: "browser",
    format: "esm",
    external: ["apps", "apps/*"],
  });
  if (!built.success) {
    throw new Error(`Bun.build failed: ${built.logs.map((l) => l.message).join("; ")}`);
  }
  const bundledIndex = await built.outputs[0]!.text();
  const appDir = join(REPO_ROOT, "packages/executor-app");
  return [
    {
      path: "package.json",
      content: JSON.stringify(
        {
          name: "agent-bus-executor-app",
          version: "0.1.0",
          type: "module",
          dependencies: {
            "@sibylline-labs/ui": "0.5.5",
            apps: "0.0.1-beta.143",
            "class-variance-authority": "0.7.1",
            clsx: "2.1.1",
            react: "19.3.1",
            "react-dom": "19.3.1",
            "tailwind-merge": "3.7.3",
          },
        },
        null,
        2,
      ),
    },
    { path: "index.ts", content: bundledIndex },
    { path: "src/schema.ts", content: readFileSync(join(appDir, "src/schema.ts"), "utf8") },
    { path: "migrations/0001_agent_bus.sql", content: readFileSync(join(appDir, "migrations/0001_agent_bus.sql"), "utf8") },
    {
      path: "migrations/0002_event_route_arguments.sql",
      content: readFileSync(join(appDir, "migrations/0002_event_route_arguments.sql"), "utf8"),
    },
    ...readdirSync(join(appDir, "ui"), { recursive: true, withFileTypes: true })
      .filter((entry) => entry.isFile())
      .map((entry) => {
        const file = join(entry.parentPath, entry.name);
        return { path: relative(appDir, file), content: readFileSync(file, "utf8") };
      }),
  ];
}

describe("Live local Executor workerd runtime E2E (@sibylline-labs/agent-bus-executor-app)", () => {
  const scratchDir = join(REPO_ROOT, "data/scratch", `executor-runtime-e2e-${randomHex(6)}`);
  const WEBHOOK_SECRET = generateWebhookSecret();
  const OLYMPUS_TOKEN = ["sib", "workerdtest1234567890"].join("_");

  let executorProc: ReturnType<typeof Bun.spawn> | null = null;
  let upstreamServer: ReturnType<typeof Bun.serve> | null = null;
  let upstreamUrl = "";
  let mcpUrl = "";
  let mcpSessionId = "";
  let apiKey: string | undefined;
  let appId = "";
  let appSlug = "";
  let nextRpcId = 10;
  let subSeq = 0;
  const publishedWakes: unknown[] = [];
  const mcpCalls: { method: string; params: Record<string, unknown> }[] = [];

  beforeAll(async () => {
    mkdirSync(scratchDir, { recursive: true });

    // 1. Loopback upstream server acting as Executor MCP Events host + Olympus Bus publish API
    upstreamServer = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      async fetch(req) {
        const url = new URL(req.url);
        if (url.pathname === "/mcp" && req.method === "POST") {
          const rpc = (await req.json()) as { id: number; method: string; params?: Record<string, unknown> };
          expect(req.headers.get("mcp-protocol-version")).toBe("2026-07-28");
          expect(req.headers.get("mcp-method")).toBe(rpc.method);
          expect(req.headers.get("accept")).toBe("application/json, text/event-stream");
          expect((rpc.params?._meta as Record<string, unknown> | undefined)?.["io.modelcontextprotocol/protocolVersion"]).toBe(
            "2026-07-28",
          );
          mcpCalls.push({ method: rpc.method, params: rpc.params ?? {} });

          if (rpc.method === "events/subscribe") {
            const p = rpc.params as {
              name: string;
              arguments: Record<string, unknown>;
              delivery: { mode: string; url: string; secret: string };
              ttlMs: number;
            };
            expect(typeof p.name).toBe("string");
            expect(typeof p.arguments).toBe("object");
            expect(p.delivery.mode).toBe("webhook");
            expect(typeof p.ttlMs).toBe("number");
            const subId = `evs_wd_${++subSeq}`;
            const refreshBefore = new Date(Date.now() + 6 * 24 * 60 * 60 * 1000).toISOString();
            const resBody = {
              jsonrpc: "2.0",
              id: rpc.id,
              result: { id: subId, refreshBefore, resultType: "complete" },
            };
            if (subSeq > 1) {
              return new Response(`event: message\ndata: ${JSON.stringify(resBody)}\n\n`, {
                headers: { "content-type": "text/event-stream" },
              });
            }
            return Response.json(resBody);
          }
          if (rpc.method === "events/unsubscribe") {
            const p = rpc.params as {
              name: string;
              arguments: Record<string, unknown>;
              delivery: { mode: string; url: string };
            };
            expect(typeof p.name).toBe("string");
            expect(typeof p.arguments).toBe("object");
            expect(p.delivery.mode).toBe("webhook");
            expect(typeof p.delivery.url).toBe("string");
            return Response.json({ jsonrpc: "2.0", id: rpc.id, result: { ok: true } });
          }
        }
        if (url.pathname === "/v1/bus/publish" && req.method === "POST") {
          if (req.headers.get("authorization") !== `Bearer ${OLYMPUS_TOKEN}`) {
            return Response.json({ error: "unauthorized" }, { status: 401 });
          }
          publishedWakes.push(await req.json());
          return Response.json({ ok: true }, { status: 202 });
        }
        return new Response("not found", { status: 404 });
      },
    });
    upstreamUrl = `http://127.0.0.1:${upstreamServer.port}`;

    // 2. Spawn isolated local `executor serve`
    const port = await allocatePort();
    const dataDir = join(scratchDir, "executor-data");
    mkdirSync(dataDir, { recursive: true });
    apiKey = `e2e_${randomHex(16)}`;
    const env: Record<string, string> = {};
    for (const [k, v] of Object.entries(process.env)) {
      if (v !== undefined && k !== "EXECUTOR_KEY_STORAGE") env[k] = v;
    }
    env.EXECUTOR_DATA_DIR = dataDir;
    env.EXECUTOR_PORT = String(port);
    env.EXECUTOR_API_KEY = apiKey;
    env.EXECUTOR_ENCRYPTION_KEY = randomHex(32);
    executorProc = Bun.spawn(["executor", "serve"], { env, stdout: "pipe", stderr: "pipe" });
    mcpUrl = `http://127.0.0.1:${port}/mcp`;
    mcpSessionId = await waitForExecutorReady(mcpUrl, apiKey);

    // 3. Bundle & deploy initial app without webhookUrl in initialConfig
    const deployFiles = await buildDeployFiles(
      scratchDir,
      "v1",
      JSON.stringify({
        olympusToken: OLYMPUS_TOKEN,
        webhookSecret: WEBHOOK_SECRET,
      }),
    );

    const created = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      "tools.executor.appManagement.create",
      { body: { name: "agentbusdemo", files: deployFiles } },
      nextRpcId++,
    );
    if (!created.ok) throw new Error(`appManagement.create failed: ${JSON.stringify(created.error)}`);
    const createdObj = created.value as { id: string; slug: string };
    appId = createdObj.id;
    appSlug = createdObj.slug;

    const deployed = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      "tools.executor.appManagement.deploy",
      { path: { app: appId }, body: { files: deployFiles } },
      nextRpcId++,
    );
    if (!deployed.ok) throw new Error(`appManagement.deploy failed: ${JSON.stringify(deployed.error)}`);
  }, 45_000);

  afterAll(async () => {
    upstreamServer?.stop(true);
    if (executorProc !== null) {
      executorProc.kill();
      await executorProc.exited.catch(() => undefined);
    }
    if (existsSync(scratchDir)) rmSync(scratchDir, { recursive: true, force: true });
  });

  // admits: integration: proves @sibylline-labs/agent-bus-executor-app (with defineProvider .many() app account) deploys cleanly into real Cloudflare workerd inside `executor serve`, persists non-secret config in SQLite across a fresh redeploy/isolate recycle without epoch-0 timestamps, and executes routes, wakes, and webhook verification.
  it("executes deployed Agent Bus tools inside real local executor serve workerd runtime and preserves SQLite config across redeploy", async () => {
    const webhookUrl = `${upstreamUrl}/v1/webhooks/executor/01J00000000000000000000001/${"E".repeat(43)}`;

    // 1. Persist non-secret config in SQLite via config.configure (zero secret tool args)
    const configured = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      `tools.${appSlug}.config.configure`,
      {
        olympusUrl: upstreamUrl,
        executorMcpUrl: `${upstreamUrl}/mcp`,
        webhookUrl,
        allowInsecureHttp: true,
      },
      nextRpcId++,
    );
    expect(configured.ok).toBe(true);
    const configuredVal = configured.value as { updatedAt: string; webhookUrl?: string; olympusUrl: string };
    expect(configuredVal).toMatchObject({
      olympusUrl: upstreamUrl,
      executorMcpUrl: `${upstreamUrl}/mcp`,
      webhookUrl,
      allowInsecureHttp: true,
      hasOlympusToken: true,
      hasWebhookSecret: true,
    });
    expect(configuredVal.updatedAt).not.toBe("1970-01-01T00:00:00.000Z");

    // 2. Redeploy a fresh workerd isolate without URLs in initialConfig -> proves SQLite hydration survives isolate recycling
    const v2Files = await buildDeployFiles(
      scratchDir,
      "v2",
      JSON.stringify({
        olympusToken: OLYMPUS_TOKEN,
        webhookSecret: WEBHOOK_SECRET,
      }),
    );
    const redeployed = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      "tools.executor.appManagement.deploy",
      { path: { app: appId }, body: { files: v2Files } },
      nextRpcId++,
    );
    if (!redeployed.ok) throw new Error(`v2 redeploy failed: ${JSON.stringify(redeployed.error)}`);

    const cfg = await callExecutorTool(mcpUrl, apiKey, mcpSessionId, `tools.${appSlug}.config.get`, {}, nextRpcId++);
    expect(cfg.ok).toBe(true);
    expect(cfg.value).toMatchObject({
      olympusUrl: upstreamUrl,
      executorMcpUrl: `${upstreamUrl}/mcp`,
      webhookUrl,
      allowInsecureHttp: true,
      hasOlympusToken: true,
      hasWebhookSecret: true,
      updatedAt: configuredVal.updatedAt,
    });

    const sub = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      `tools.${appSlug}.routes.subscribe`,
      {
        eventName: "executor.app_event",
        routeKey: "tracker:issue.opened",
        arguments: { app: "tracker", event: "issue.opened" },
      },
      nextRpcId++,
    );
    expect(sub.ok).toBe(true);
    expect(sub.value).toMatchObject({
      routeKey: "tracker:issue.opened",
      eventName: "executor.app_event",
      arguments: { app: "tracker", event: "issue.opened" },
      webhookUrl,
      status: "active",
      subscriptionId: "evs_wd_1",
    });

    const renewed = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      `tools.${appSlug}.routes.renewDue`,
      { force: true },
      nextRpcId++,
    );
    expect(renewed.ok).toBe(true);
    expect(renewed.value).toMatchObject({ checked: 1 });

    const unsub = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      `tools.${appSlug}.routes.unsubscribe`,
      { routeKey: "tracker:issue.opened" },
      nextRpcId++,
    );
    expect(unsub.ok).toBe(true);
    expect(unsub.value).toMatchObject({ status: "unsubscribed", arguments: { app: "tracker", event: "issue.opened" } });
    expect(mcpCalls.at(-1)?.method).toBe("events/unsubscribe");
    expect(mcpCalls.at(-1)?.params).toMatchObject({
      name: "executor.app_event",
      arguments: { app: "tracker", event: "issue.opened" },
      delivery: { mode: "webhook" },
    });

    const wake = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      `tools.${appSlug}.channel.sendWake`,
      { to: "session:ses_workerd_1", body: "Tracker issue ready", kind: "agent.steer", delivery: "steer" },
      nextRpcId++,
    );
    expect(wake.ok).toBe(true);
    expect(wake.value).toMatchObject({ status: "delivered", httpStatus: 202 });
    expect(publishedWakes).toHaveLength(1);

    const nowSec = Math.floor(Date.now() / 1000);
    const rawBody = JSON.stringify({
      name: "tracker.issue.opened",
      eventId: "evt_wd_1",
      timestamp: new Date(nowSec * 1000).toISOString(),
      data: { hidden: "stripped" },
    });
    const sig = await signStandardWebhook(WEBHOOK_SECRET, "msg_wd_1", nowSec, rawBody);
    const ver = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      `tools.${appSlug}.webhooks.verify`,
      { webhookId: "msg_wd_1", webhookTimestamp: String(nowSec), webhookSignature: sig, rawBody },
      nextRpcId++,
    );
    expect(ver.ok).toBe(true);
    expect(ver.value).toMatchObject({ verified: true, kind: "event", app: "tracker", event: "issue.opened" });

    const deliveries = await callExecutorTool(
      mcpUrl,
      apiKey,
      mcpSessionId,
      `tools.${appSlug}.deliveries.list`,
      { limit: 10 },
      nextRpcId++,
    );
    expect(deliveries.ok).toBe(true);
    expect((deliveries.value as unknown[]).length).toBeGreaterThanOrEqual(2);
  }, 45_000);
});
