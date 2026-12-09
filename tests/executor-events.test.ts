import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import {
  DEFAULT_EXECUTOR_MCP_URL,
  ExecutorEventsClient,
  FileCursorStore,
  MCP_EVENTS_PROTOCOL_VERSION,
  SubscriptionRenewer,
  generateWebhookSecret,
} from "@sibylline-labs/agent-bus";

interface RecordedRpcCall {
  readonly method: string;
  readonly headers: Record<string, string>;
  readonly params: Record<string, unknown>;
}

describe("ExecutorEventsClient (2026-07-28) and SubscriptionRenewer", () => {
  const scratchDir = join(import.meta.dir, "../data/scratch/test-executor-events");
  let server: ReturnType<typeof Bun.serve>;
  let endpoint = "";
  let failNextSubscribe = false;
  let responseMode: "json" | "sse" | "sse-multiline" = "json";
  let responseFormat: "2026-07-28" | "legacy" = "2026-07-28";
  let seq = 0;
  const activeSubs = new Map<string, { id: string; name: string; args: Record<string, unknown>; url: string; refreshBefore: string }>();
  const recordedCalls: RecordedRpcCall[] = [];

  function descriptorKey(name: string, args: Record<string, unknown>, url: string): string {
    return `${name}::${JSON.stringify(args)}::${url}`;
  }

  beforeAll(() => {
    mkdirSync(scratchDir, { recursive: true });
    server = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      async fetch(req) {
        const body = (await req.json()) as { id: number; method: string; params?: Record<string, unknown> };
        const headers: Record<string, string> = {};
        req.headers.forEach((v, k) => {
          headers[k.toLowerCase()] = v;
        });

        // Assert required 2026-07-28 MCP Events wire headers & params._meta on every call
        expect(headers["mcp-protocol-version"]).toBe(MCP_EVENTS_PROTOCOL_VERSION);
        expect(headers["mcp-method"]).toBe(body.method);
        expect(headers.accept).toBe("application/json, text/event-stream");
        expect((body.params?._meta as Record<string, unknown> | undefined)?.["io.modelcontextprotocol/protocolVersion"]).toBe(
          MCP_EVENTS_PROTOCOL_VERSION,
        );
        expect(
          (body.params?._meta as Record<string, unknown> | undefined)?.["io.modelcontextprotocol/clientCapabilities"],
        ).toEqual({ extensions: { "io.modelcontextprotocol/events": {} } });

        recordedCalls.push({ method: body.method, headers, params: body.params ?? {} });

        let rpcResponse: Record<string, unknown>;
        if (body.method === "events/list") {
          rpcResponse = {
            jsonrpc: "2.0",
            id: body.id,
            result: { events: [{ name: "executor.app_event", description: "App event" }] },
          };
        } else if (body.method === "events/subscribe") {
          if (failNextSubscribe) {
            failNextSubscribe = false;
            rpcResponse = { jsonrpc: "2.0", id: body.id, error: { code: -32001, message: "upstream busy" } };
          } else {
            const p = body.params as {
              name: string;
              arguments: Record<string, unknown>;
              delivery: { mode: string; url: string; secret: string };
              ttlMs: number;
              _meta: Record<string, unknown>;
              event?: unknown;
              filter?: unknown;
              ttlSeconds?: unknown;
            };
            expect(typeof p.name).toBe("string");
            expect(typeof p.arguments).toBe("object");
            expect(p.delivery.mode).toBe("webhook");
            expect((p.delivery as { type?: unknown }).type).toBeUndefined();
            expect(typeof p.ttlMs).toBe("number");
            expect(p.event).toBeUndefined();
            expect(p.filter).toBeUndefined();
            expect(p.ttlSeconds).toBeUndefined();

            const key = descriptorKey(p.name, p.arguments, p.delivery.url);
            const existing = activeSubs.get(key);
            const subId = existing?.id ?? `evs_${++seq}`;
            const refreshBefore = new Date(Date.now() + p.ttlMs - 24 * 60 * 60 * 1000).toISOString();
            activeSubs.set(key, { id: subId, name: p.name, args: p.arguments, url: p.delivery.url, refreshBefore });
            rpcResponse = {
              jsonrpc: "2.0",
              id: body.id,
              result:
                responseFormat === "2026-07-28"
                  ? { id: subId, refreshBefore, resultType: "complete" }
                  : { subscriptionId: subId, event: p.name, expiresAt: refreshBefore },
            };
          }
        } else if (body.method === "events/unsubscribe") {
          const p = body.params as {
            name?: string;
            arguments?: Record<string, unknown>;
            delivery?: { mode: string; url: string };
            subscriptionId?: string;
          };
          if (typeof p.subscriptionId === "string") {
            for (const [k, v] of activeSubs.entries()) {
              if (v.id === p.subscriptionId) activeSubs.delete(k);
            }
          } else {
            expect(typeof p.name).toBe("string");
            expect(typeof p.arguments).toBe("object");
            expect(p.delivery?.mode).toBe("webhook");
            expect(typeof p.delivery?.url).toBe("string");
            activeSubs.delete(descriptorKey(p.name!, p.arguments!, p.delivery!.url));
          }
          rpcResponse = { jsonrpc: "2.0", id: body.id, result: { ok: true } };
        } else if (body.method === "events/subscriptions/list") {
          rpcResponse = {
            jsonrpc: "2.0",
            id: body.id,
            result: {
              subscriptions: [...activeSubs.values()].map((s) =>
                responseFormat === "2026-07-28"
                  ? { id: s.id, name: s.name, refreshBefore: s.refreshBefore }
                  : { subscriptionId: s.id, event: s.name, expiresAt: s.refreshBefore },
              ),
            },
          };
        } else {
          rpcResponse = { jsonrpc: "2.0", id: body.id, error: { code: -32601, message: "method not found" } };
        }

        if (responseMode === "sse") {
          return new Response(`event: message\ndata: ${JSON.stringify(rpcResponse)}\n\n`, {
            headers: { "content-type": "text/event-stream; charset=utf-8" },
          });
        }
        if (responseMode === "sse-multiline") {
          const jsonStr = JSON.stringify(rpcResponse, null, 2);
          const dataLines = jsonStr
            .split("\n")
            .map((l) => `data: ${l}`)
            .join("\n");
          const noise = `event: notification\ndata: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}}\n\n`;
          return new Response(`: keepalive\n\n${noise}event: message\n${dataLines}\n\n`, {
            headers: { "content-type": "text/event-stream" },
          });
        }
        return Response.json(rpcResponse);
      },
    });
    endpoint = `http://127.0.0.1:${server.port}/mcp`;
  });

  afterAll(() => {
    server.stop(true);
    rmSync(scratchDir, { recursive: true, force: true });
  });

  // admits: contract: verifies canonical 2026-07-28 MCP Events wire payloads, SSE parsing, legacy alias normalization, and default hosted endpoint.
  it("emits canonical 2026-07-28 wire headers, _meta, subscribe/unsubscribe shapes, and handles SSE & legacy aliases", async () => {
    expect(DEFAULT_EXECUTOR_MCP_URL).toBe("https://mcp.executor.sh/mcp");
    recordedCalls.length = 0;
    activeSubs.clear();
    seq = 0;
    responseFormat = "2026-07-28";

    const secret = generateWebhookSecret();
    const webhookUrl = "https://api.sibylline.group/v1/webhooks/executor/01J00000000000000000000001/tok";
    const client = new ExecutorEventsClient({ endpoint });

    // Legacy caller aliases still emit canonical 2026-07-28 wire payload
    responseMode = "sse-multiline";
    const sub = await client.subscribe({
      event: "executor.app_event",
      filter: { app: "linear", event: "issue.create" },
      delivery: { type: "webhook", url: webhookUrl, secret },
      ttlSeconds: 86_400,
    });
    expect(sub.subscriptionId).toBe("evs_1");
    expect(sub.resultType).toBe("complete");
    expect(sub.refreshBefore).toBe(sub.expiresAt);
    expect(recordedCalls[0]!.params).toEqual({
      name: "executor.app_event",
      arguments: { app: "linear", event: "issue.create" },
      delivery: { mode: "webhook", url: webhookUrl, secret },
      ttlMs: 86_400_000,
      _meta: {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": { extensions: { "io.modelcontextprotocol/events": {} } },
      },
    });

    const listed = await client.listSubscriptions();
    expect(listed).toHaveLength(1);
    expect(listed[0]!.subscriptionId).toBe("evs_1");
    expect(listed[0]!.event).toBe("executor.app_event");

    // Canonical descriptor unsubscribe
    await client.unsubscribe({
      name: "executor.app_event",
      arguments: { app: "linear", event: "issue.create" },
      delivery: { mode: "webhook", url: webhookUrl },
    });
    expect(activeSubs.size).toBe(0);
    expect(recordedCalls.at(-1)!.params).toEqual({
      name: "executor.app_event",
      arguments: { app: "linear", event: "issue.create" },
      delivery: { mode: "webhook", url: webhookUrl },
      _meta: {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": { extensions: { "io.modelcontextprotocol/events": {} } },
      },
    });

    // Legacy server response shape compatibility
    responseMode = "json";
    responseFormat = "legacy";
    const legacySub = await client.subscribe({
      name: "executor.app_event",
      arguments: { app: "github", event: "pull_request.opened" },
      delivery: { mode: "webhook", url: webhookUrl, secret },
      ttlMs: 86_400_000,
    });
    expect(legacySub.subscriptionId).toBe("evs_2");
    await client.unsubscribe("evs_2");
    expect(activeSubs.size).toBe(0);
    responseFormat = "2026-07-28";
  });

  // admits: integration: 7-day renewal updates active descriptors safely, rotates URLs make-before-break before unsubscribing the old URL, preserves state on failure, and keeps whsec_ secrets off disk.
  it("subscribes, renews in place and make-before-break across URL rotation, tolerates SSE, and never writes whsec_ secrets to disk", async () => {
    recordedCalls.length = 0;
    activeSubs.clear();
    seq = 0;
    responseMode = "json";
    responseFormat = "2026-07-28";

    let nowMs = Date.parse("2026-12-08T00:00:00.000Z");
    const secret = generateWebhookSecret();
    const url1 = "https://api.sibylline.group/v1/webhooks/executor/01J00000000000000000000001/tok1";
    const url2 = "https://api.sibylline.group/v1/webhooks/executor/01J00000000000000000000001/tok2";
    let activeUrl = url1;

    const storePath = join(scratchDir, "cursor.json");
    const store = new FileCursorStore(storePath);
    const client = new ExecutorEventsClient({ endpoint });

    const events = await client.listEvents();
    expect(events.map((e) => e.name)).toEqual(["executor.app_event"]);

    const renewer = new SubscriptionRenewer({
      client,
      store,
      getDeliveryCredentials: () => ({ url: activeUrl, secret }),
      now: () => nowMs,
    });

    const first = await renewer.ensureSubscribed("executor.app_event", {
      key: "linear:issue.create",
      arguments: { app: "linear", event: "issue.create" },
    });
    expect(first.subscriptionId).toBe("evs_1");
    expect(readFileSync(storePath, "utf8")).not.toContain(secret);

    // Within TTL window: idempotent no-op.
    const same = await renewer.ensureSubscribed("executor.app_event", {
      key: "linear:issue.create",
      arguments: { app: "linear", event: "issue.create" },
    });
    expect(same.subscriptionId).toBe("evs_1");

    // Advance past refreshBefore: first attempt fails and leaves existing record intact.
    nowMs = Date.parse(first.refreshBefore) + 1_000;
    failNextSubscribe = true;
    const failedPass = await renewer.renewDue();
    expect(failedPass.failed.length).toBe(1);
    expect(store.listManagedSubscriptions()[0]?.subscriptionId).toBe("evs_1");

    // Same-URL renewal over SSE refreshes evs_1 in place without calling events/unsubscribe on the live tuple.
    responseMode = "sse";
    recordedCalls.length = 0;
    const inPlacePass = await renewer.renewDue();
    expect(inPlacePass.failed).toEqual([]);
    expect(inPlacePass.renewed).toHaveLength(1);
    expect(inPlacePass.renewed[0]?.subscriptionId).toBe("evs_1");
    expect(recordedCalls.map((c) => c.method)).toEqual(["events/subscribe"]);
    expect(activeSubs.size).toBe(1);

    // Rotating webhook URL triggers make-before-break: subscribe url2 BEFORE unsubscribing url1.
    activeUrl = url2;
    nowMs = Date.parse(inPlacePass.renewed[0]!.refreshBefore) + 1_000;
    recordedCalls.length = 0;
    const rotatedPass = await renewer.renewDue();
    expect(rotatedPass.failed).toEqual([]);
    expect(rotatedPass.renewed[0]?.subscriptionId).toBe("evs_2");
    expect(recordedCalls.map((c) => c.method)).toEqual(["events/subscribe", "events/unsubscribe"]);
    expect(recordedCalls[1]!.params).toEqual({
      name: "executor.app_event",
      arguments: { app: "linear", event: "issue.create" },
      delivery: { mode: "webhook", url: url1 },
      _meta: {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": { extensions: { "io.modelcontextprotocol/events": {} } },
      },
    });
    expect(activeSubs.size).toBe(1);
    expect([...activeSubs.values()][0]?.id).toBe("evs_2");
    expect(readFileSync(storePath, "utf8")).not.toContain(secret);

    // Explicit remove unsubscribes url2 with full descriptor.
    expect(await renewer.remove("linear:issue.create")).toBe(true);
    expect(activeSubs.size).toBe(0);
    responseMode = "json";
  });
});
