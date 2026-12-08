import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import {
  ExecutorEventsClient,
  FileCursorStore,
  SubscriptionRenewer,
  generateWebhookSecret,
} from "@sibylline-labs/agent-bus";

describe("ExecutorEventsClient (2026-07-28) and SubscriptionRenewer", () => {
  const scratchDir = join(import.meta.dir, "../data/scratch/test-executor-events");
  let server: ReturnType<typeof Bun.serve>;
  let endpoint = "";
  let failNextSubscribe = false;
  let useSse = false;
  let seq = 0;
  const activeSubs = new Map<string, { event: string; url: string; expiresAt: string }>();
  const callLog: string[] = [];

  beforeAll(() => {
    mkdirSync(scratchDir, { recursive: true });
    server = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      async fetch(req) {
        const body = (await req.json()) as { id: number; method: string; params?: Record<string, unknown> };
        callLog.push(body.method);
        let rpcResponse: Record<string, unknown>;
        if (body.method === "events/list") {
          rpcResponse = {
            jsonrpc: "2.0",
            id: body.id,
            result: { events: [{ name: "tracker.issue.opened", description: "Issue opened" }] },
          };
        } else if (body.method === "events/subscribe") {
          if (failNextSubscribe) {
            failNextSubscribe = false;
            rpcResponse = { jsonrpc: "2.0", id: body.id, error: { code: -32001, message: "upstream busy" } };
          } else {
            const p = body.params as { event: string; delivery: { url: string; secret: string }; ttlSeconds?: number };
            const subId = `sub_${++seq}`;
            const expiresAt = new Date(Date.now() + (p.ttlSeconds ?? 604_800) * 1000).toISOString();
            activeSubs.set(subId, { event: p.event, url: p.delivery.url, expiresAt });
            rpcResponse = { jsonrpc: "2.0", id: body.id, result: { subscriptionId: subId, event: p.event, expiresAt } };
          }
        } else if (body.method === "events/unsubscribe") {
          const p = body.params as { subscriptionId: string };
          activeSubs.delete(p.subscriptionId);
          rpcResponse = { jsonrpc: "2.0", id: body.id, result: { ok: true } };
        } else if (body.method === "events/subscriptions/list") {
          rpcResponse = {
            jsonrpc: "2.0",
            id: body.id,
            result: {
              subscriptions: [...activeSubs.entries()].map(([subscriptionId, s]) => ({
                subscriptionId,
                event: s.event,
                expiresAt: s.expiresAt,
              })),
            },
          };
        } else {
          rpcResponse = { jsonrpc: "2.0", id: body.id, error: { code: -32601, message: "method not found" } };
        }
        if (useSse) {
          return new Response(`event: message\ndata: ${JSON.stringify(rpcResponse)}\n\n`, {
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

  // admits: integration: make-before-break 7-day renewal must subscribe replacement before unsubscribing predecessor, preserve state on transient failure, and keep whsec_ secrets off disk.
  it("subscribes, renews make-before-break before 7-day expiry, tolerates SSE, and never writes whsec_ secrets to disk", async () => {
    let nowMs = Date.parse("2026-12-08T00:00:00.000Z");
    const secret = generateWebhookSecret();
    const storePath = join(scratchDir, "cursor.json");
    const store = new FileCursorStore(storePath);
    const client = new ExecutorEventsClient({ endpoint });

    const events = await client.listEvents();
    expect(events.map((e) => e.name)).toEqual(["tracker.issue.opened"]);

    const renewer = new SubscriptionRenewer({
      client,
      store,
      getDeliveryCredentials: () => ({ url: "https://api.sibylline.group/v1/webhooks/executor/01J00000000000000000000001/tok", secret }),
      now: () => nowMs,
    });

    const first = await renewer.ensureSubscribed("tracker.issue.opened");
    expect(first.subscriptionId).toBe("sub_1");
    expect(readFileSync(storePath, "utf8")).not.toContain(secret);

    // Within TTL window: idempotent no-op.
    const same = await renewer.ensureSubscribed("tracker.issue.opened");
    expect(same.subscriptionId).toBe("sub_1");

    // Advance past refreshBefore (6.5 days): first attempt fails and leaves existing record intact.
    nowMs = Date.parse(first.refreshBefore) + 1_000;
    failNextSubscribe = true;
    const failedPass = await renewer.renewDue();
    expect(failedPass.failed.length).toBe(1);
    expect(store.listManagedSubscriptions()[0]?.subscriptionId).toBe("sub_1");

    // Next attempt succeeds over SSE and unsubscribes sub_1 AFTER sub_2 is active.
    useSse = true;
    callLog.length = 0;
    const renewedPass = await renewer.renewDue();
    expect(renewedPass.failed).toEqual([]);
    expect(renewedPass.renewed.length).toBe(1);
    expect(renewedPass.renewed[0]?.subscriptionId).toBe("sub_2");
    expect(callLog).toEqual(["events/subscribe", "events/unsubscribe"]);
    expect(activeSubs.has("sub_1")).toBe(false);
    expect(activeSubs.has("sub_2")).toBe(true);
    expect(readFileSync(storePath, "utf8")).not.toContain(secret);
    useSse = false;
  });
});
