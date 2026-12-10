import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, rmSync } from "node:fs";
import { join } from "node:path";
import {
  AgentBusClient,
  BUS_CHANNEL_SCHEMA,
  BUS_ENVELOPE_SCHEMA,
  type BusEnvelope,
  FileCursorStore,
  MemoryCursorStore,
  SqliteCursorStore,
} from "@sibylline-labs/agent-bus";

function makeExecutorEnvelope(n: number, deliveryId = `executor:deliv_${n}`): BusEnvelope {
  return {
    envelope: BUS_ENVELOPE_SCHEMA,
    type: "executor.event",
    action: "emitted",
    subjects: [`executor:event:tracker.issue.${n}`, "executor:app:tracker"],
    actor: "executor",
    actor_trust: "external",
    url: "https://app.executor.sh",
    occurred_at: `2026-12-08T00:00:0${Math.min(n, 9)}.000Z`,
    delivery_id: deliveryId,
    facts: { app: "tracker", event: `issue.${n}`, event_id: `evt_${n}` },
  };
}

describe("AgentBusClient, CursorStores, and bus-wire@3 interleavings", () => {
  const scratchDir = join(import.meta.dir, "../data/scratch/test-client");
  const VALID_TOKEN = ["sib", "testtoken12345678"].join("_");
  const LEASE_TOKEN = ["obl", "01J00000000000000000000001", "A".repeat(43)].join("_");

  interface HubEvent {
    readonly seq: number;
    readonly envelope: BusEnvelope;
  }

  let server: ReturnType<typeof Bun.serve<{ machine: string; isLease: boolean }>>;
  let baseUrl = "";
  const log: HubEvent[] = [];
  const cursors = new Map<string, number>();
  const liveSockets = new Map<string, Bun.ServerWebSocket<{ machine: string; isLease: boolean }>>();
  const leaseFrames: unknown[] = [];
  let injectLiveMidReplay: HubEvent | null = null;
  let forceUpgradeStatus: { status: number; code: string } | null = null;

  function appendHubEvent(envelope: BusEnvelope): HubEvent {
    const existing = log.find((e) => e.envelope.delivery_id === envelope.delivery_id);
    if (existing) return existing;
    const ev = { seq: log.length + 1, envelope };
    log.push(ev);
    for (const ws of liveSockets.values()) {
      if (ws.data.isLease) continue;
      ws.send(JSON.stringify({ t: "event", seq: ev.seq, envelope: ev.envelope }));
    }
    return ev;
  }

  beforeAll(() => {
    mkdirSync(scratchDir, { recursive: true });
    server = Bun.serve<{ machine: string; isLease: boolean }>({
      port: 0,
      hostname: "127.0.0.1",
      fetch(req, srv) {
        const url = new URL(req.url);
        if (url.pathname === "/v1/bus/connect") {
          const auth = req.headers.get("authorization");
          if (forceUpgradeStatus) {
            return Response.json(
              { code: forceUpgradeStatus.code, status: forceUpgradeStatus.status },
              { status: forceUpgradeStatus.status },
            );
          }
          const isMember = auth === `Bearer ${VALID_TOKEN}`;
          const isLease = auth === `Bearer ${LEASE_TOKEN}`;
          if (!isMember && !isLease) {
            return Response.json({ code: "invalid_token", status: 401 }, { status: 401 });
          }
          const machine = url.searchParams.get("machine") ?? "unknown";
          if (srv.upgrade(req, { data: { machine, isLease } })) return undefined;
          return new Response("upgrade required", { status: 426 });
        }
        if (url.pathname === "/v1/bus/publish" && req.method === "POST") {
          return Response.json({ delivered: true }, { status: 202 });
        }
        return new Response("not found", { status: 404 });
      },
      websocket: {
        open(ws) {
          const machine = ws.data.machine;
          liveSockets.set(machine, ws);
          // Lease sockets hold no durable cursor row and receive no `hello` frame.
          if (ws.data.isLease) return;
          const cursor = cursors.get(machine) ?? 0;
          ws.send(JSON.stringify({ t: "hello", seq_head: log.length, cursor, floor: log.length > 0 ? 1 : 0 }));
        },
        message(ws, msg) {
          const frame = JSON.parse(String(msg)) as { t: string; after?: number; seq?: number };
          if (ws.data.isLease) {
            leaseFrames.push(frame);
            return;
          }
          const machine = ws.data.machine;
          if (frame.t === "replay") {
            const after = frame.after ?? 0;
            const slice = log.filter((e) => e.seq > after);
            // Simulate a concurrent live push arriving BEFORE replayed.through settles!
            if (injectLiveMidReplay !== null) {
              const raced = injectLiveMidReplay;
              injectLiveMidReplay = null;
              ws.send(JSON.stringify({ t: "event", seq: raced.seq, envelope: raced.envelope }));
            }
            for (const ev of slice) {
              ws.send(JSON.stringify({ t: "event", seq: ev.seq, envelope: ev.envelope }));
            }
            const through = slice.at(-1)?.seq ?? after;
            ws.send(JSON.stringify({ t: "replayed", through, floor: log.length > 0 ? 1 : 0, more: false }));
          } else if (frame.t === "ack" && typeof frame.seq === "number") {
            const prev = cursors.get(machine) ?? 0;
            const next = Math.max(prev, frame.seq);
            cursors.set(machine, next);
            ws.send(JSON.stringify({ t: "acked", cursor: next }));
          }
        },
        close(ws) {
          if (liveSockets.get(ws.data.machine) === ws) {
            liveSockets.delete(ws.data.machine);
          }
        },
      },
    });
    baseUrl = `http://127.0.0.1:${server.port}`;
  });

  afterAll(() => {
    server.stop(true);
    rmSync(scratchDir, { recursive: true, force: true });
  });

  // admits: integration: concurrent live pushes arriving mid-replay must be buffered and delivered strictly ascending without duplicates across FileCursorStore and SqliteCursorStore.
  it("buffers concurrent live pushes during replay, enforces ascending order, and persists state in File & SQLite stores", async () => {
    log.length = 0;
    cursors.clear();
    appendHubEvent(makeExecutorEnvelope(1));
    appendHubEvent(makeExecutorEnvelope(2));
    appendHubEvent(makeExecutorEnvelope(3));
    // Live event #4 will race ahead of replay frames #1..#3!
    const live4: HubEvent = { seq: 4, envelope: makeExecutorEnvelope(4) };
    log.push(live4);
    injectLiveMidReplay = live4;

    const filePath = join(scratchDir, "replay-cursor.json");
    const store = new FileCursorStore(filePath);
    const seen: number[] = [];

    const client = new AgentBusClient({
      url: baseUrl,
      token: VALID_TOKEN,
      machine: "m-replay-order",
      store,
      livenessBoundMs: 0,
    });
    client.subscribe({
      patterns: ["executor:*"],
      onEvent: async (delivery) => {
        seen.push(delivery.seq);
        await delivery.ack();
      },
    });

    await client.connect();
    await Bun.sleep(50);
    expect(seen).toEqual([1, 2, 3, 4]);
    expect(store.getHighestHandledSeq()).toBe(4);
    await client.disconnect();

    // Reopen FileCursorStore and verify cursor survived disk reload.
    const reloaded = new FileCursorStore(filePath);
    expect(reloaded.getHighestHandledSeq()).toBe(4);
    expect(reloaded.listPending()).toEqual([]);

    // Exercise SqliteCursorStore across reopen and dedupe on delivery_id.
    const dbPath = join(scratchDir, "cursor.sqlite");
    const sqlite = await SqliteCursorStore.open(dbPath);
    expect(sqlite.putEvent(1, makeExecutorEnvelope(1, "executor:dup_1"))).toBe(true);
    expect(sqlite.putEvent(2, makeExecutorEnvelope(2, "executor:dup_1"))).toBe(false);
    sqlite.markHandled(1);
    sqlite.setHubCursor(1);
    sqlite.close();

    const sqlite2 = await SqliteCursorStore.open(dbPath);
    expect(sqlite2.getHubCursor()).toBe(1);
    expect(sqlite2.getHighestHandledSeq()).toBe(1);
    expect(sqlite2.listPending()).toEqual([]);
    sqlite2.close();
  });

  // admits: integration: a handler throwing before ack() must leave the event pending so a subsequent reconnect replays it.
  it("replays an unacked event after handler failure and reconnect, and handles terminal 401/unsubscribed cleanly", async () => {
    log.length = 0;
    cursors.clear();
    appendHubEvent(makeExecutorEnvelope(1));

    const store = new MemoryCursorStore();
    let attempts = 0;
    const delivered: number[] = [];

    const c1 = new AgentBusClient({
      url: baseUrl,
      token: VALID_TOKEN,
      machine: "m-unacked",
      store,
      livenessBoundMs: 0,
    });
    c1.subscribe({
      patterns: ["executor:*"],
      onEvent: async (d) => {
        attempts++;
        if (attempts === 1) throw new Error("handler crashed before ack");
        delivered.push(d.seq);
        await d.ack();
      },
    });
    await c1.connect();
    await Bun.sleep(40);
    expect(attempts).toBe(1);
    expect(delivered).toEqual([]);
    expect(store.isHandled(1)).toBe(false);
    await c1.disconnect();

    // Reconnect with same store: unacked event #1 must replay and succeed now.
    const c2 = new AgentBusClient({
      url: baseUrl,
      token: VALID_TOKEN,
      machine: "m-unacked",
      store,
      livenessBoundMs: 0,
    });
    c2.subscribe({
      patterns: ["executor:*"],
      onEvent: async (d) => {
        delivered.push(d.seq);
        await d.ack();
      },
    });
    await c2.connect();
    await Bun.sleep(40);
    expect(delivered).toEqual([1]);
    expect(store.isHandled(1)).toBe(true);

    // Server closing 1000 "unsubscribed" transitions to terminal unsubscribed state.
    liveSockets.get("m-unacked")?.close(1000, "unsubscribed");
    await Bun.sleep(40);
    expect(c2.state()).toBe("unsubscribed");

    // 401 refusal transitions to terminal refused state with problem code.
    forceUpgradeStatus = { status: 401, code: "token_revoked" };
    let refusedStatus = 0;
    const c3 = new AgentBusClient({
      url: baseUrl,
      token: "bad_token",
      machine: "m-refused",
      backoffMs: () => 20,
      onRefused: (ref) => {
        refusedStatus = ref.status;
      },
    });
    await expect(c3.connect()).rejects.toThrow(/refused/i);
    expect(c3.state()).toBe("refused");
    expect(refusedStatus).toBe(401);
    expect(c3.refusal()?.code).toBe("token_revoked");
    forceUpgradeStatus = null;

    // publishChannelHttp refuses secret prefixes client-side before sending anything.
    const leaked = ["ghp", "1234567890abcdef"].join("_");
    await expect(
      c2.publishChannelHttp({
        id: "pub_1",
        message: {
          channel: BUS_CHANNEL_SCHEMA,
          kind: "agent.nudge",
          to: "agent:planner",
          delivery: "queue",
          body: `oops ${leaked}`,
          reply_to: null,
        },
      }),
    ).rejects.toThrow(/secret prefix/i);
  });

  // admits: integration: obl_ sandbox lease sockets receive no hello frame from the hub, so connect() must resolve on WebSocket open, allow immediate channel frame writes and repeat connect(), and still reject 401/403 pre-open refusals without echoing secret-prefixed codes.
  it("resolves connect() on open for obl_ leases without hello, sends channel frames immediately, and rejects refused leases", async () => {
    leaseFrames.length = 0;

    const leaseClient = new AgentBusClient({
      url: baseUrl,
      token: LEASE_TOKEN,
      machine: "m-lease-1",
      livenessBoundMs: 0,
    });

    const outcome = await Promise.race([
      leaseClient.connect().then(() => "resolved"),
      Bun.sleep(1_000).then(() => "timed_out"),
    ]);
    expect(outcome).toBe("resolved");
    expect(leaseClient.state()).toBe("connected");
    expect(leaseClient.hello()).toBeNull();

    // Repeat connect() while already open resolves immediately without waiting for hello.
    const repeatOutcome = await Promise.race([
      leaseClient.connect().then(() => "resolved"),
      Bun.sleep(200).then(() => "timed_out"),
    ]);
    expect(repeatOutcome).toBe("resolved");

    expect(leaseClient.attachSession({ session: "ses_lease_1", runtime: "sdk", state: "idle" })).toBe(true);
    expect(leaseClient.subscribeChannel("ses_lease_1", ["agent:planner"])).toBe(true);
    expect(
      leaseClient.publishChannel({
        id: "ch_pub_1",
        session: "ses_lease_1",
        message: {
          channel: BUS_CHANNEL_SCHEMA,
          kind: "duck.context",
          to: "agent:planner",
          delivery: "context",
          body: "lease connected",
          reply_to: null,
        },
      }),
    ).toBe(true);

    await Bun.sleep(40);
    expect(leaseFrames.map((f) => (f as { t: string }).t)).toEqual(["session_attach", "subscribe", "publish"]);
    await leaseClient.disconnect();

    // Invalid obl_ lease still rejects pre-open with terminal refused state and problem code.
    const badLease = ["obl", "01J00000000000000000000001", "B".repeat(43)].join("_");
    const refusedLease = new AgentBusClient({
      url: baseUrl,
      token: badLease,
      machine: "m-lease-bad",
      backoffMs: () => 20,
    });
    await expect(refusedLease.connect()).rejects.toThrow(/refused/i);
    expect(refusedLease.state()).toBe("refused");
    expect(refusedLease.refusal()?.status).toBe(401);
    expect(refusedLease.refusal()?.code).toBe("invalid_token");

    // Hostile refusal carrying a secret-prefixed code must not surface the secret in refusal().code.
    forceUpgradeStatus = { status: 403, code: ["sib", "leakedtoken123456"].join("_") };
    const hostileRefusal = new AgentBusClient({
      url: baseUrl,
      token: badLease,
      machine: "m-lease-hostile",
      backoffMs: () => 20,
    });
    await expect(hostileRefusal.connect()).rejects.toThrow(/refused/i);
    expect(hostileRefusal.refusal()?.status).toBe(403);
    expect(hostileRefusal.refusal()?.code).toBeUndefined();
    forceUpgradeStatus = null;
  });
});
