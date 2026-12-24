import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createServer, type Server } from "node:net";
import { AgentBusClient, type BusWebSocketLike, MemoryCursorStore } from "@sibylline-labs/agent-bus";

const TOKEN = ["sib", "testtoken12345678"].join("_");

describe("AgentBusClient liveness and proxy", () => {
  let server: ReturnType<typeof Bun.serve<{ n: number }>>;
  let baseUrl = "";
  let connections = 0;

  beforeAll(() => {
    server = Bun.serve<{ n: number }>({
      port: 0,
      hostname: "127.0.0.1",
      fetch(req, srv) {
        if (new URL(req.url).pathname === "/v1/bus/connect" && srv.upgrade(req, { data: { n: ++connections } })) {
          return undefined;
        }
        return new Response("nope", { status: 404 });
      },
      websocket: {
        // Only `hello`; Bun answers protocol pings with pongs on its own.
        open(ws) {
          ws.send(JSON.stringify({ t: "hello", seq_head: 0, cursor: 0, floor: 0 }));
        },
        message() {},
      },
    });
    baseUrl = `http://127.0.0.1:${server.port}`;
  });

  afterAll(() => {
    server.stop(true);
  });

  // admits: integration: an idle healthy socket must survive several liveness bounds because pongs count as activity.
  it("keeps one connection on an idle hub that answers pings", async () => {
    connections = 0;
    const client = new AgentBusClient({
      url: baseUrl,
      token: TOKEN,
      machine: "m-idle",
      store: new MemoryCursorStore(),
      livenessBoundMs: 600,
      pingIntervalMs: 100,
      backoffMs: () => 20,
    });
    await client.connect();
    await Bun.sleep(2200);
    expect(connections).toBe(1);
    await client.disconnect();
  });

  // admits: integration: a hub that never pongs must still be detected and reconnected.
  it("reconnects when pongs never arrive", async () => {
    connections = 0;
    const client = new AgentBusClient({
      url: baseUrl,
      token: TOKEN,
      machine: "m-dead",
      store: new MemoryCursorStore(),
      livenessBoundMs: 600,
      pingIntervalMs: 100,
      backoffMs: () => 20,
      createWebSocket: (url, headers) => {
        const real = new (WebSocket as unknown as new (u: string, o: unknown) => BusWebSocketLike)(url, { headers });
        const swallow = new Set(["pong"]);
        return {
          get readyState() {
            return real.readyState;
          },
          send: (d: string) => real.send(d),
          close: (c?: number, r?: string) => real.close(c, r),
          addEventListener: ((type: string, l: (ev: never) => void) => {
            if (!swallow.has(type)) (real.addEventListener as (t: string, l: unknown) => void)(type, l);
          }) as BusWebSocketLike["addEventListener"],
          ping: () => real.ping?.(),
        };
      },
    });
    await client.connect();
    await Bun.sleep(2200);
    expect(connections).toBeGreaterThanOrEqual(2);
    await client.disconnect();
  });

  describe("https_proxy", () => {
    async function connectVia(url: string, env: string | undefined): Promise<string[]> {
      const seen: string[] = [];
      const proxy: Server = createServer((sock) => {
        sock.once("data", (d) => {
          seen.push(String(d).split("\r\n")[0] ?? "");
          sock.destroy();
        });
      });
      await new Promise<void>((r) => proxy.listen(0, "127.0.0.1", r));
      const port = (proxy.address() as { port: number }).port;
      const prev = { l: process.env.https_proxy, u: process.env.HTTPS_PROXY };
      process.env.HTTPS_PROXY = "";
      if (env === "set") process.env.https_proxy = `http://127.0.0.1:${port}`;
      else delete process.env.https_proxy;
      const client = new AgentBusClient({
        url,
        token: TOKEN,
        machine: "m-proxy",
        store: new MemoryCursorStore(),
        backoffMs: () => 10_000,
      });
      void client.connect().catch(() => {});
      await Bun.sleep(500);
      await client.disconnect();
      proxy.close();
      if (prev.l === undefined) delete process.env.https_proxy;
      else process.env.https_proxy = prev.l;
      if (prev.u === undefined) delete process.env.HTTPS_PROXY;
      else process.env.HTTPS_PROXY = prev.u;
      return seen;
    }

    // admits: integration: a wss connect must reach the CONNECT proxy named by https_proxy, whether or not this Bun version reads it by itself.
    it("routes wss through the proxy", async () => {
      const seen = await connectVia("wss://hub.example.test", "set");
      expect(seen[0]).toMatch(/^CONNECT hub\.example\.test:443 /);
    });

    // admits: integration: the proxy applies to wss only, and an unset variable must pass no proxy.
    it("passes no proxy for ws:// or when unset", async () => {
      expect(await connectVia(baseUrl, "set")).toEqual([]);
      expect(await connectVia("wss://hub.example.test", undefined)).toEqual([]);
    });
  });
});
