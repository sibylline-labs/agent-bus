import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { WebSocketServer, WebSocket } from "ws";

import { AgentBusClient, MemoryCursorStore } from "../../packages/agent-bus/dist/index.js";

const TOKEN = ["sib", "testtoken12345678"].join("_");

describe("AgentBusClient with the Node ws package", () => {
  // admits: integration: ws delivers pongs through .on, not addEventListener, so only a real ws socket proves an idle healthy hub is not reconnected.
  it("keeps one connection on an idle hub that answers pings", async () => {
    let connections = 0;
    const wss = new WebSocketServer({ port: 0, host: "127.0.0.1" });
    wss.on("connection", (ws) => {
      connections += 1;
      ws.send(JSON.stringify({ t: "hello", seq_head: 0, cursor: 0, floor: 0 }));
    });
    await new Promise((r) => wss.on("listening", r));
    const client = new AgentBusClient({
      url: `http://127.0.0.1:${wss.address().port}`,
      token: TOKEN,
      machine: "m-ws-idle",
      store: new MemoryCursorStore(),
      livenessBoundMs: 600,
      pingIntervalMs: 100,
      backoffMs: () => 20,
      createWebSocket: (url, headers) => new WebSocket(url, { headers }),
    });
    try {
      await client.connect();
      await new Promise((r) => setTimeout(r, 2200));
      assert.equal(connections, 1);
    } finally {
      await client.disconnect();
      wss.close();
    }
  });
});
