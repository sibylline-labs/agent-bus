import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execFileSync, spawnSync } from "node:child_process";

import {
  BUS_ENVELOPE_SCHEMA,
  FileCursorStore,
  decodeBusEnvelope,
  generateWebhookSecret,
  parseExecutorWebhookDelivery,
  signStandardWebhook,
  verifyStandardWebhook,
} from "../../packages/agent-bus/dist/index.js";
import * as core from "../../packages/agent-bus/dist/core.js";

describe("Node runtime smoke (@sibylline-labs/agent-bus)", () => {
  // admits: integration: proves built ESM dist and workerd-safe /core export run cleanly under Node 20/22/24 with FileCursorStore and CLI verify-webhook.
  it("runs envelope decode, Standard Webhooks verify, FileCursorStore reload, /core export, and CLI under Node", async () => {
    assert.equal(core.BUS_ENVELOPE_SCHEMA, BUS_ENVELOPE_SCHEMA);

    const secret = generateWebhookSecret();
    const nowSec = Math.floor(Date.now() / 1000);
    const body = JSON.stringify({
      name: "tracker.issue.opened",
      eventId: "evt_node_1",
      timestamp: new Date(nowSec * 1000).toISOString(),
      data: { note: "stripped" },
    });
    const sig = await signStandardWebhook(secret, "msg_node_1", nowSec, body);
    const ver = await verifyStandardWebhook(
      [secret],
      { "webhook-id": "msg_node_1", "webhook-timestamp": String(nowSec), "webhook-signature": sig },
      body,
    );
    assert.equal(ver.ok, true);

    const delivery = await parseExecutorWebhookDelivery(body, { webhookId: "msg_node_1" });
    assert.equal(delivery.kind, "event");
    if (delivery.kind === "event") {
      const strict = decodeBusEnvelope(delivery.envelope);
      assert.equal(strict.ok, true);

      const dir = mkdtempSync(join(tmpdir(), "agent-bus-node-"));
      try {
        const cursorPath = join(dir, "cursor.json");
        const s1 = new FileCursorStore(cursorPath);
        assert.equal(s1.putEvent(1, delivery.envelope), true);
        s1.markHandled(1);
        s1.setHubCursor(1);

        const s2 = new FileCursorStore(cursorPath);
        assert.equal(s2.getHubCursor(), 1);
        assert.equal(s2.getHighestHandledSeq(), 1);
        assert.deepEqual(s2.listPending(), []);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    }

    const cliOut = execFileSync(
      process.execPath,
      [
        "packages/agent-bus/dist/cli.js",
        "verify-webhook",
        "--id",
        "msg_node_1",
        "--timestamp",
        String(nowSec),
        "--signature",
        sig,
        "--body",
        body,
      ],
      {
        env: { ...process.env, EXECUTOR_WEBHOOK_SECRET: secret },
        encoding: "utf8",
      },
    );
    const parsedCli = JSON.parse(cliOut);
    assert.equal(parsedCli.ok, true);
    assert.equal(parsedCli.delivery.kind, "event");

    for (const sub of ["listen", "verify-webhook", "renew"]) {
      for (const flag of ["--help", "-h"]) {
        const helpRes = spawnSync(process.execPath, ["packages/agent-bus/dist/cli.js", sub, flag], {
          encoding: "utf8",
        });
        assert.equal(helpRes.status, 0);
        assert.ok(helpRes.stdout.includes(`Usage: agent-bus ${sub}`));
        assert.equal(helpRes.stderr, "");
      }
    }

    const leaseToken = ["obl", "01J00000000000000000000001", "N".repeat(43)].join("_");
    const oblRes = spawnSync(process.execPath, ["packages/agent-bus/dist/cli.js", "listen"], {
      env: { ...process.env, AGENT_BUS_TOKEN: leaseToken },
      encoding: "utf8",
    });
    assert.equal(oblRes.status, 1);
    assert.ok(oblRes.stderr.includes("obl_"));
    assert.ok(oblRes.stderr.includes("sib_"));
    assert.ok(!oblRes.stderr.includes(leaseToken));
  });
});
