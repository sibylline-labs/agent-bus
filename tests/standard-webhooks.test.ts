import { describe, expect, it } from "bun:test";
import {
  STANDARD_WEBHOOK_MAX_BODY_BYTES,
  computeExecutorDeliveryId,
  generateWebhookSecret,
  parseExecutorWebhookDelivery,
  signStandardWebhook,
  verifyStandardWebhook,
} from "@sibylline-labs/agent-bus/core";

describe("Standard Webhooks verification and Executor delivery parsing", () => {
  // admits: algorithmic: constant-time HMAC verification must pass valid dual-secret rotation signatures and fail closed on tamper, staleness, and oversize bodies.
  it("verifies signed deliveries, supports dual-secret rotation overlap, and rejects invalid/stale/oversize inputs", async () => {
    const oldSecret = generateWebhookSecret();
    const newSecret = generateWebhookSecret();
    const nowSec = 1_765_152_000;
    const nowMs = nowSec * 1000;
    const body = JSON.stringify({
      name: "tracker.issue.opened",
      eventId: "evt_01J00000000000000000000001",
      timestamp: "2026-12-08T00:00:00.000Z",
      data: { title: "Sensitive customer prose that must never enter the envelope" },
    });

    const sigOld = await signStandardWebhook(oldSecret, "msg_1", nowSec, body);
    const sigDual = await signStandardWebhook([oldSecret, newSecret], "msg_1", nowSec, body);

    const okOld = await verifyStandardWebhook(
      [newSecret, oldSecret],
      { "webhook-id": "msg_1", "webhook-timestamp": String(nowSec), "webhook-signature": sigOld, "x-mcp-subscription-id": "sub_1" },
      body,
      { nowMs },
    );
    expect(okOld.ok).toBe(true);

    const okDual = await verifyStandardWebhook(
      [newSecret],
      { "webhook-id": "msg_1", "webhook-timestamp": String(nowSec), "webhook-signature": sigDual },
      body,
      { nowMs },
    );
    expect(okDual.ok).toBe(true);

    const tampered = await verifyStandardWebhook(
      [oldSecret],
      { "webhook-id": "msg_1", "webhook-timestamp": String(nowSec), "webhook-signature": sigOld },
      `${body} `,
      { nowMs },
    );
    expect(tampered).toEqual({ ok: false, reason: "signature_mismatch" });

    const stale = await verifyStandardWebhook(
      [oldSecret],
      { "webhook-id": "msg_1", "webhook-timestamp": String(nowSec - 301), "webhook-signature": sigOld },
      body,
      { nowMs },
    );
    expect(stale).toEqual({ ok: false, reason: "stale" });

    const huge = "x".repeat(STANDARD_WEBHOOK_MAX_BODY_BYTES + 1);
    const oversize = await verifyStandardWebhook(
      [oldSecret],
      { "webhook-id": "msg_1", "webhook-timestamp": String(nowSec), "webhook-signature": sigOld },
      huge,
      { nowMs },
    );
    expect(oversize).toEqual({ ok: false, reason: "body_too_large" });
  });

  // admits: boundary-io: Executor webhook parsing must echo verification challenges, strip all payload data prose, and match Olympus's deterministic delivery_id.
  it("handles verification challenges, strips untrusted app payload prose, and parses shared executor.app_event wrappers", async () => {
    const challenge = await parseExecutorWebhookDelivery(
      JSON.stringify({ type: "verification", challenge: "chal_abc123" }),
      { webhookId: "msg_ver" },
    );
    expect(challenge).toEqual({ kind: "challenge", challenge: "chal_abc123" });

    const secretProse = "CONFIDENTIAL_BODY_SHOULD_BE_DROPPED";
    const named = await parseExecutorWebhookDelivery(
      JSON.stringify({
        name: "github.pr.merged",
        eventId: "evt_42",
        timestamp: "2026-12-08T00:00:00.000Z",
        data: { body: secretProse, token: "never_forward" },
      }),
      { webhookId: "msg_42", subscriptionId: "sub_99" },
    );
    expect(named.kind).toBe("event");
    if (named.kind === "event") {
      expect(JSON.stringify(named.envelope)).not.toContain(secretProse);
      expect(named.envelope.subjects).toEqual(["executor:event:github.pr.merged", "executor:app:github"]);
      expect(named.envelope.delivery_id).toBe(await computeExecutorDeliveryId("github", "pr.merged", "msg_42"));
      expect(named.envelope.facts).toEqual({
        app: "github",
        event: "pr.merged",
        event_id: "evt_42",
        subscription_id: "sub_99",
      });
    }

    const wrapped = await parseExecutorWebhookDelivery(
      JSON.stringify({
        name: "executor.app_event",
        timestamp: "2026-12-08T00:01:00.000Z",
        data: { app: "billing", event: "invoice.paid", payload: { secret: secretProse } },
      }),
      { webhookId: "msg_43" },
    );
    expect(wrapped.kind).toBe("event");
    if (wrapped.kind === "event") {
      expect(JSON.stringify(wrapped.envelope)).not.toContain(secretProse);
      expect(wrapped.envelope.facts).toEqual({ app: "billing", event: "invoice.paid" });
    }
  });
});
