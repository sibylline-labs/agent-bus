import { describe, expect, it } from "bun:test";
import {
  BUS_CHANNEL_SCHEMA,
  BUS_ENVELOPE_SCHEMA,
  buildConnectUrl,
  decodeBusChannelMessage,
  decodeBusClientFrame,
  decodeBusEnvelope,
  decodeBusServerFrame,
  formatLease,
  formatSubject,
  matchSubject,
  matchesSubscriptionRules,
  parseChannelSubject,
  parseLease,
  parseSubject,
  parseSubjectPattern,
  parseSubscriptionRule,
  readBusEnvelope,
  refuseSecretPrefixes,
} from "@sibylline-labs/agent-bus/core";

describe("bus-envelope@1, bus-channel@1, and bus-wire@3 codecs", () => {
  // admits: boundary-io: verifies executor.event strict vs tolerant decode and subject/glob boundaries against the Olympus contract.
  it("decodes executor.event strictly and tolerantly and enforces subject/glob rules", () => {
    const valid = {
      envelope: BUS_ENVELOPE_SCHEMA,
      type: "executor.event",
      action: "emitted",
      subjects: ["executor:event:tracker.issue.opened", "executor:app:tracker"],
      actor: "executor",
      actor_trust: "external",
      url: "https://app.executor.sh",
      occurred_at: "2026-12-08T00:00:00.000Z",
      delivery_id: "executor:AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_AbCdE",
      facts: {
        app: "tracker",
        event: "issue.opened",
        event_id: "evt_01J00000000000000000000001",
        subscription_id: "sub_01J00000000000000000000001",
      },
    };
    const strict = decodeBusEnvelope(valid);
    expect(strict.ok).toBe(true);

    const withFutureFact = { ...valid, facts: { ...valid.facts, added_later: "x" } };
    expect(decodeBusEnvelope(withFutureFact).ok).toBe(false);
    const tolerant = readBusEnvelope(withFutureFact);
    expect(tolerant.ok).toBe(true);
    if (tolerant.ok) {
      expect(tolerant.value.facts).toEqual(valid.facts);
    }

    const parsedApp = parseSubject("executor:app:my-app");
    const parsedEvt = parseSubject("executor:event:my-app.ticket.created");
    expect(parsedApp).toEqual({ kind: "executor:app", app: "my-app" });
    expect(parsedEvt).toEqual({ kind: "executor:event", app: "my-app", event: "ticket.created" });
    expect(formatSubject(parsedApp!)).toBe("executor:app:my-app");
    expect(formatSubject(parsedEvt!)).toBe("executor:event:my-app.ticket.created");

    const glob = parseSubjectPattern("executor:*")!;
    expect(matchSubject(glob, "executor:event:my-app.ticket.created")).toBe(true);
    expect(matchSubject(glob, "linear:issue:ABC-1")).toBe(false);
    expect(parseSubjectPattern("*")).toBeNull();
    expect(parseSubjectPattern("executor:app:Bad.Dot")).toBeNull();

    const rules = [parseSubscriptionRule("executor:*")!, parseSubscriptionRule("!executor:event:my-app.noisy")!];
    expect(matchesSubscriptionRules(rules, ["executor:event:my-app.ticket.created", "executor:app:my-app"])).toBe(true);
    expect(matchesSubscriptionRules(rules, ["executor:event:my-app.noisy", "executor:app:my-app"])).toBe(false);
  });

  // admits: algorithmic: secret-prefix guard, lease grammar, and wire frame validation enforce fail-closed security invariants.
  it("enforces secret-prefix refusal, obl_ lease parsing, and bus-wire@3 frames", () => {
    const sampleSecret = ["sib", "1234567890abcdef"].join("_");
    const sampleWebhookSecret = ["whsec", "ABCDEFGHIJKLMNOPQRSTUVWX"].join("_");
    expect(refuseSecretPrefixes("clean status note")).toEqual({ ok: true });
    expect(refuseSecretPrefixes(`token ${sampleSecret}`)).toEqual({
      ok: false,
      code: "secret_in_payload",
      prefix: "sib_",
    });
    expect(refuseSecretPrefixes(`secret=${sampleWebhookSecret}`)).toEqual({
      ok: false,
      code: "secret_in_payload",
      prefix: "whsec_",
    });

    const org = "01J00000000000000000000001";
    const sec = "A".repeat(43);
    const lease = formatLease(org, sec)!;
    expect(parseLease(lease)).toEqual({ orgId: org, secret: sec });
    expect(parseLease("obl_bad")).toBeNull();

    expect(parseChannelSubject("session:ses_123")).toEqual({ kind: "session", id: "ses_123" });
    expect(parseChannelSubject("session:operator")).toBeNull();

    const msg = decodeBusChannelMessage({
      channel: BUS_CHANNEL_SCHEMA,
      kind: "duck.context",
      to: "repo:acme/web",
      delivery: "context",
      body: "CI green on main",
      reply_to: null,
    });
    expect(msg.ok).toBe(true);
    expect(
      decodeBusChannelMessage({
        channel: BUS_CHANNEL_SCHEMA,
        kind: "duck.context",
        to: "repo:acme/web",
        delivery: "steer",
        body: "cannot steer duck.context",
        reply_to: null,
      }).ok,
    ).toBe(false);

    expect(buildConnectUrl("https://api.sibylline.group/", "dev-1")).toBe(
      "wss://api.sibylline.group/v1/bus/connect?machine=dev-1",
    );
    expect(buildConnectUrl("http://127.0.0.1:8787", "dev-1", { ephemeral: true })).toBe(
      "ws://127.0.0.1:8787/v1/bus/connect?machine=dev-1&ephemeral=1",
    );
    expect(() => buildConnectUrl("https://api.sibylline.group", "bad/machine")).toThrow();

    expect(decodeBusServerFrame({ t: "hello", seq_head: 5, cursor: 2, floor: 1 }).ok).toBe(true);
    expect(decodeBusServerFrame({ t: "unknown" }).ok).toBe(false);
    expect(decodeBusClientFrame({ t: "ack", seq: 3 }).ok).toBe(true);
    expect(decodeBusClientFrame({ t: "ack", seq: 0 }).ok).toBe(false);
  });
});
