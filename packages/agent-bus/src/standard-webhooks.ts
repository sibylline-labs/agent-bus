/**
 * Standard Webhooks (`whsec_` HMAC-SHA256) signing, constant-time WebCrypto verification,
 * and content-free Executor MCP Events delivery-to-`bus-envelope@1` mapping.
 *
 * Pure Web Standard TypeScript — runs identically in Bun, Node 20+, and Cloudflare Workers.
 */

import {
  BUS_ENVELOPE_SCHEMA,
  type BusEnvelope,
  EXECUTOR_ID_RE,
  decodeBusEnvelope,
  formatSubject,
  parseSubject,
} from "./envelope.js";

export const STANDARD_WEBHOOK_MAX_BODY_BYTES = 256 * 1024;
export const STANDARD_WEBHOOK_TOLERANCE_SECONDS = 300;
export const STANDARD_WEBHOOK_MAX_SIGNATURES = 8;
export const EXECUTOR_ORIGIN_URL = "https://app.executor.sh";

const SHARED_EVENT_NAME = "executor.app_event";
const ID_RE = /^[\x21-\x7e]{1,256}$/;
const TIMESTAMP_RE = /^[0-9]{1,12}$/;
const V1_RE = /^v1,([A-Za-z0-9+/]{43}=)$/;
const WHSEC_RE = /^whsec_([A-Za-z0-9+/=]{32,128})$/;

const utf8 = new TextEncoder();

export interface StandardWebhookHeaders {
  readonly id: string;
  readonly timestamp: string;
  readonly signature: string;
  readonly subscriptionId: string | null;
}

export type HeaderSource = Headers | Readonly<Record<string, string | undefined>>;

function readHeader(headers: HeaderSource, name: string): string | null {
  if (typeof (headers as Headers).get === "function") {
    return (headers as Headers).get(name);
  }
  const rec = headers as Readonly<Record<string, string | undefined>>;
  const lower = name.toLowerCase();
  for (const [k, v] of Object.entries(rec)) {
    if (k.toLowerCase() === lower && v !== undefined) return v;
  }
  return null;
}

function toBytes(body: Uint8Array | string): Uint8Array<ArrayBuffer> {
  if (typeof body === "string") return utf8.encode(body) as Uint8Array<ArrayBuffer>;
  const copy = new Uint8Array(new ArrayBuffer(body.byteLength));
  copy.set(body);
  return copy;
}

function fromBase64(b64: string): Uint8Array<ArrayBuffer> | null {
  try {
    const bin = atob(b64);
    const out = new Uint8Array(new ArrayBuffer(bin.length));
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  } catch {
    return null;
  }
}

function toBase64(bytes: Uint8Array): string {
  let bin = "";
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin);
}

function toBase64Url(bytes: Uint8Array): string {
  return toBase64(bytes).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function signingInput(id: string, timestamp: string, body: Uint8Array): Uint8Array<ArrayBuffer> {
  const prefix = utf8.encode(`${id}.${timestamp}.`);
  const content = new Uint8Array(new ArrayBuffer(prefix.byteLength + body.byteLength));
  content.set(prefix);
  content.set(body, prefix.byteLength);
  return content;
}

/** Generate a fresh `whsec_` signing secret (32 random bytes, base64-encoded). */
export function generateWebhookSecret(byteCount = 32): string {
  if (byteCount < 24 || byteCount > 64) {
    throw new RangeError("Standard Webhooks secret must be between 24 and 64 bytes");
  }
  const bytes = crypto.getRandomValues(new Uint8Array(byteCount));
  return `whsec_${toBase64(bytes)}`;
}

/** Sign raw body bytes with one or more `whsec_` secrets (space-separated `v1,<base64>` header). */
export async function signStandardWebhook(
  secrets: string | readonly string[],
  webhookId: string,
  timestampSeconds: number | string,
  body: Uint8Array | string,
): Promise<string> {
  const list = typeof secrets === "string" ? [secrets] : secrets;
  if (list.length === 0) throw new Error("At least one whsec_ secret is required");
  const ts = String(timestampSeconds);
  if (!ID_RE.test(webhookId) || !TIMESTAMP_RE.test(ts)) {
    throw new Error("Invalid webhook-id or webhook-timestamp");
  }
  const content = signingInput(webhookId, ts, toBytes(body));
  const sigs: string[] = [];
  for (const secret of list) {
    const m = WHSEC_RE.exec(secret);
    if (!m) throw new Error("Invalid whsec_ secret format");
    const rawKey = fromBase64(m[1]!);
    if (!rawKey || rawKey.byteLength < 24 || rawKey.byteLength > 64) {
      throw new Error("Invalid whsec_ secret byte length");
    }
    const key = await crypto.subtle.importKey("raw", rawKey, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const mac = await crypto.subtle.sign("HMAC", key, content);
    sigs.push(`v1,${toBase64(new Uint8Array(mac))}`);
  }
  return sigs.join(" ");
}

export type VerifyStandardWebhookResult =
  | { readonly ok: true; readonly headers: StandardWebhookHeaders }
  | { readonly ok: false; readonly reason: "malformed" | "stale" | "body_too_large" | "signature_mismatch" | "no_secret" };

export interface VerifyStandardWebhookOptions {
  readonly nowMs?: number;
  readonly toleranceSeconds?: number;
  readonly maxBodyBytes?: number;
  readonly maxSignatures?: number;
}

/**
 * Constant-time WebCrypto verification of a Standard Webhooks delivery against one or more
 * active `whsec_` secrets (supporting dual-signing overlap during secret rotation).
 */
export async function verifyStandardWebhook(
  secrets: readonly string[],
  headers: HeaderSource,
  rawBody: Uint8Array | string,
  opts: VerifyStandardWebhookOptions = {},
): Promise<VerifyStandardWebhookResult> {
  const id = readHeader(headers, "webhook-id") ?? "";
  const timestamp = readHeader(headers, "webhook-timestamp") ?? "";
  const signature = readHeader(headers, "webhook-signature") ?? "";
  const subscriptionId = readHeader(headers, "x-mcp-subscription-id");

  if (!ID_RE.test(id) || !TIMESTAMP_RE.test(timestamp) || signature === "" || signature.length > 1024) {
    return { ok: false, reason: "malformed" };
  }

  const nowMs = opts.nowMs ?? Date.now();
  const tolerance = opts.toleranceSeconds ?? STANDARD_WEBHOOK_TOLERANCE_SECONDS;
  const age = Math.abs(Math.floor(nowMs / 1000) - Number(timestamp));
  if (age > tolerance) return { ok: false, reason: "stale" };

  const bytes = toBytes(rawBody);
  const maxBytes = opts.maxBodyBytes ?? STANDARD_WEBHOOK_MAX_BODY_BYTES;
  if (bytes.byteLength > maxBytes) return { ok: false, reason: "body_too_large" };

  const validSecrets = secrets.filter((s) => WHSEC_RE.test(s));
  if (validSecrets.length === 0) return { ok: false, reason: "no_secret" };

  const maxSigs = opts.maxSignatures ?? STANDARD_WEBHOOK_MAX_SIGNATURES;
  const presented = signature
    .split(" ")
    .flatMap((part) => V1_RE.exec(part)?.[1] ?? [])
    .slice(0, maxSigs);
  if (presented.length === 0) return { ok: false, reason: "signature_mismatch" };

  const content = signingInput(id, timestamp, bytes);
  for (const secret of validSecrets) {
    const rawKey = fromBase64(secret.slice("whsec_".length));
    if (!rawKey) continue;
    const key = await crypto.subtle.importKey("raw", rawKey, { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
    for (const candidate of presented) {
      const mac = fromBase64(candidate);
      if (!mac) continue;
      if (await crypto.subtle.verify("HMAC", key, mac, content)) {
        return { ok: true, headers: { id, timestamp, signature, subscriptionId } };
      }
    }
  }
  return { ok: false, reason: "signature_mismatch" };
}

export type ExecutorDropReason =
  | "unreadable"
  | "control_message"
  | "malformed_data"
  | "no_subject"
  | "envelope_invalid";

export type ExecutorDelivery =
  | { readonly kind: "challenge"; readonly challenge: string }
  | { readonly kind: "event"; readonly envelope: BusEnvelope }
  | { readonly kind: "drop"; readonly reason: ExecutorDropReason };

/** Deterministic per-event dedupe id matching Olympus `apps/ingest-executor`. */
export async function computeExecutorDeliveryId(app: string, event: string, webhookId: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", utf8.encode(JSON.stringify([app, event, webhookId])));
  return `executor:${toBase64Url(new Uint8Array(digest))}`;
}

/**
 * Map a verified Executor MCP Events webhook body into a challenge echo or a content-free
 * `bus-envelope@1` record. App payload `data` is never copied into the envelope.
 */
export async function parseExecutorWebhookDelivery(
  rawBody: Uint8Array | string,
  headers: { readonly webhookId: string; readonly subscriptionId?: string | null },
): Promise<ExecutorDelivery> {
  let parsed: unknown;
  try {
    const text = typeof rawBody === "string" ? rawBody : new TextDecoder().decode(rawBody);
    parsed = JSON.parse(text) as unknown;
  } catch {
    return { kind: "drop", reason: "unreadable" };
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return { kind: "drop", reason: "malformed_data" };
  }
  const obj = parsed as Record<string, unknown>;
  if (obj.type === "verification" && typeof obj.challenge === "string" && obj.challenge.length <= 1024) {
    return { kind: "challenge", challenge: obj.challenge };
  }
  if (typeof obj.type === "string") {
    return { kind: "drop", reason: "control_message" };
  }
  if (typeof obj.name !== "string" || typeof obj.timestamp !== "string") {
    return { kind: "drop", reason: "malformed_data" };
  }
  let app: string;
  let event: string;
  if (obj.name === SHARED_EVENT_NAME) {
    if (typeof obj.data !== "object" || obj.data === null || Array.isArray(obj.data)) {
      return { kind: "drop", reason: "malformed_data" };
    }
    const wrapper = obj.data as Record<string, unknown>;
    if (typeof wrapper.app !== "string" || typeof wrapper.event !== "string") {
      return { kind: "drop", reason: "malformed_data" };
    }
    app = wrapper.app;
    event = wrapper.event;
  } else {
    const dot = obj.name.indexOf(".");
    if (dot < 1) return { kind: "drop", reason: "malformed_data" };
    app = obj.name.slice(0, dot);
    event = obj.name.slice(dot + 1);
  }

  const subjects = [formatSubject({ kind: "executor:event", app, event }), formatSubject({ kind: "executor:app", app })];
  if (subjects.some((s) => parseSubject(s) === null)) {
    return { kind: "drop", reason: "no_subject" };
  }

  const eventId = typeof obj.eventId === "string" && EXECUTOR_ID_RE.test(obj.eventId) ? obj.eventId : undefined;
  const subId =
    typeof headers.subscriptionId === "string" && EXECUTOR_ID_RE.test(headers.subscriptionId)
      ? headers.subscriptionId
      : undefined;

  const decoded = decodeBusEnvelope({
    envelope: BUS_ENVELOPE_SCHEMA,
    type: "executor.event",
    action: "emitted",
    subjects,
    actor: "executor",
    actor_trust: "external",
    url: EXECUTOR_ORIGIN_URL,
    occurred_at: obj.timestamp,
    delivery_id: await computeExecutorDeliveryId(app, event, headers.webhookId),
    facts: {
      app,
      event,
      ...(eventId !== undefined ? { event_id: eventId } : {}),
      ...(subId !== undefined ? { subscription_id: subId } : {}),
    },
  });
  return decoded.ok ? { kind: "event", envelope: decoded.value } : { kind: "drop", reason: "envelope_invalid" };
}
