/**
 * `bus-channel@1`: cross-harness agent-to-agent channel messages (`agent.steer`, `agent.nudge`,
 * `agent.handback`, `duck.context`), five work-anchored channel subjects (`session:`, `agent:`,
 * `issue:`, `repo:`, `lane:`), `obl_` sandbox leases, and credential-prefix guard.
 */

import { type DecodeResult, GH_REPO_PATTERN, SUBJECT_MAX, type SubjectPattern, matchSubject } from "./envelope.js";

export const BUS_CHANNEL_SCHEMA = "bus-channel@1" as const;

export const BUS_CHANNEL_KINDS = ["agent.steer", "agent.nudge", "agent.handback", "duck.context"] as const;
export type BusChannelKind = (typeof BUS_CHANNEL_KINDS)[number];

export const BUS_CHANNEL_DELIVERIES = ["queue", "steer", "context"] as const;
export type BusChannelDelivery = (typeof BUS_CHANNEL_DELIVERIES)[number];

export const BUS_SESSION_RUNTIMES = ["claude-code", "opencode", "sdk"] as const;
export type BusSessionRuntime = (typeof BUS_SESSION_RUNTIMES)[number];

export const BUS_SESSION_STATES = ["busy", "idle", "wedged"] as const;
export type BusSessionState = (typeof BUS_SESSION_STATES)[number];

export const BUS_CHANNEL_BODY_MAX_BYTES = 2048;
export const BUS_CHANNEL_SUBS_MAX = 32;
export const BUS_LEASE_TTL_MIN_SECONDS = 60;
export const BUS_LEASE_TTL_DEFAULT_SECONDS = 28_800;
export const BUS_LEASE_TTL_MAX_SECONDS = 86_400;

const SESSION_ID = "(?!operator(?![A-Za-z0-9._:-]))[A-Za-z0-9][A-Za-z0-9._:-]{0,127}";
const AGENT_NAME = "[a-z0-9][a-z0-9._-]{0,63}";
const ISSUE_KEY = "[A-Z0-9]{2,10}-[1-9][0-9]{0,9}";
const LANE_SLUG = "(?=[a-z0-9-]{1,64}$)[a-z0-9]+(?:-[a-z0-9]+)*";

export const BUS_SESSION_ID_RE = new RegExp(`^${SESSION_ID}$`);
export const BUS_AGENT_NAME_RE = new RegExp(`^${AGENT_NAME}$`);
export const BUS_ISSUE_KEY_RE = new RegExp(`^${ISSUE_KEY}$`);
export const BUS_REPO_RE = new RegExp(`^${GH_REPO_PATTERN}$`);
export const BUS_LANE_SLUG_RE = new RegExp(`^${LANE_SLUG}$`);
export const BUS_REPLY_TOKEN_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;

const SESSION_RE = new RegExp(`^session:(${SESSION_ID})$`);
const AGENT_RE = new RegExp(`^agent:(${AGENT_NAME})$`);
const ISSUE_RE = new RegExp(`^issue:(${ISSUE_KEY})$`);
const REPO_RE = new RegExp(`^repo:(${GH_REPO_PATTERN})$`);
const LANE_RE = new RegExp(`^lane:(${LANE_SLUG})$`);
const CHANNEL_PREFIX_RE = /^(?:session|agent|issue|repo|lane):[!-)+-~]*$/;
const CHANNEL_BODY_RE = /^[^\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F-\u009F]*$/;

export type ParsedChannelSubject =
  | { readonly kind: "session"; readonly id: string }
  | { readonly kind: "agent"; readonly name: string }
  | { readonly kind: "issue"; readonly key: string }
  | { readonly kind: "repo"; readonly repo: string }
  | { readonly kind: "lane"; readonly slug: string };

export function parseChannelSubject(raw: unknown): ParsedChannelSubject | null {
  if (typeof raw !== "string" || raw.length > SUBJECT_MAX) return null;
  let m: RegExpExecArray | null;
  if ((m = SESSION_RE.exec(raw))) return { kind: "session", id: m[1]! };
  if ((m = AGENT_RE.exec(raw))) return { kind: "agent", name: m[1]! };
  if ((m = ISSUE_RE.exec(raw))) return { kind: "issue", key: m[1]! };
  if ((m = REPO_RE.exec(raw))) return { kind: "repo", repo: m[1]! };
  if ((m = LANE_RE.exec(raw))) return { kind: "lane", slug: m[1]! };
  return null;
}

export function formatChannelSubject(subject: ParsedChannelSubject): string {
  switch (subject.kind) {
    case "session":
      return `session:${subject.id}`;
    case "agent":
      return `agent:${subject.name}`;
    case "issue":
      return `issue:${subject.key}`;
    case "repo":
      return `repo:${subject.repo}`;
    case "lane":
      return `lane:${subject.slug}`;
  }
}

export function parseChannelSubjectPattern(raw: unknown): SubjectPattern | null {
  if (typeof raw !== "string" || raw.length > SUBJECT_MAX) return null;
  if (raw.endsWith("*")) {
    const prefix = raw.slice(0, -1);
    return CHANNEL_PREFIX_RE.test(prefix) ? { kind: "prefix", prefix } : null;
  }
  return parseChannelSubject(raw) ? { kind: "exact", subject: raw } : null;
}

export function patternCovers(grant: SubjectPattern, requested: SubjectPattern): boolean {
  if (requested.kind === "exact") return matchSubject(grant, requested.subject);
  return grant.kind === "prefix" && requested.prefix.startsWith(grant.prefix);
}

export const BUS_SECRET_PREFIXES = [
  "github_pat_",
  "lin_api_",
  "sibdc_",
  "whsec_",
  "ghp_",
  "gho_",
  "ghu_",
  "ghs_",
  "ghr_",
  "obl_",
  "oly_",
  "sib_",
  "sk_",
] as const;
export type BusSecretPrefix = (typeof BUS_SECRET_PREFIXES)[number];

const SECRET_TAIL_MIN = 8;
const SECRET_RE = new RegExp(`(?:^|[^A-Za-z0-9])(${BUS_SECRET_PREFIXES.join("|")})[A-Za-z0-9_+/=-]{${SECRET_TAIL_MIN},}`);

export type SecretVerdict =
  | { readonly ok: true }
  | { readonly ok: false; readonly code: "secret_in_payload"; readonly prefix: BusSecretPrefix };

export function refuseSecretPrefixes(text: string): SecretVerdict {
  const m = SECRET_RE.exec(text);
  return m === null ? { ok: true } : { ok: false, code: "secret_in_payload", prefix: m[1] as BusSecretPrefix };
}

export const LEASE_PREFIX = "obl_";
const ULID = "[0-9A-HJKMNP-TV-Z]{26}";
const SECRET = "[A-Za-z0-9_-]{43}";
const LEASE_RE = new RegExp(`^${LEASE_PREFIX}(${ULID})_(${SECRET})$`);
const ULID_RE = new RegExp(`^${ULID}$`);
const SECRET_PART_RE = new RegExp(`^${SECRET}$`);

export function formatLease(orgUlid: string, secret: string): string | null {
  if (!ULID_RE.test(orgUlid) || !SECRET_PART_RE.test(secret)) return null;
  return `${LEASE_PREFIX}${orgUlid}_${secret}`;
}

export function parseLease(raw: unknown): { readonly orgId: string; readonly secret: string } | null {
  if (typeof raw !== "string") return null;
  const m = LEASE_RE.exec(raw);
  return m === null ? null : { orgId: m[1]!, secret: m[2]! };
}

export function channelBodyBytes(body: string): number {
  return new TextEncoder().encode(body).byteLength;
}

export interface BusChannelMessage {
  readonly channel: typeof BUS_CHANNEL_SCHEMA;
  readonly kind: BusChannelKind;
  readonly to: string;
  readonly delivery: BusChannelDelivery;
  readonly body: string;
  readonly reply_to: string | null;
}

const CHANNEL_MSG_KEYS = new Set(["channel", "kind", "to", "delivery", "body", "reply_to"]);

export function decodeBusChannelMessage(raw: unknown): DecodeResult<BusChannelMessage> {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
    return { ok: false, error: "channel message must be an object" };
  }
  const rec = raw as Record<string, unknown>;
  for (const key of Object.keys(rec)) {
    if (!CHANNEL_MSG_KEYS.has(key)) return { ok: false, error: `undeclared channel key: ${key}` };
  }
  if (rec.channel !== BUS_CHANNEL_SCHEMA) return { ok: false, error: "invalid channel version" };
  if (typeof rec.kind !== "string" || !(BUS_CHANNEL_KINDS as readonly string[]).includes(rec.kind)) {
    return { ok: false, error: "invalid kind" };
  }
  if (typeof rec.to !== "string" || parseChannelSubject(rec.to) === null) return { ok: false, error: "invalid to subject" };
  if (typeof rec.delivery !== "string" || !(BUS_CHANNEL_DELIVERIES as readonly string[]).includes(rec.delivery)) {
    return { ok: false, error: "invalid delivery" };
  }
  if (rec.kind === "duck.context" && rec.delivery !== "context") {
    return { ok: false, error: "duck.context requires delivery=context" };
  }
  if (
    typeof rec.body !== "string" ||
    rec.body.length === 0 ||
    !CHANNEL_BODY_RE.test(rec.body) ||
    channelBodyBytes(rec.body) > BUS_CHANNEL_BODY_MAX_BYTES
  ) {
    return { ok: false, error: "invalid channel body" };
  }
  let replyTo: string | null = null;
  if (rec.reply_to !== undefined && rec.reply_to !== null) {
    if (typeof rec.reply_to !== "string" || !BUS_REPLY_TOKEN_RE.test(rec.reply_to)) {
      return { ok: false, error: "invalid reply_to" };
    }
    replyTo = rec.reply_to;
  }
  return {
    ok: true,
    value: {
      channel: BUS_CHANNEL_SCHEMA,
      kind: rec.kind as BusChannelKind,
      to: rec.to,
      delivery: rec.delivery as BusChannelDelivery,
      body: rec.body,
      reply_to: replyTo,
    },
  };
}
