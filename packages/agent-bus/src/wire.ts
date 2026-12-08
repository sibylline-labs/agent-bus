/**
 * `bus-wire@3` WebSocket protocol frames, bounds, URL builders, and codecs.
 */

import {
  BUS_AGENT_NAME_RE,
  BUS_CHANNEL_SUBS_MAX,
  BUS_ISSUE_KEY_RE,
  BUS_LANE_SLUG_RE,
  BUS_REPO_RE,
  BUS_SESSION_ID_RE,
  BUS_SESSION_RUNTIMES,
  BUS_SESSION_STATES,
  type BusChannelMessage,
  type BusSessionRuntime,
  type BusSessionState,
  decodeBusChannelMessage,
  parseChannelSubjectPattern,
} from "./channel.js";
import { type BusEnvelope, type DecodeResult, ISO_UTC_DATETIME, readBusEnvelope } from "./envelope.js";

export const BUS_WIRE_SCHEMA = "bus-wire@2" as const;
export const BUS_WIRE_V3_SCHEMA = "bus-wire@3" as const;

export const BUS_CONNECT_PATH = "/v1/bus/connect";
export const BUS_LEASES_PATH = "/v1/bus/leases";
export const BUS_PUBLISH_PATH = "/v1/bus/publish";
export const BUS_MACHINES_PATH = "/v1/bus/machines";
export const BUS_MACHINE_QUERY = "machine";
export const BUS_EPHEMERAL_QUERY = "ephemeral";

export const BUS_FRAME_MAX_BYTES = 1024;
export const BUS_CHANNEL_FRAME_MAX_BYTES = 16_384;
export const BUS_HUB_FRAME_MAX_BYTES = 256 * 1024;
export const BUS_REPLAY_PAGE = 100;
export const BUS_ROSTER_MAX = 256;
export const BUS_ACTIVE_WITHIN_MAX_SECONDS = 604_800;

export const BUS_MACHINE_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;
export const BUS_PUBLISH_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;

export const BUS_WIRE_V3_ERROR_CODES = [
  "bad_frame",
  "ack_beyond_head",
  "scope_denied",
  "wake_forbidden",
  "secret_in_payload",
  "payload_too_large",
  "rate_limited",
  "feature_disabled",
  "session_unknown",
] as const;
export type BusWireV3ErrorCode = (typeof BUS_WIRE_V3_ERROR_CODES)[number];

export interface AckFrame {
  readonly t: "ack";
  readonly seq: number;
}

export interface ReplayFrame {
  readonly t: "replay";
  readonly after: number;
}

export interface SessionAttachFrame {
  readonly t: "session_attach";
  readonly session: string;
  readonly runtime: BusSessionRuntime;
  readonly agent?: string;
  readonly repo?: string;
  readonly issue?: string;
  readonly lane?: string;
  readonly caller_session?: string | null;
  readonly state?: BusSessionState;
  readonly last_active_at?: string;
}

export interface SessionDetachFrame {
  readonly t: "session_detach";
  readonly session: string;
}

export interface SubscribeFrame {
  readonly t: "subscribe";
  readonly session: string;
  readonly patterns: readonly string[];
}

export interface PublishFrame {
  readonly t: "publish";
  readonly id: string;
  readonly session?: string;
  readonly message: BusChannelMessage;
  readonly active_within_seconds?: number;
}

export interface ChannelAckFrame {
  readonly t: "channel_ack";
  readonly session: string;
  readonly c_seq: number;
}

export type BusClientFrame =
  | AckFrame
  | ReplayFrame
  | SessionAttachFrame
  | SessionDetachFrame
  | SubscribeFrame
  | PublishFrame
  | ChannelAckFrame;

export interface HelloFrame {
  readonly t: "hello";
  readonly seq_head: number;
  readonly cursor: number;
  readonly floor: number;
}

export interface EventFrame {
  readonly t: "event";
  readonly seq: number;
  readonly envelope: BusEnvelope;
}

export interface AckedFrame {
  readonly t: "acked";
  readonly cursor: number;
}

export interface ReplayedFrame {
  readonly t: "replayed";
  readonly through: number;
  readonly floor: number;
  readonly more: boolean;
}

export interface ChannelEventFrame {
  readonly t: "channel_event";
  readonly c_seq: number;
  readonly session: string;
  readonly from: string;
  readonly sent_at: string;
  readonly message: BusChannelMessage;
}

export interface RosterEntry {
  readonly session: string;
  readonly runtime: BusSessionRuntime;
  readonly agent?: string;
  readonly repo?: string;
  readonly issue?: string;
  readonly lane?: string;
  readonly caller_session: string | null;
  readonly state: BusSessionState;
  readonly attached_at: string;
  readonly last_active_at?: string;
}

export interface RosterFrame {
  readonly t: "roster";
  readonly sessions: readonly RosterEntry[];
}

export interface ErrorFrame {
  readonly t: "error";
  readonly code: BusWireV3ErrorCode;
  readonly ref?: string;
}

export type BusServerFrame =
  | HelloFrame
  | EventFrame
  | AckedFrame
  | ReplayedFrame
  | ChannelEventFrame
  | RosterFrame
  | ErrorFrame;

export function toWsBaseUrl(httpOrWsUrl: string): string {
  return httpOrWsUrl.replace(/^https:/i, "wss:").replace(/^http:/i, "ws:").replace(/\/+$/, "");
}

export function toHttpBaseUrl(httpOrWsUrl: string): string {
  return httpOrWsUrl.replace(/^wss:/i, "https:").replace(/^ws:/i, "http:").replace(/\/+$/, "");
}

export function buildConnectUrl(baseUrl: string, machine: string, opts: { readonly ephemeral?: boolean } = {}): string {
  if (!BUS_MACHINE_ID_RE.test(machine)) {
    throw new Error(`Invalid BusMachineId: must match ${BUS_MACHINE_ID_RE.source}`);
  }
  const suffix = opts.ephemeral ? `&${BUS_EPHEMERAL_QUERY}=1` : "";
  return `${toWsBaseUrl(baseUrl)}${BUS_CONNECT_PATH}?${BUS_MACHINE_QUERY}=${encodeURIComponent(machine)}${suffix}`;
}

export function buildProbeUrl(baseUrl: string, machine: string): string {
  if (!BUS_MACHINE_ID_RE.test(machine)) {
    throw new Error(`Invalid BusMachineId: must match ${BUS_MACHINE_ID_RE.source}`);
  }
  return `${toHttpBaseUrl(baseUrl)}${BUS_CONNECT_PATH}?${BUS_MACHINE_QUERY}=${encodeURIComponent(machine)}`;
}

function isPosInt(v: unknown): v is number {
  return typeof v === "number" && Number.isSafeInteger(v) && v >= 1;
}

function isNonNegInt(v: unknown): v is number {
  return typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
}

export function decodeBusServerFrame(raw: unknown): DecodeResult<BusServerFrame> {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
    return { ok: false, error: "frame must be an object" };
  }
  const f = raw as Record<string, unknown>;
  switch (f.t) {
    case "hello":
      if (!isNonNegInt(f.seq_head) || !isNonNegInt(f.cursor) || !isNonNegInt(f.floor)) {
        return { ok: false, error: "invalid hello positions" };
      }
      return { ok: true, value: { t: "hello", seq_head: f.seq_head, cursor: f.cursor, floor: f.floor } };
    case "event": {
      if (!isPosInt(f.seq)) return { ok: false, error: "invalid event seq" };
      const env = readBusEnvelope(f.envelope);
      if (!env.ok) return env;
      return { ok: true, value: { t: "event", seq: f.seq, envelope: env.value } };
    }
    case "acked":
      if (!isNonNegInt(f.cursor)) return { ok: false, error: "invalid acked cursor" };
      return { ok: true, value: { t: "acked", cursor: f.cursor } };
    case "replayed":
      if (!isNonNegInt(f.through) || !isNonNegInt(f.floor) || typeof f.more !== "boolean") {
        return { ok: false, error: "invalid replayed frame" };
      }
      return { ok: true, value: { t: "replayed", through: f.through, floor: f.floor, more: f.more } };
    case "channel_event": {
      if (!isPosInt(f.c_seq)) return { ok: false, error: "invalid channel_event c_seq" };
      if (typeof f.session !== "string" || !BUS_SESSION_ID_RE.test(f.session)) {
        return { ok: false, error: "invalid channel_event session" };
      }
      if (typeof f.from !== "string" || (f.from !== "operator" && !BUS_SESSION_ID_RE.test(f.from))) {
        return { ok: false, error: "invalid channel_event from" };
      }
      if (typeof f.sent_at !== "string" || !ISO_UTC_DATETIME.test(f.sent_at)) {
        return { ok: false, error: "invalid channel_event sent_at" };
      }
      const msg = decodeBusChannelMessage(f.message);
      if (!msg.ok) return msg;
      return {
        ok: true,
        value: { t: "channel_event", c_seq: f.c_seq, session: f.session, from: f.from, sent_at: f.sent_at, message: msg.value },
      };
    }
    case "roster": {
      if (!Array.isArray(f.sessions) || f.sessions.length > BUS_ROSTER_MAX) {
        return { ok: false, error: "invalid roster sessions" };
      }
      const sessions: RosterEntry[] = [];
      for (const item of f.sessions) {
        if (typeof item !== "object" || item === null || Array.isArray(item)) {
          return { ok: false, error: "invalid roster entry" };
        }
        const e = item as Record<string, unknown>;
        if (typeof e.session !== "string" || !BUS_SESSION_ID_RE.test(e.session)) return { ok: false, error: "invalid roster session" };
        if (typeof e.runtime !== "string" || !(BUS_SESSION_RUNTIMES as readonly string[]).includes(e.runtime)) {
          return { ok: false, error: "invalid roster runtime" };
        }
        if (typeof e.state !== "string" || !(BUS_SESSION_STATES as readonly string[]).includes(e.state)) {
          return { ok: false, error: "invalid roster state" };
        }
        if (typeof e.attached_at !== "string" || !ISO_UTC_DATETIME.test(e.attached_at)) {
          return { ok: false, error: "invalid roster attached_at" };
        }
        if (e.caller_session !== null && (typeof e.caller_session !== "string" || !BUS_SESSION_ID_RE.test(e.caller_session))) {
          return { ok: false, error: "invalid roster caller_session" };
        }
        const entry: RosterEntry = {
          session: e.session,
          runtime: e.runtime as BusSessionRuntime,
          caller_session: e.caller_session,
          state: e.state as BusSessionState,
          attached_at: e.attached_at,
          ...(typeof e.agent === "string" && BUS_AGENT_NAME_RE.test(e.agent) ? { agent: e.agent } : {}),
          ...(typeof e.repo === "string" && BUS_REPO_RE.test(e.repo) ? { repo: e.repo } : {}),
          ...(typeof e.issue === "string" && BUS_ISSUE_KEY_RE.test(e.issue) ? { issue: e.issue } : {}),
          ...(typeof e.lane === "string" && BUS_LANE_SLUG_RE.test(e.lane) ? { lane: e.lane } : {}),
          ...(typeof e.last_active_at === "string" && ISO_UTC_DATETIME.test(e.last_active_at) ? { last_active_at: e.last_active_at } : {}),
        };
        sessions.push(entry);
      }
      return { ok: true, value: { t: "roster", sessions } };
    }
    case "error": {
      if (typeof f.code !== "string" || !(BUS_WIRE_V3_ERROR_CODES as readonly string[]).includes(f.code)) {
        return { ok: false, error: "invalid error code" };
      }
      if (f.ref !== undefined && (typeof f.ref !== "string" || !BUS_PUBLISH_ID_RE.test(f.ref))) {
        return { ok: false, error: "invalid error ref" };
      }
      return {
        ok: true,
        value: {
          t: "error",
          code: f.code as BusWireV3ErrorCode,
          ...(f.ref !== undefined ? { ref: f.ref } : {}),
        },
      };
    }
    default:
      return { ok: false, error: "unknown server frame tag" };
  }
}

export function decodeBusClientFrame(raw: unknown): DecodeResult<BusClientFrame> {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
    return { ok: false, error: "client frame must be an object" };
  }
  const f = raw as Record<string, unknown>;
  switch (f.t) {
    case "ack":
      if (Object.keys(f).length !== 2 || !isPosInt(f.seq)) return { ok: false, error: "invalid ack frame" };
      return { ok: true, value: { t: "ack", seq: f.seq } };
    case "replay":
      if (Object.keys(f).length !== 2 || !isNonNegInt(f.after)) return { ok: false, error: "invalid replay frame" };
      return { ok: true, value: { t: "replay", after: f.after } };
    case "session_detach":
      if (Object.keys(f).length !== 2 || typeof f.session !== "string" || !BUS_SESSION_ID_RE.test(f.session)) {
        return { ok: false, error: "invalid session_detach frame" };
      }
      return { ok: true, value: { t: "session_detach", session: f.session } };
    case "channel_ack":
      if (
        Object.keys(f).length !== 3 ||
        typeof f.session !== "string" ||
        !BUS_SESSION_ID_RE.test(f.session) ||
        !isPosInt(f.c_seq)
      ) {
        return { ok: false, error: "invalid channel_ack frame" };
      }
      return { ok: true, value: { t: "channel_ack", session: f.session, c_seq: f.c_seq } };
    case "subscribe": {
      if (
        Object.keys(f).length !== 3 ||
        typeof f.session !== "string" ||
        !BUS_SESSION_ID_RE.test(f.session) ||
        !Array.isArray(f.patterns) ||
        f.patterns.length === 0 ||
        f.patterns.length > BUS_CHANNEL_SUBS_MAX
      ) {
        return { ok: false, error: "invalid subscribe frame" };
      }
      const seen = new Set<string>();
      const patterns: string[] = [];
      for (const p of f.patterns) {
        if (typeof p !== "string" || parseChannelSubjectPattern(p) === null || seen.has(p)) {
          return { ok: false, error: "invalid subscribe pattern" };
        }
        seen.add(p);
        patterns.push(p);
      }
      return { ok: true, value: { t: "subscribe", session: f.session, patterns } };
    }
    case "publish": {
      const allowed = new Set(["t", "id", "session", "message", "active_within_seconds"]);
      for (const k of Object.keys(f)) if (!allowed.has(k)) return { ok: false, error: `undeclared publish key: ${k}` };
      if (typeof f.id !== "string" || !BUS_PUBLISH_ID_RE.test(f.id)) return { ok: false, error: "invalid publish id" };
      if (f.session !== undefined && (typeof f.session !== "string" || !BUS_SESSION_ID_RE.test(f.session))) {
        return { ok: false, error: "invalid publish session" };
      }
      if (
        f.active_within_seconds !== undefined &&
        (typeof f.active_within_seconds !== "number" ||
          !Number.isInteger(f.active_within_seconds) ||
          f.active_within_seconds < 1 ||
          f.active_within_seconds > BUS_ACTIVE_WITHIN_MAX_SECONDS)
      ) {
        return { ok: false, error: "invalid active_within_seconds" };
      }
      const msg = decodeBusChannelMessage(f.message);
      if (!msg.ok) return msg;
      return {
        ok: true,
        value: {
          t: "publish",
          id: f.id,
          ...(f.session !== undefined ? { session: f.session } : {}),
          message: msg.value,
          ...(f.active_within_seconds !== undefined ? { active_within_seconds: f.active_within_seconds } : {}),
        },
      };
    }
    case "session_attach": {
      const allowed = new Set(["t", "session", "runtime", "agent", "repo", "issue", "lane", "caller_session", "state", "last_active_at"]);
      for (const k of Object.keys(f)) if (!allowed.has(k)) return { ok: false, error: `undeclared session_attach key: ${k}` };
      if (typeof f.session !== "string" || !BUS_SESSION_ID_RE.test(f.session)) return { ok: false, error: "invalid session" };
      if (typeof f.runtime !== "string" || !(BUS_SESSION_RUNTIMES as readonly string[]).includes(f.runtime)) {
        return { ok: false, error: "invalid runtime" };
      }
      if (f.agent !== undefined && (typeof f.agent !== "string" || !BUS_AGENT_NAME_RE.test(f.agent))) {
        return { ok: false, error: "invalid agent" };
      }
      if (f.repo !== undefined && (typeof f.repo !== "string" || !BUS_REPO_RE.test(f.repo))) {
        return { ok: false, error: "invalid repo" };
      }
      if (f.issue !== undefined && (typeof f.issue !== "string" || !BUS_ISSUE_KEY_RE.test(f.issue))) {
        return { ok: false, error: "invalid issue" };
      }
      if (f.lane !== undefined && (typeof f.lane !== "string" || !BUS_LANE_SLUG_RE.test(f.lane))) {
        return { ok: false, error: "invalid lane" };
      }
      if (
        f.caller_session !== undefined &&
        f.caller_session !== null &&
        (typeof f.caller_session !== "string" || !BUS_SESSION_ID_RE.test(f.caller_session))
      ) {
        return { ok: false, error: "invalid caller_session" };
      }
      if (f.state !== undefined && (typeof f.state !== "string" || !(BUS_SESSION_STATES as readonly string[]).includes(f.state))) {
        return { ok: false, error: "invalid state" };
      }
      if (f.last_active_at !== undefined && (typeof f.last_active_at !== "string" || !ISO_UTC_DATETIME.test(f.last_active_at))) {
        return { ok: false, error: "invalid last_active_at" };
      }
      return {
        ok: true,
        value: {
          t: "session_attach",
          session: f.session,
          runtime: f.runtime as BusSessionRuntime,
          ...(f.agent !== undefined ? { agent: f.agent } : {}),
          ...(f.repo !== undefined ? { repo: f.repo } : {}),
          ...(f.issue !== undefined ? { issue: f.issue } : {}),
          ...(f.lane !== undefined ? { lane: f.lane } : {}),
          ...(f.caller_session !== undefined ? { caller_session: f.caller_session } : {}),
          ...(f.state !== undefined ? { state: f.state as BusSessionState } : {}),
          ...(f.last_active_at !== undefined ? { last_active_at: f.last_active_at } : {}),
        },
      };
    }
    default:
      return { ok: false, error: "unknown client frame tag" };
  }
}
