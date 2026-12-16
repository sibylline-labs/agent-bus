/**
 * Single-tenant Agent Bus: signed webhooks in, `bus-wire@3` WebSocket wakes out.
 *
 *   POST /v1/webhooks/executor        Standard Webhooks signature (EXECUTOR_WEBHOOK_SECRET)
 *   GET  /v1/bus/connect?machine=<id> WebSocket upgrade, bearer token (AGENT_BUS_TOKEN)
 *
 * The Worker authenticates every request before it reaches the Durable Object, so an
 * unauthenticated caller can neither wake the object nor write to it.
 */

import { DurableObject } from "cloudflare:workers";
import {
  BUS_CHANNEL_FRAME_MAX_BYTES,
  BUS_CONNECT_PATH,
  BUS_EPHEMERAL_QUERY,
  BUS_MACHINE_ID_RE,
  BUS_MACHINE_QUERY,
  BUS_REPLAY_PAGE,
  type BusEnvelope,
  type BusServerFrame,
  STANDARD_WEBHOOK_MAX_BODY_BYTES,
  decodeBusClientFrame,
  parseExecutorWebhookDelivery,
  verifyStandardWebhook,
} from "@sibylline-labs/agent-bus/core";

const WEBHOOK_PATH = "/v1/webhooks/executor";
const TOKEN_MIN_LENGTH = 32;
const RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

export interface Env {
  readonly BUS: DurableObjectNamespace<AgentBus>;
  readonly AGENT_BUS_TOKEN: string;
  /** One `whsec_` secret, or several separated by commas while you rotate. */
  readonly EXECUTOR_WEBHOOK_SECRET: string;
}

/** Problem details with the `code` that `AgentBusClient` reports on a refusal. */
function problem(status: number, code: string, headers: Record<string, string> = {}): Response {
  return Response.json({ title: code, status, code }, { status, headers: { ...headers, "content-type": "application/problem+json" } });
}

/** Compare digests, not the strings, so neither content nor length shows in the timing. */
async function constantTimeEqual(a: string, b: string): Promise<boolean> {
  const digest = async (s: string) => new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(s)));
  const [x, y] = await Promise.all([digest(a), digest(b)]);
  let diff = 0;
  for (let i = 0; i < x.length; i++) diff |= x[i]! ^ y[i]!;
  return diff === 0;
}

/** Null when the request carries the bus token; otherwise the refusal to return. */
async function refuseBearer(request: Request, expected: string | undefined): Promise<Response | null> {
  if (!expected || expected.length < TOKEN_MIN_LENGTH) return problem(503, "token_not_configured");
  const presented = /^Bearer (\S+)$/i.exec(request.headers.get("authorization") ?? "")?.[1];
  if (presented !== undefined && (await constantTimeEqual(presented, expected))) return null;
  return problem(401, "invalid_token", { "www-authenticate": "Bearer" });
}

/** Read at most `max` bytes; null when the body is longer. The sender is not yet authenticated here. */
async function readCapped(request: Request, max: number): Promise<Uint8Array | null> {
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const chunk of request.body ?? []) {
    size += chunk.byteLength;
    if (size > max) return null;
    chunks.push(chunk);
  }
  const body = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

async function ingest(request: Request, env: Env): Promise<Response> {
  const body = await readCapped(request, STANDARD_WEBHOOK_MAX_BODY_BYTES);
  if (body === null) return problem(413, "body_too_large");

  const secrets = (env.EXECUTOR_WEBHOOK_SECRET ?? "").split(",").map((s) => s.trim());
  const verified = await verifyStandardWebhook(secrets, request.headers, body);
  if (!verified.ok) return verified.reason === "no_secret" ? problem(503, "webhook_secret_not_configured") : problem(401, verified.reason);

  const delivery = await parseExecutorWebhookDelivery(body, {
    webhookId: verified.headers.id,
    subscriptionId: verified.headers.subscriptionId,
  });
  if (delivery.kind === "challenge") return Response.json({ challenge: delivery.challenge });
  if (delivery.kind === "drop") return Response.json({ dropped: delivery.reason }, { status: 202 });
  return Response.json(await env.BUS.getByName("bus").append(delivery.envelope), { status: 202 });
}

async function connect(request: Request, url: URL, env: Env): Promise<Response> {
  const refusal = await refuseBearer(request, env.AGENT_BUS_TOKEN);
  if (refusal !== null) return refusal;
  if (!BUS_MACHINE_ID_RE.test(url.searchParams.get(BUS_MACHINE_QUERY) ?? "")) return problem(400, "invalid_machine");
  if (request.headers.get("upgrade")?.toLowerCase() !== "websocket") return problem(426, "upgrade_required");
  return env.BUS.getByName("bus").fetch(request);
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === WEBHOOK_PATH) {
      return request.method === "POST" ? ingest(request, env) : problem(405, "method_not_allowed", { allow: "POST" });
    }
    if (url.pathname === BUS_CONNECT_PATH) {
      return request.method === "GET" ? connect(request, url, env) : problem(405, "method_not_allowed", { allow: "GET" });
    }
    return problem(404, "not_found");
  },
} satisfies ExportedHandler<Env>;

/** Survives hibernation with its socket. */
interface SocketState {
  readonly machine: string;
  /** A one-shot reader: no cursor is stored for it. */
  readonly ephemeral: boolean;
  /** Mid-way through a multi-page replay, so live events wait for a later page. */
  readonly paging: boolean;
}

const send = (ws: WebSocket, frame: BusServerFrame): void => ws.send(JSON.stringify(frame));

/** The ordered event log, one cursor per machine, and the hibernating sockets that follow it. */
export class AgentBus extends DurableObject<Env> {
  private readonly sql = this.ctx.storage.sql;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        delivery_id TEXT NOT NULL UNIQUE,
        envelope TEXT NOT NULL,
        received_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS machines (id TEXT PRIMARY KEY, cursor INTEGER NOT NULL);
    `);
  }

  /** Store one event and push it to the connected machines. A redelivery returns its first `seq`. */
  append(envelope: BusEnvelope): { readonly seq: number; readonly duplicate: boolean } {
    const known = this.sql.exec<{ seq: number }>("SELECT seq FROM events WHERE delivery_id = ?", envelope.delivery_id).toArray()[0];
    if (known !== undefined) return { seq: known.seq, duplicate: true };

    const now = Date.now();
    const { seq } = this.sql
      .exec<{ seq: number }>(
        "INSERT INTO events (delivery_id, envelope, received_at) VALUES (?, ?, ?) RETURNING seq",
        envelope.delivery_id,
        JSON.stringify(envelope),
        now,
      )
      .one();
    this.sql.exec("DELETE FROM events WHERE received_at < ?", now - RETENTION_MS);

    for (const ws of this.ctx.getWebSockets()) {
      if ((ws.deserializeAttachment() as SocketState).paging) continue;
      try {
        send(ws, { t: "event", seq, envelope });
      } catch {
        // The socket is closing. Its machine replays this event on the next connect.
      }
    }
    return { seq, duplicate: false };
  }

  override fetch(request: Request): Response {
    const { searchParams } = new URL(request.url);
    const machine = searchParams.get(BUS_MACHINE_QUERY)!;
    const ephemeral = searchParams.get(BUS_EPHEMERAL_QUERY) === "1";
    const { head, floor } = this.position();

    let cursor = head;
    if (!ephemeral) {
      // A machine's first connect starts at the head; later connects resume from its last ack.
      this.sql.exec("INSERT INTO machines (id, cursor) VALUES (?, ?) ON CONFLICT (id) DO NOTHING", machine, head);
      cursor = this.sql.exec<{ cursor: number }>("SELECT cursor FROM machines WHERE id = ?", machine).one().cursor;
      for (const old of this.ctx.getWebSockets(machine)) old.close(1000, "replaced");
    }

    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.acceptWebSocket(server, ephemeral ? [] : [machine]);
    server.serializeAttachment({ machine, ephemeral, paging: false } satisfies SocketState);
    send(server, { t: "hello", seq_head: head, cursor, floor });
    return new Response(null, { status: 101, webSocket: client });
  }

  override webSocketMessage(ws: WebSocket, data: string | ArrayBuffer): void {
    const frame = typeof data === "string" && data.length <= BUS_CHANNEL_FRAME_MAX_BYTES ? decodeBusClientFrame(parseJson(data)) : null;
    if (frame === null || !frame.ok) return send(ws, { t: "error", code: "bad_frame" });
    if (frame.value.t === "replay") return this.replay(ws, frame.value.after);
    if (frame.value.t === "ack") return this.ack(ws, frame.value.seq);
    // Agent-to-agent channel frames are not part of this template.
    send(ws, { t: "error", code: "feature_disabled" });
  }

  override webSocketClose(ws: WebSocket, code: number, reason: string): void {
    try {
      ws.close(code, reason); // Completes the close handshake.
    } catch {
      // 1005 and 1006 report a connection that is already gone, and cannot be sent.
    }
  }

  private position(): { readonly head: number; readonly floor: number } {
    return this.sql
      .exec<{ head: number; floor: number }>("SELECT COALESCE(MAX(seq), 0) AS head, COALESCE(MIN(seq), 0) AS floor FROM events")
      .one();
  }

  private replay(ws: WebSocket, after: number): void {
    const { head, floor } = this.position();
    const page = this.sql
      .exec<{ seq: number; envelope: string }>(
        "SELECT seq, envelope FROM events WHERE seq > ? ORDER BY seq LIMIT ?",
        after,
        BUS_REPLAY_PAGE,
      )
      .toArray();
    for (const row of page) send(ws, { t: "event", seq: row.seq, envelope: JSON.parse(row.envelope) as BusEnvelope });
    const through = page.at(-1)?.seq ?? after;
    const more = through < head;
    ws.serializeAttachment({ ...(ws.deserializeAttachment() as SocketState), paging: more } satisfies SocketState);
    send(ws, { t: "replayed", through, floor, more });
  }

  private ack(ws: WebSocket, seq: number): void {
    const { machine, ephemeral } = ws.deserializeAttachment() as SocketState;
    if (ephemeral) return;
    if (seq > this.position().head) return send(ws, { t: "error", code: "ack_beyond_head" });
    const { cursor } = this.sql
      .exec<{ cursor: number }>("UPDATE machines SET cursor = MAX(cursor, ?) WHERE id = ? RETURNING cursor", seq, machine)
      .one();
    send(ws, { t: "acked", cursor });
  }
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return undefined;
  }
}
