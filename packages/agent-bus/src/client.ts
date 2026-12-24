/**
 * Standalone `bus-wire@3` WebSocket & HTTP client with sleep-proof durable cursor replay.
 *
 * Pure Web Standard TypeScript — zero Node-only imports so it runs in Bun, Node 20+, and workerd.
 *
 * State machine & invariants:
 *  - Closed connection state union: `disconnected` | `connecting` | `connected` | `refused` | `unsubscribed`.
 *  - Replay buffer: while `replaying === true`, concurrent live pushes are stored durably and
 *    buffered until `replayed { more: false }` settles, then drained in strictly ascending `seq` order.
 *  - Monotonic cursor: `ack(seq)` commits to `CursorStore` before sending `{ t: "ack", seq }`;
 *    unacked events remain pending and replay on reconnect.
 *  - Terminal refusals (`401`/`403` from upgrade probe, or close `1000 "unsubscribed"`) stop
 *    reconnects immediately and transition to an explicit terminal state.
 *  - Credentials (`token`) travel only in `Authorization: Bearer` headers, never in URLs or logs.
 */

import {
  type BusChannelMessage,
  type BusSessionRuntime,
  type BusSessionState,
  LEASE_PREFIX,
  refuseSecretPrefixes,
} from "./channel.js";
import {
  type BusEnvelope,
  type SubscriptionRule,
  matchesSubscriptionRules,
  parseSubscriptionRule,
} from "./envelope.js";
import { type CursorStore, MemoryCursorStore, type StoredBusEvent } from "./memory-store.js";
import {
  BUS_CONNECT_PATH,
  BUS_HUB_FRAME_MAX_BYTES,
  BUS_LEASES_PATH,
  BUS_MACHINES_PATH,
  BUS_PUBLISH_PATH,
  type BusClientFrame,
  type BusServerFrame,
  type BusWireV3ErrorCode,
  type ChannelEventFrame,
  type HelloFrame,
  type RosterFrame,
  buildConnectUrl,
  buildProbeUrl,
  decodeBusServerFrame,
} from "./wire.js";

export type ConnectionState = "disconnected" | "connecting" | "connected" | "refused" | "unsubscribed";

export interface HubRefusal {
  readonly status: number;
  readonly code?: string;
  readonly at: string;
}

export interface BusEventDelivery {
  readonly seq: number;
  readonly envelope: BusEnvelope;
  readonly replayed: boolean;
  /** Explicitly mark this event handled locally and advance the hub cursor. */
  ack(): Promise<void>;
}

export interface BusWebSocketLike {
  readonly readyState: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (ev: { readonly data: unknown }) => void): void;
  addEventListener(type: "close", listener: (ev: { readonly code?: number; readonly reason?: string }) => void): void;
  addEventListener(type: "error", listener: (ev: unknown) => void): void;
  ping?: () => void;
  terminate?: () => void;
  /** Node `ws` emits protocol pongs through `on`, not `addEventListener`. */
  on?: (event: string, listener: () => void) => unknown;
}

/** Attach a pong listener the runtime really delivers: `on` (Node `ws`), else `addEventListener` (Bun). */
function listenForPong(sock: BusWebSocketLike, listener: () => void): boolean {
  if (typeof sock.ping !== "function") return false;
  if (typeof sock.on === "function") {
    sock.on("pong", listener);
    return true;
  }
  (sock as unknown as { addEventListener(type: "pong", l: () => void): void }).addEventListener("pong", listener);
  return true;
}

export type WebSocketFactory = (
  wsUrl: string,
  headers: Readonly<Record<string, string>>,
) => Promise<BusWebSocketLike> | BusWebSocketLike;

export interface SubscribeOptions {
  /** Exact subjects, globs (`executor:*`), or negative mutes (`!executor:event:app.noisy`). */
  readonly patterns: readonly string[];
  /** Called for each matching event in strictly ascending `seq` order. */
  readonly onEvent: (delivery: BusEventDelivery) => Promise<void> | void;
  /** When `true`, skip already-stored unhandled backlog events and deliver only new events. */
  readonly fromNow?: boolean;
}

export interface BusSubscriptionHandle {
  readonly patterns: readonly string[];
  unsubscribe(): void;
}

export interface AgentBusClientOptions {
  /** Base Olympus API URL (e.g. `https://api.sibylline.group` or `http://127.0.0.1:8787`). */
  readonly url: string;
  /** Organization member bearer token (`sib_...`) or sandbox lease (`obl_...`). Never logged. */
  readonly token: string;
  /** Stable machine identifier (`[A-Za-z0-9][A-Za-z0-9._:-]{0,63}`). */
  readonly machine: string;
  /** Durable cursor store (defaults to in-memory `MemoryCursorStore`). */
  readonly store?: CursorStore;
  /** Mark this connection ephemeral so the hub does not retain a subscriber row. */
  readonly ephemeral?: boolean;
  /** Custom `fetch` implementation (for tests or runtime overrides). */
  readonly fetchImpl?: typeof fetch;
  /** Custom WebSocket factory (for Node 20 `ws`, custom runtimes, or tests). */
  readonly createWebSocket?: WebSocketFactory;
  /** Reconnect backoff function (default: capped exponential 1s..30s ±20% jitter). */
  readonly backoffMs?: (attempt: number) => number;
  /** Liveness timeout in ms (default: 45,000). Set `0` to disable liveness timer. */
  readonly livenessBoundMs?: number;
  /** Ping interval in ms when the underlying socket supports `ping()` (default: 20,000). */
  readonly pingIntervalMs?: number;
  /** Automatically connect immediately (default: `true` for `connect()`, `false` for `new AgentBusClient`). */
  readonly autoConnect?: boolean;
  /** Clock in ms (default: `Date.now`). */
  readonly now?: () => number;
  /** Lifecycle callbacks. */
  readonly onStateChange?: (state: ConnectionState) => void;
  readonly onHello?: (hello: HelloFrame) => void;
  readonly onRefused?: (refusal: HubRefusal) => void;
  readonly onGap?: (gap: { readonly after: number; readonly floor: number }) => void;
  readonly onChannelEvent?: (frame: ChannelEventFrame) => void;
  readonly onRoster?: (frame: RosterFrame) => void;
  readonly onFrameError?: (error: { readonly reason: string; readonly code?: BusWireV3ErrorCode; readonly ref?: string }) => void;
}

export const BACKOFF_BASE_MS = 1_000;
export const BACKOFF_CAP_MS = 30_000;
export const DEFAULT_LIVENESS_BOUND_MS = 45_000;
export const DEFAULT_PING_INTERVAL_MS = 20_000;
const TERMINAL_REFUSALS = new Set([401, 403]);
const PROBLEM_CODE_RE = /^[a-z0-9_.-]{1,64}$/i;
const PROBLEM_BODY_MAX_CHARS = 65_536;
const UTF8 = new TextEncoder();

export function defaultBackoffMs(attempt: number, random: () => number = Math.random): number {
  const base = Math.min(BACKOFF_CAP_MS, BACKOFF_BASE_MS * 2 ** Math.max(0, attempt));
  return Math.min(BACKOFF_CAP_MS, Math.round(base * (0.8 + 0.4 * random())));
}

function parseProblemCode(body: string): string | undefined {
  if (body.length === 0 || body.length > PROBLEM_BODY_MAX_CHARS) return undefined;
  try {
    const parsed: unknown = JSON.parse(body);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return undefined;
    const code = (parsed as { readonly code?: unknown }).code;
    if (typeof code !== "string" || !PROBLEM_CODE_RE.test(code)) return undefined;
    return refuseSecretPrefixes(code).ok ? code : undefined;
  } catch {
    return undefined;
  }
}

async function openDefaultWebSocket(
  wsUrl: string,
  headers: Readonly<Record<string, string>>,
  fetchImpl: typeof fetch,
): Promise<BusWebSocketLike> {
  // Bun's WebSocket constructor natively accepts `{ headers }` and an explicit `proxy`.
  if (typeof (globalThis as { Bun?: unknown }).Bun !== "undefined") {
    const Ctor = WebSocket as unknown as new (
      url: string,
      opts: { readonly headers: Readonly<Record<string, string>>; readonly proxy?: string },
    ) => BusWebSocketLike;
    const env = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env;
    const proxy = /^wss:/i.test(wsUrl) ? (env?.https_proxy ?? env?.HTTPS_PROXY) : undefined;
    return new Ctor(wsUrl, proxy ? { headers, proxy } : { headers });
  }

  // Cloudflare Workers (`workerd`) accepts outbound WebSocket upgrades via `fetch` with `Upgrade: websocket`.
  const isWorkers =
    typeof navigator !== "undefined" &&
    typeof navigator.userAgent === "string" &&
    navigator.userAgent.toLowerCase().includes("cloudflare-workers");
  if (isWorkers) {
    const httpUrl = wsUrl.replace(/^wss:/i, "https:").replace(/^ws:/i, "http:");
    const resp = (await fetchImpl(httpUrl, {
      headers: { ...headers, upgrade: "websocket" },
    })) as Response & { readonly webSocket?: BusWebSocketLike & { accept(): void } };
    if (!resp.webSocket) {
      throw new Error(`WebSocket upgrade failed with HTTP ${resp.status}`);
    }
    resp.webSocket.accept();
    return resp.webSocket;
  }

  // Node 22+ / WHATWG WebSocket fallback (tries `{ headers }` option first when supported).
  if (typeof WebSocket !== "undefined") {
    const Ctor = WebSocket as unknown as new (
      url: string,
      opts?: { readonly headers: Readonly<Record<string, string>> },
    ) => BusWebSocketLike;
    try {
      return new Ctor(wsUrl, { headers });
    } catch {
      throw new Error(
        "This runtime's global WebSocket constructor does not accept Authorization upgrade headers. Pass `createWebSocket` (for example using `ws` or `undici`) in AgentBusClientOptions.",
      );
    }
  }

  throw new Error("No WebSocket implementation found in globalThis; pass `createWebSocket` in AgentBusClientOptions.");
}

interface ActiveSubscription {
  readonly id: number;
  readonly rawPatterns: readonly string[];
  readonly rules: readonly SubscriptionRule[];
  readonly onEvent: (delivery: BusEventDelivery) => Promise<void> | void;
  readonly deliveredSeqs: Set<number>;
}

/**
 * Sleep-proof Olympus Bus client implementing `bus-wire@3` with durable local cursor replay.
 */
export class AgentBusClient {
  readonly store: CursorStore;
  private readonly options: AgentBusClientOptions;
  private readonly fetchImpl: typeof fetch;
  private readonly now: () => number;
  private readonly backoffFn: (attempt: number) => number;
  private readonly livenessBoundMs: number;
  private readonly pingIntervalMs: number;

  private connectionState: ConnectionState = "disconnected";
  private lastRefusal: HubRefusal | null = null;
  private socket: BusWebSocketLike | null = null;
  private socketGen = 0;
  private stopped = false;
  private attempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private livenessTimer: ReturnType<typeof setInterval> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private probeAbort: AbortController | null = null;
  private lastFrameAt = 0;

  private replaying = false;
  private replaySeqs = new Set<number>();
  private deliveryQueue: Promise<void> = Promise.resolve();
  private connectWaiters: { resolve: () => void; reject: (err: Error) => void }[] = [];
  private replayWaiters: { resolve: (through: number) => void; reject: (err: Error) => void }[] = [];

  private nextSubId = 1;
  private readonly subs = new Map<number, ActiveSubscription>();
  private lastHello: HelloFrame | null = null;

  constructor(options: AgentBusClientOptions) {
    // Validate machine eagerly via URL builder.
    buildConnectUrl(options.url, options.machine, options.ephemeral ? { ephemeral: true } : {});
    this.options = options;
    this.store = options.store ?? new MemoryCursorStore();
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.now = options.now ?? (() => Date.now());
    this.backoffFn = options.backoffMs ?? ((n) => defaultBackoffMs(n));
    this.livenessBoundMs = options.livenessBoundMs ?? DEFAULT_LIVENESS_BOUND_MS;
    this.pingIntervalMs = options.pingIntervalMs ?? DEFAULT_PING_INTERVAL_MS;
  }

  state(): ConnectionState {
    return this.connectionState;
  }

  refusal(): HubRefusal | null {
    return this.lastRefusal;
  }

  hello(): HelloFrame | null {
    return this.lastHello;
  }

  private setState(next: ConnectionState): void {
    if (this.connectionState === next) return;
    this.connectionState = next;
    this.options.onStateChange?.(next);
  }

  private isLeaseToken(): boolean {
    return this.options.token.startsWith(LEASE_PREFIX);
  }

  /**
   * Start connecting and resolve once the session is ready: on WebSocket `open` for `obl_`
   * channel leases (which receive no `hello` frame), or once the first `hello` frame and
   * initial replay settle for member tokens. Rejects on terminal refusal or disconnect.
   */
  connect(): Promise<void> {
    this.stopped = false;
    if (this.connectionState === "connected" && (this.isLeaseToken() || this.lastHello !== null)) {
      return Promise.resolve();
    }
    if (this.connectionState === "refused") {
      return Promise.reject(new Error(`Bus connection refused (HTTP ${this.lastRefusal?.status ?? 401})`));
    }
    if (this.connectionState === "unsubscribed") {
      return Promise.reject(new Error("Bus machine was unsubscribed by the hub"));
    }
    const promise = new Promise<void>((resolve, reject) => {
      this.connectWaiters.push({ resolve, reject });
    });
    if (this.socket === null && this.reconnectTimer === null) {
      void this.openSocket();
    }
    return promise;
  }

  /** Gracefully close the live socket (`1000`), await close handshake (up to 1s), and cancel all timers. */
  async disconnect(): Promise<void> {
    this.stopped = true;
    this.clearTimers();
    this.probeAbort?.abort();
    this.probeAbort = null;
    const sock = this.socket;
    this.socket = null;
    this.socketGen++;
    this.replaying = false;
    this.setState("disconnected");
    this.rejectWaiters(new Error("AgentBusClient disconnected"));
    if (sock && sock.readyState <= 1) {
      await new Promise<void>((resolve) => {
        let done = false;
        const finish = () => {
          if (done) return;
          done = true;
          clearTimeout(timer);
          resolve();
        };
        const timer = setTimeout(finish, 1_000);
        try {
          sock.addEventListener("close", finish);
          sock.close(1000, "client_disconnect");
        } catch {
          finish();
        }
      });
    }
    await this.deliveryQueue.catch(() => {});
  }

  /**
   * Register a local event subscriber with subject patterns (`executor:*`, `!executor:event:noisy.ping`).
   * Unhandled matching events already in `CursorStore` are delivered in strictly ascending `seq` order
   * unless `fromNow: true`.
   */
  subscribe(opts: SubscribeOptions): BusSubscriptionHandle {
    if (opts.patterns.length === 0) {
      throw new Error("subscribe() requires at least one subject or glob pattern");
    }
    const rules: SubscriptionRule[] = [];
    for (const raw of opts.patterns) {
      const parsed = parseSubscriptionRule(raw);
      if (parsed === null) throw new Error(`Invalid bus subscription pattern: ${raw}`);
      rules.push(parsed);
    }
    const sub: ActiveSubscription = {
      id: this.nextSubId++,
      rawPatterns: [...opts.patterns],
      rules,
      onEvent: opts.onEvent,
      deliveredSeqs: new Set<number>(),
    };
    this.subs.set(sub.id, sub);

    if (!opts.fromNow && !this.replaying) {
      this.enqueueDelivery(() => this.drainPendingToSubscribers([sub], true));
    } else if (opts.fromNow) {
      this.enqueueDelivery(async () => {
        const existing = await this.store.listPending(10_000);
        for (const ev of existing) {
          if (matchesSubscriptionRules(sub.rules, ev.envelope.subjects)) {
            sub.deliveredSeqs.add(ev.seq);
          }
        }
      });
    }

    return {
      patterns: sub.rawPatterns,
      unsubscribe: () => {
        this.subs.delete(sub.id);
      },
    };
  }

  /**
   * Explicitly mark `seq` handled in the durable `CursorStore` and send `{ t: "ack", seq }` to the hub.
   * Safe to call offline: local store records the ack immediately and catches the hub up on next `hello`.
   */
  async ack(seq: number): Promise<void> {
    if (!Number.isSafeInteger(seq) || seq < 1) {
      throw new RangeError(`ack(seq) requires a positive safe integer; got ${seq}`);
    }
    await this.store.markHandled(seq);
    this.send({ t: "ack", seq });
  }

  /** Request a replay starting strictly after `after` (default: durable `highestStoredSeq`) and await completion. */
  async replay(after?: number): Promise<number> {
    const startAfter = after ?? (await this.store.getHighestStoredSeq());
    if (!Number.isSafeInteger(startAfter) || startAfter < 0) {
      throw new RangeError(`replay(after) requires a non-negative integer; got ${startAfter}`);
    }
    const promise = new Promise<number>((resolve, reject) => {
      this.replayWaiters.push({ resolve, reject });
    });
    this.replaying = true;
    const sent = this.send({ t: "replay", after: startAfter });
    if (!sent) {
      this.replaying = false;
      const err = new Error("Cannot send replay frame while disconnected");
      this.rejectReplayWaiters(err);
    }
    return promise;
  }

  /** Send a raw `bus-wire@3` client frame on the open WebSocket; returns `false` if no socket is open. */
  send(frame: BusClientFrame): boolean {
    if (!this.socket || this.socket.readyState !== 1) return false;
    try {
      this.socket.send(JSON.stringify(frame));
      return true;
    } catch {
      return false;
    }
  }

  attachSession(frame: Omit<Extract<BusClientFrame, { readonly t: "session_attach" }>, "t">): boolean {
    return this.send({ t: "session_attach", ...frame });
  }

  detachSession(session: string): boolean {
    return this.send({ t: "session_detach", session });
  }

  subscribeChannel(session: string, patterns: readonly string[]): boolean {
    return this.send({ t: "subscribe", session, patterns });
  }

  publishChannel(frame: {
    readonly id: string;
    readonly session?: string;
    readonly message: BusChannelMessage;
    readonly active_within_seconds?: number;
  }): boolean {
    const verdict = refuseSecretPrefixes(frame.message.body);
    if (!verdict.ok) {
      throw new Error(`Refused channel publish: secret prefix "${verdict.prefix}" detected in message body`);
    }
    return this.send({ t: "publish", ...frame });
  }

  channelAck(session: string, cSeq: number): boolean {
    return this.send({ t: "channel_ack", session, c_seq: cSeq });
  }

  /** Publish a channel notice over HTTPS (`POST /v1/bus/publish`), enforcing secret-prefix hygiene first. */
  async publishChannelHttp(payload: {
    readonly id: string;
    readonly message: BusChannelMessage;
    readonly active_within_seconds?: number;
  }): Promise<{ readonly status: number; readonly body: unknown }> {
    const verdict = refuseSecretPrefixes(payload.message.body);
    if (!verdict.ok) {
      throw new Error(`Refused channel publish: secret prefix "${verdict.prefix}" detected in message body`);
    }
    return this.authedJson("POST", BUS_PUBLISH_PATH, payload);
  }

  /** Mint a scoped `obl_` sandbox lease (`POST /v1/bus/leases`). */
  async issueLease(payload: {
    readonly patterns: readonly string[];
    readonly ttl_seconds?: number;
    readonly label?: string;
  }): Promise<{ readonly status: number; readonly body: unknown }> {
    return this.authedJson("POST", BUS_LEASES_PATH, payload);
  }

  /** Revoke an active sandbox lease (`DELETE /v1/bus/leases/:id`). */
  async revokeLease(leaseId: string): Promise<{ readonly status: number; readonly body: unknown }> {
    return this.authedJson("DELETE", `${BUS_LEASES_PATH}/${encodeURIComponent(leaseId)}`);
  }

  /** List registered machines on the organization's bus (`GET /v1/bus/machines`). */
  async listMachines(): Promise<{ readonly status: number; readonly body: unknown }> {
    return this.authedJson("GET", BUS_MACHINES_PATH);
  }

  private async authedJson(
    method: "GET" | "POST" | "DELETE",
    path: string,
    body?: unknown,
  ): Promise<{ readonly status: number; readonly body: unknown }> {
    const base = this.options.url.replace(/\/+$/, "");
    const headers: Record<string, string> = {
      authorization: `Bearer ${this.options.token}`,
      accept: "application/json",
    };
    if (body !== undefined) headers["content-type"] = "application/json";
    const resp = await this.fetchImpl(`${base}${path}`, {
      method,
      headers,
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    const text = await resp.text();
    let parsed: unknown = null;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text) as unknown;
      } catch {
        parsed = text;
      }
    }
    return { status: resp.status, body: parsed };
  }

  private clearTimers(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.livenessTimer !== null) {
      clearInterval(this.livenessTimer);
      this.livenessTimer = null;
    }
    if (this.pingTimer !== null) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  private resolveConnectWaiters(): void {
    const waiters = this.connectWaiters;
    this.connectWaiters = [];
    for (const w of waiters) w.resolve();
  }

  private rejectWaiters(err: Error): void {
    const cw = this.connectWaiters;
    this.connectWaiters = [];
    for (const w of cw) w.reject(err);
    this.rejectReplayWaiters(err);
  }

  private resolveReplayWaiters(through: number): void {
    const waiters = this.replayWaiters;
    this.replayWaiters = [];
    for (const w of waiters) w.resolve(through);
  }

  private rejectReplayWaiters(err: Error): void {
    const waiters = this.replayWaiters;
    this.replayWaiters = [];
    for (const w of waiters) w.reject(err);
  }

  private enqueueDelivery(task: () => Promise<void>): void {
    this.deliveryQueue = this.deliveryQueue.then(task).catch((err) => {
      this.options.onFrameError?.({ reason: err instanceof Error ? err.message : String(err) });
    });
  }

  private async openSocket(): Promise<void> {
    if (this.stopped) return;
    this.setState("connecting");
    const gen = ++this.socketGen;
    const wsUrl = buildConnectUrl(this.options.url, this.options.machine, this.options.ephemeral ? { ephemeral: true } : {});
    const headers = { authorization: `Bearer ${this.options.token}` };

    let sock: BusWebSocketLike;
    try {
      sock = this.options.createWebSocket
        ? await this.options.createWebSocket(wsUrl, headers)
        : await openDefaultWebSocket(wsUrl, headers, this.fetchImpl);
    } catch (err) {
      if (this.stopped || gen !== this.socketGen) return;
      await this.handlePreOpenFailure(gen, err);
      return;
    }

    if (this.stopped || gen !== this.socketGen) {
      try {
        sock.close(1000, "superseded");
      } catch {
        // ignore
      }
      return;
    }

    this.socket = sock;
    let opened = false;

    const markOpen = () => {
      if (this.stopped || gen !== this.socketGen || opened) return;
      opened = true;
      this.attempt = 0;
      this.lastFrameAt = this.now();
      this.setState("connected");
      this.startLivenessTimers(sock, gen, pongObservable);
      if (this.isLeaseToken()) {
        this.resolveConnectWaiters();
      }
    };

    sock.addEventListener("open", markOpen);
    sock.addEventListener("message", (ev) => {
      if (this.stopped || gen !== this.socketGen) return;
      if (!opened) markOpen();
      this.lastFrameAt = this.now();
      this.handleRawMessage(ev.data);
    });
    // A pong proves the peer is alive even when no event frame arrives.
    const pongObservable = listenForPong(sock, () => {
      if (this.stopped || gen !== this.socketGen) return;
      this.lastFrameAt = this.now();
    });
    sock.addEventListener("error", () => {
      // Close event handles reconnect / refusal probe.
    });
    sock.addEventListener("close", (ev) => {
      if (this.stopped || gen !== this.socketGen) return;
      this.clearTimers();
      this.socket = null;
      this.replaying = false;

      if (ev.code === 1000 && ev.reason === "unsubscribed") {
        this.setState("unsubscribed");
        this.rejectWaiters(new Error("Bus machine was unsubscribed by the hub"));
        return;
      }

      if (!opened) {
        void this.handlePreOpenFailure(gen, new Error(`WebSocket closed before open (code ${ev.code ?? 0})`));
        return;
      }

      this.scheduleReconnect();
    });

    // Cloudflare Workers `webSocket.accept()` sockets are already OPEN immediately.
    if (sock.readyState === 1) markOpen();
  }

  private startLivenessTimers(sock: BusWebSocketLike, gen: number, pongObservable: boolean): void {
    if (this.pingIntervalMs > 0 && typeof sock.ping === "function") {
      this.pingTimer = setInterval(() => {
        if (this.stopped || gen !== this.socketGen || sock.readyState !== 1) return;
        try {
          sock.ping?.();
        } catch {
          // ignore
        }
      }, this.pingIntervalMs);
    }
    // Without a pong signal (workerd, browsers) a quiet socket is indistinguishable from a dead one,
    // so the bound is only enforced where pings are sent and pongs are observable.
    if (this.livenessBoundMs > 0 && this.pingIntervalMs > 0 && typeof sock.ping === "function") {
      this.livenessTimer = setInterval(() => {
        if (this.stopped || gen !== this.socketGen) return;
        if (this.now() - this.lastFrameAt > this.livenessBoundMs) {
          this.clearTimers();
          this.socket = null;
          this.socketGen++;
          this.replaying = false;
          try {
            if (typeof sock.terminate === "function") sock.terminate();
            else sock.close(1011, "liveness_timeout");
          } catch {
            // ignore
          }
          this.scheduleReconnect();
        }
      }, Math.max(250, Math.min(5_000, Math.floor(this.livenessBoundMs / 3))));
    }
  }

  private async handlePreOpenFailure(gen: number, _err: unknown): Promise<void> {
    if (this.stopped || gen !== this.socketGen) return;
    const refusal = await this.probeRefusal();
    if (this.stopped || gen !== this.socketGen) return;
    if (refusal !== null && TERMINAL_REFUSALS.has(refusal.status)) {
      this.lastRefusal = refusal;
      this.setState("refused");
      this.options.onRefused?.(refusal);
      this.rejectWaiters(
        new Error(`Bus connection refused (HTTP ${refusal.status}${refusal.code ? ` ${refusal.code}` : ""})`),
      );
      return;
    }
    this.scheduleReconnect();
  }

  private async probeRefusal(): Promise<HubRefusal | null> {
    this.probeAbort?.abort();
    const ctrl = new AbortController();
    this.probeAbort = ctrl;
    const timer = setTimeout(() => ctrl.abort(), 5_000);
    try {
      const resp = await this.fetchImpl(buildProbeUrl(this.options.url, this.options.machine), {
        method: "GET",
        headers: {
          authorization: `Bearer ${this.options.token}`,
          upgrade: "websocket",
          connection: "Upgrade",
        },
        redirect: "manual",
        signal: ctrl.signal,
      });
      if (resp.status < 400) return null;
      const body = (await resp.text()).slice(0, 4096);
      const code = parseProblemCode(body);
      return {
        status: resp.status,
        ...(code !== undefined ? { code } : {}),
        at: new Date(this.now()).toISOString(),
      };
    } catch {
      return null;
    } finally {
      clearTimeout(timer);
      if (this.probeAbort === ctrl) this.probeAbort = null;
    }
  }

  private scheduleReconnect(): void {
    if (this.stopped || this.connectionState === "refused" || this.connectionState === "unsubscribed") return;
    this.setState("connecting");
    const delay = this.backoffFn(this.attempt++);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.openSocket();
    }, delay);
  }

  private handleRawMessage(data: unknown): void {
    if (typeof data !== "string") {
      this.options.onFrameError?.({ reason: "binary" });
      return;
    }
    if (data.length > BUS_HUB_FRAME_MAX_BYTES || UTF8.encode(data).byteLength > BUS_HUB_FRAME_MAX_BYTES) {
      this.options.onFrameError?.({ reason: "oversize" });
      return;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(data) as unknown;
    } catch {
      this.options.onFrameError?.({ reason: "not_json" });
      return;
    }
    const decoded = decodeBusServerFrame(parsed);
    if (!decoded.ok) {
      this.options.onFrameError?.({ reason: decoded.error });
      return;
    }
    this.enqueueDelivery(() => this.handleServerFrame(decoded.value));
  }

  private async handleServerFrame(frame: BusServerFrame): Promise<void> {
    switch (frame.t) {
      case "hello": {
        this.lastHello = frame;
        this.options.onHello?.(frame);
        const localHighestStored = await this.store.getHighestStoredSeq();
        const localHighestHandled = await this.store.getHighestHandledSeq();
        const localHubCursor = await this.store.getHubCursor();

        if (frame.cursor > localHubCursor) {
          await this.store.setHubCursor(frame.cursor);
        }

        // Catch the hub up for events handled locally before an earlier disconnect.
        if (localHighestHandled > frame.cursor && localHighestHandled <= frame.seq_head) {
          this.send({ t: "ack", seq: localHighestHandled });
        }

        const replayAfter = Math.max(localHighestStored, frame.cursor);
        if (frame.floor > 0 && frame.floor > replayAfter + 1) {
          this.options.onGap?.({ after: replayAfter, floor: frame.floor });
        }

        if (frame.seq_head > replayAfter) {
          this.replaying = true;
          this.replaySeqs.clear();
          this.send({ t: "replay", after: replayAfter });
        } else {
          this.replaying = false;
          // Drain any locally stored unhandled events from before reconnect/sleep.
          await this.drainPendingToSubscribers([...this.subs.values()], true);
          this.resolveConnectWaiters();
        }
        return;
      }

      case "event": {
        const stored = await this.store.putEvent(frame.seq, frame.envelope, new Date(this.now()).toISOString());
        if (this.replaying) {
          this.replaySeqs.add(frame.seq);
          return;
        }
        if (stored || !(await this.store.isHandled(frame.seq))) {
          await this.drainPendingToSubscribers([...this.subs.values()], false);
        }
        return;
      }

      case "replayed": {
        if (frame.more) {
          this.send({ t: "replay", after: frame.through });
          return;
        }
        this.replaying = false;
        const replayedSet = new Set(this.replaySeqs);
        this.replaySeqs.clear();
        await this.drainPendingToSubscribers([...this.subs.values()], replayedSet);
        this.resolveReplayWaiters(frame.through);
        this.resolveConnectWaiters();
        return;
      }

      case "acked": {
        await this.store.setHubCursor(frame.cursor);
        return;
      }

      case "channel_event": {
        this.options.onChannelEvent?.(frame);
        return;
      }

      case "roster": {
        this.options.onRoster?.(frame);
        return;
      }

      case "error": {
        this.options.onFrameError?.({
          reason: `server_error:${frame.code}`,
          code: frame.code,
          ...(frame.ref !== undefined ? { ref: frame.ref } : {}),
        });
        return;
      }
    }
  }

  private async drainPendingToSubscribers(
    targets: readonly ActiveSubscription[],
    replayedFlag: boolean | ReadonlySet<number>,
  ): Promise<void> {
    if (targets.length === 0) return;
    const pending: readonly StoredBusEvent[] = await this.store.listPending(10_000);
    for (const ev of pending) {
      if (this.stopped) return;
      if (await this.store.isHandled(ev.seq)) continue;
      const isReplayed = typeof replayedFlag === "boolean" ? replayedFlag : replayedFlag.has(ev.seq);
      for (const sub of targets) {
        if (!this.subs.has(sub.id)) continue;
        if (sub.deliveredSeqs.has(ev.seq)) continue;
        if (!matchesSubscriptionRules(sub.rules, ev.envelope.subjects)) continue;
        sub.deliveredSeqs.add(ev.seq);
        const delivery: BusEventDelivery = {
          seq: ev.seq,
          envelope: ev.envelope,
          replayed: isReplayed,
          ack: () => this.ack(ev.seq),
        };
        try {
          await sub.onEvent(delivery);
        } catch (err) {
          // Handler failed before ack: allow redelivery on next reconnect/replay and report error.
          sub.deliveredSeqs.delete(ev.seq);
          this.options.onFrameError?.({
            reason: `subscriber_error:${err instanceof Error ? err.message : String(err)}`,
          });
        }
      }
    }
  }
}

/**
 * Convenience constructor that creates an `AgentBusClient` and initiates connection
 * (unless `autoConnect: false`).
 */
export function connect(options: AgentBusClientOptions): AgentBusClient {
  const client = new AgentBusClient(options);
  if (options.autoConnect !== false) {
    void client.connect().catch(() => {
      // Callers can observe refusal via `onRefused` or `await client.connect()`.
    });
  }
  return client;
}

export { BUS_CONNECT_PATH };
export type { BusSessionRuntime, BusSessionState };
