/**
 * Executor `2026-07-28` MCP Events JSON-RPC client and proactive 7-day subscription renewer.
 *
 * Pure Web Standard TypeScript (`fetch` + WebCrypto) — runs in Bun, Node 20+, and workerd.
 * Spec reference: https://executor.sh/docs/mcp/events (protocol version `2026-07-28`).
 */

export const MCP_EVENTS_PROTOCOL_VERSION = "2026-07-28" as const;

/** Default hosted Executor Cloud MCP endpoint. */
export const DEFAULT_EXECUTOR_MCP_URL = "https://mcp.executor.sh/mcp" as const;

/** Executor Cloud caps webhook subscriptions at 7 days (604,800 seconds / 604,800,000 ms). */
export const EXECUTOR_SUBSCRIPTION_MAX_TTL_SECONDS = 7 * 24 * 60 * 60;
export const EXECUTOR_SUBSCRIPTION_MAX_TTL_MS = EXECUTOR_SUBSCRIPTION_MAX_TTL_SECONDS * 1000;
/** Default proactive renewal lead time: 24 hours before `expiresAt`. */
export const DEFAULT_RENEW_BEFORE_MS = 24 * 60 * 60 * 1000;

export interface ExecutorEventDescriptor {
  readonly name: string;
  readonly description?: string;
  readonly schema?: Readonly<Record<string, unknown>>;
}

export interface ExecutorEventFilter {
  readonly [key: string]: unknown;
}

export interface ExecutorSubscribeDelivery {
  readonly mode?: "webhook";
  /** Legacy alias for `mode`. */
  readonly type?: "webhook";
  readonly url: string;
  readonly secret: string;
}

export interface ExecutorSubscribeParams {
  /** Canonical MCP event name (e.g. `executor.app_event` or `tracker.issue.opened`). */
  readonly name?: string;
  /** Legacy alias for `name`. */
  readonly event?: string;
  /** Canonical event filter arguments (e.g. `{ app: "linear", event: "issue.create" }`). */
  readonly arguments?: ExecutorEventFilter;
  /** Legacy alias for `arguments`. */
  readonly filter?: ExecutorEventFilter;
  readonly delivery: ExecutorSubscribeDelivery;
  /** Canonical subscription TTL in milliseconds (clamped to `[60_000, 604_800_000]`). */
  readonly ttlMs?: number;
  /** Legacy alias for `ttlMs` in seconds (clamped to `[60, 604_800]`). */
  readonly ttlSeconds?: number;
}

export interface ExecutorUnsubscribeDelivery {
  readonly mode?: "webhook";
  /** Legacy alias for `mode`. */
  readonly type?: "webhook";
  readonly url: string;
}

export interface ExecutorUnsubscribeParams {
  /** Canonical MCP event name. */
  readonly name?: string;
  /** Legacy alias for `name`. */
  readonly event?: string;
  /** Canonical event filter arguments matching the subscription. */
  readonly arguments?: ExecutorEventFilter;
  /** Legacy alias for `arguments`. */
  readonly filter?: ExecutorEventFilter;
  readonly delivery: ExecutorUnsubscribeDelivery;
}

export interface ExecutorSubscription {
  readonly subscriptionId: string;
  readonly event: string;
  readonly name?: string;
  readonly status?: string;
  readonly createdAt?: string;
  readonly expiresAt: string;
  readonly refreshBefore?: string;
  readonly resultType?: string;
  readonly delivery?: {
    readonly mode: "webhook";
    readonly type?: "webhook";
    readonly url: string;
  };
  readonly arguments?: ExecutorEventFilter;
  readonly filter?: ExecutorEventFilter;
}

export interface ExecutorEventsClientOptions {
  /** Executor MCP endpoint URL (e.g. `https://mcp.executor.sh/mcp` or local `http://127.0.0.1:4788/mcp`). */
  readonly endpoint: string;
  /** Optional Bearer token for Executor Cloud / authenticated MCP endpoints. Never logged. */
  readonly token?: string;
  /** Optional MCP session id (`mcp-session-id` header). */
  readonly sessionId?: string;
  /** Custom `fetch` implementation. */
  readonly fetchImpl?: typeof fetch;
  /** Request timeout in milliseconds (default: 15,000). */
  readonly timeoutMs?: number;
  /** Extra non-secret headers (e.g. custom correlation headers). */
  readonly headers?: Readonly<Record<string, string>>;
}

export class ExecutorRpcError extends Error {
  readonly code: number;
  readonly data?: unknown;
  readonly httpStatus?: number;

  constructor(message: string, opts: { readonly code: number; readonly data?: unknown; readonly httpStatus?: number }) {
    super(message);
    this.name = "ExecutorRpcError";
    this.code = opts.code;
    if (opts.data !== undefined) this.data = opts.data;
    if (opts.httpStatus !== undefined) this.httpStatus = opts.httpStatus;
  }
}

interface JsonRpcResponse {
  readonly jsonrpc?: string;
  readonly id?: string | number | null;
  readonly result?: unknown;
  readonly error?: { readonly code: number; readonly message: string; readonly data?: unknown };
}

function parseSseEvents(raw: string): unknown[] {
  const events: unknown[] = [];
  let dataLines: string[] = [];

  const flush = () => {
    if (dataLines.length === 0) return;
    const payload = dataLines.join("\n").trim();
    dataLines = [];
    if (payload.length === 0 || payload === "[DONE]") return;
    events.push(JSON.parse(payload) as unknown);
  };

  for (const line of raw.split(/\r?\n/)) {
    if (line.trim() === "") {
      flush();
      continue;
    }
    if (line.startsWith(":")) continue;
    if (line.startsWith("data:")) {
      const value = line.slice(5);
      dataLines.push(value.startsWith(" ") ? value.slice(1) : value);
    }
  }
  flush();
  return events;
}

function parseMaybeSseJson(raw: string, contentType: string, expectedId?: number): unknown {
  const ct = contentType.toLowerCase();
  const trimmed = raw.trimStart();
  const looksLikeSse =
    ct.includes("text/event-stream") ||
    (!trimmed.startsWith("{") && !trimmed.startsWith("[") && /^(?:event|data|id|retry):/m.test(raw));
  if (looksLikeSse) {
    const events = parseSseEvents(raw);
    if (events.length === 0) throw new Error("Empty SSE response from Executor MCP endpoint");
    if (expectedId !== undefined) {
      for (let i = events.length - 1; i >= 0; i--) {
        const ev = events[i];
        if (ev && typeof ev === "object" && (ev as JsonRpcResponse).id === expectedId) {
          return ev;
        }
      }
    }
    return events[events.length - 1];
  }
  return JSON.parse(raw) as unknown;
}

function canonicalizeForCompare(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalizeForCompare);
  if (typeof value === "object" && value !== null) {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      const v = (value as Record<string, unknown>)[key];
      if (v !== undefined) out[key] = canonicalizeForCompare(v);
    }
    return out;
  }
  return value;
}

function sameSubscriptionDescriptor(
  existing: ManagedSubscriptionRecord,
  eventName: string,
  args: ExecutorEventFilter | undefined,
  webhookUrl: string,
): boolean {
  if (existing.event !== eventName || existing.webhookUrl !== webhookUrl) return false;
  const existingArgs = existing.arguments ?? existing.filter ?? {};
  const nextArgs = args ?? {};
  return JSON.stringify(canonicalizeForCompare(existingArgs)) === JSON.stringify(canonicalizeForCompare(nextArgs));
}

/**
 * JSON-RPC 2.0 client for the Executor `2026-07-28` MCP Events methods:
 * `events/list`, `events/subscribe`, `events/unsubscribe`, and `events/subscriptions/list`.
 */
export class ExecutorEventsClient {
  private readonly endpoint: string;
  private readonly token: string | undefined;
  private readonly sessionId: string | undefined;
  private readonly fetchImpl: typeof fetch;
  private readonly timeoutMs: number;
  private readonly extraHeaders: Readonly<Record<string, string>>;
  private nextId = 1;

  constructor(options: ExecutorEventsClientOptions) {
    this.endpoint = options.endpoint;
    this.token = options.token;
    this.sessionId = options.sessionId;
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.timeoutMs = options.timeoutMs ?? 15_000;
    this.extraHeaders = options.headers ?? {};
  }

  private async rpc<T>(method: string, params: Record<string, unknown> = {}): Promise<T> {
    const id = this.nextId++;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const headers: Record<string, string> = {
        "Content-Type": "application/json",
        Accept: "application/json, text/event-stream",
        "MCP-Protocol-Version": MCP_EVENTS_PROTOCOL_VERSION,
        "MCP-Method": method,
      };
      if (this.token !== undefined) headers.Authorization = `Bearer ${this.token}`;
      if (this.sessionId !== undefined) headers["MCP-Session-Id"] = this.sessionId;
      for (const [k, v] of Object.entries(this.extraHeaders)) {
        const lower = k.toLowerCase();
        for (const existing of Object.keys(headers)) {
          if (existing.toLowerCase() === lower) delete headers[existing];
        }
        headers[k] = v;
      }

      const existingMeta =
        typeof params._meta === "object" && params._meta !== null && !Array.isArray(params._meta)
          ? (params._meta as Record<string, unknown>)
          : {};
      const existingCapabilities = existingMeta["io.modelcontextprotocol/clientCapabilities"];
      const wireParams: Record<string, unknown> = {
        ...params,
        _meta: {
          ...existingMeta,
          "io.modelcontextprotocol/protocolVersion": MCP_EVENTS_PROTOCOL_VERSION,
          "io.modelcontextprotocol/clientCapabilities":
            typeof existingCapabilities === "object" && existingCapabilities !== null && !Array.isArray(existingCapabilities)
              ? existingCapabilities
              : { extensions: { "io.modelcontextprotocol/events": {} } },
        },
      };

      const response = await this.fetchImpl(this.endpoint, {
        method: "POST",
        headers,
        body: JSON.stringify({ jsonrpc: "2.0", id, method, params: wireParams }),
        signal: controller.signal,
      });

      const contentType = response.headers.get("content-type") ?? "";
      const bodyText = await response.text();
      if (!response.ok) {
        let rpcErr: { code: number; message: string; data?: unknown } | undefined;
        try {
          const parsed = parseMaybeSseJson(bodyText, contentType, id) as JsonRpcResponse;
          if (parsed && typeof parsed === "object" && parsed.error) rpcErr = parsed.error;
        } catch {
          // non-JSON HTTP error
        }
        throw new ExecutorRpcError(rpcErr?.message ?? `Executor MCP endpoint returned HTTP ${response.status}`, {
          code: rpcErr?.code ?? -32000,
          data: rpcErr?.data,
          httpStatus: response.status,
        });
      }

      const parsed = parseMaybeSseJson(bodyText, contentType, id) as JsonRpcResponse;
      if (parsed.error) {
        throw new ExecutorRpcError(parsed.error.message, {
          code: parsed.error.code,
          data: parsed.error.data,
          httpStatus: response.status,
        });
      }
      return parsed.result as T;
    } finally {
      clearTimeout(timer);
    }
  }

  async listEvents(): Promise<readonly ExecutorEventDescriptor[]> {
    const res = await this.rpc<{ readonly events?: readonly ExecutorEventDescriptor[] }>("events/list", {});
    return Array.isArray(res?.events) ? res.events : [];
  }

  async subscribe(params: ExecutorSubscribeParams): Promise<ExecutorSubscription> {
    const eventName = params.name ?? params.event;
    if (!eventName || typeof eventName !== "string") {
      throw new Error("Executor events/subscribe requires name (or event)");
    }
    const mode = params.delivery.mode ?? params.delivery.type ?? "webhook";
    if (mode !== "webhook") {
      throw new Error(`Unsupported Executor delivery mode: ${String(mode)}`);
    }
    if (!params.delivery.secret.startsWith("whsec_")) {
      throw new Error("Executor webhook delivery secret must be a Standard Webhooks whsec_ secret");
    }
    const args = params.arguments ?? params.filter ?? {};
    let ttlMs: number;
    if (params.ttlMs !== undefined) {
      ttlMs = Math.min(Math.max(60_000, Math.floor(params.ttlMs)), EXECUTOR_SUBSCRIPTION_MAX_TTL_MS);
    } else if (params.ttlSeconds !== undefined) {
      ttlMs = Math.min(Math.max(60, Math.floor(params.ttlSeconds)), EXECUTOR_SUBSCRIPTION_MAX_TTL_SECONDS) * 1000;
    } else {
      ttlMs = EXECUTOR_SUBSCRIPTION_MAX_TTL_MS;
    }

    const payload: Record<string, unknown> = {
      name: eventName,
      arguments: args,
      delivery: {
        mode: "webhook",
        url: params.delivery.url,
        secret: params.delivery.secret,
      },
      ttlMs,
    };

    const res = await this.rpc<Record<string, unknown>>("events/subscribe", payload);
    const subscriptionId =
      typeof res.id === "string"
        ? res.id
        : typeof res.subscriptionId === "string"
          ? res.subscriptionId
          : undefined;
    const refreshBefore = typeof res.refreshBefore === "string" ? res.refreshBefore : undefined;
    const expiresAt = refreshBefore ?? (typeof res.expiresAt === "string" ? res.expiresAt : undefined);
    if (!subscriptionId || !expiresAt) {
      throw new ExecutorRpcError("Executor events/subscribe response missing id/subscriptionId or refreshBefore/expiresAt", {
        code: -32603,
      });
    }
    const resolvedName = typeof res.name === "string" ? res.name : typeof res.event === "string" ? res.event : eventName;
    const hasArgs = params.arguments !== undefined || params.filter !== undefined;
    return {
      subscriptionId,
      event: resolvedName,
      name: resolvedName,
      ...(typeof res.status === "string" ? { status: res.status } : {}),
      ...(typeof res.createdAt === "string" ? { createdAt: res.createdAt } : {}),
      expiresAt,
      ...(refreshBefore !== undefined ? { refreshBefore } : {}),
      ...(typeof res.resultType === "string" ? { resultType: res.resultType } : {}),
      delivery: { mode: "webhook", url: params.delivery.url },
      ...(hasArgs ? { arguments: args, filter: args } : {}),
    };
  }

  /**
   * Unsubscribe an Executor MCP Event.
   *
   * Live hosted `2026-07-28` Executor Cloud expects `{ name, arguments, delivery: { mode: "webhook", url } }`.
   * Passing a string `subscriptionId` is supported only as a legacy fallback for mock or older servers.
   */
  async unsubscribe(target: ExecutorUnsubscribeParams | string): Promise<void> {
    if (typeof target === "string") {
      await this.rpc("events/unsubscribe", { subscriptionId: target });
      return;
    }
    const name = target.name ?? target.event;
    if (!name || typeof name !== "string") {
      throw new Error("Executor events/unsubscribe requires name (or event)");
    }
    const mode = target.delivery.mode ?? target.delivery.type ?? "webhook";
    if (mode !== "webhook") {
      throw new Error(`Unsupported Executor delivery mode: ${String(mode)}`);
    }
    const args = target.arguments ?? target.filter ?? {};
    await this.rpc("events/unsubscribe", {
      name,
      arguments: args,
      delivery: {
        mode: "webhook",
        url: target.delivery.url,
      },
    });
  }

  async listSubscriptions(): Promise<readonly ExecutorSubscription[]> {
    const res = await this.rpc<{ readonly subscriptions?: readonly Record<string, unknown>[] }>(
      "events/subscriptions/list",
      {},
    );
    if (!Array.isArray(res?.subscriptions)) return [];
    return res.subscriptions.map((rec) => {
      const subscriptionId =
        typeof rec.id === "string"
          ? rec.id
          : typeof rec.subscriptionId === "string"
            ? rec.subscriptionId
            : "";
      const refreshBefore = typeof rec.refreshBefore === "string" ? rec.refreshBefore : undefined;
      const expiresAt = refreshBefore ?? (typeof rec.expiresAt === "string" ? rec.expiresAt : "");
      const eventName = typeof rec.name === "string" ? rec.name : typeof rec.event === "string" ? rec.event : "";
      return {
        ...(rec as unknown as ExecutorSubscription),
        subscriptionId,
        event: eventName,
        ...(eventName ? { name: eventName } : {}),
        expiresAt,
        ...(refreshBefore !== undefined ? { refreshBefore } : {}),
      };
    });
  }
}

export interface ManagedSubscriptionRecord {
  readonly key: string;
  readonly event: string;
  readonly subscriptionId: string;
  readonly webhookUrl: string;
  readonly expiresAt: string;
  readonly refreshBefore: string;
  readonly filter?: ExecutorEventFilter;
  readonly arguments?: ExecutorEventFilter;
}

export interface SubscriptionStateStore {
  listManagedSubscriptions(): Promise<readonly ManagedSubscriptionRecord[]> | readonly ManagedSubscriptionRecord[];
  saveManagedSubscription(record: ManagedSubscriptionRecord): Promise<void> | void;
  deleteManagedSubscription(key: string): Promise<void> | void;
}

export interface SubscriptionRenewerOptions {
  readonly client: ExecutorEventsClient;
  readonly store: SubscriptionStateStore;
  /** Supplies the active webhook URL and `whsec_` secret (kept out of persisted state). */
  readonly getDeliveryCredentials: () =>
    | Promise<{ readonly url: string; readonly secret: string }>
    | { readonly url: string; readonly secret: string };
  /** Renew when `now >= expiresAt - renewBeforeMs` (default 24 hours). */
  readonly renewBeforeMs?: number;
  /** Optional TTL requested on renew in milliseconds (default 7 days). */
  readonly ttlMs?: number;
  /** Legacy alias for `ttlMs` in seconds (default 7 days). */
  readonly ttlSeconds?: number;
  /** Optional clock for deterministic tests. */
  readonly now?: () => number;
}

export interface RenewalPassResult {
  readonly checked: number;
  readonly renewed: readonly ManagedSubscriptionRecord[];
  readonly failed: readonly { readonly key: string; readonly error: string }[];
}

export function computeRefreshBeforeIso(expiresAtIso: string, renewBeforeMs = DEFAULT_RENEW_BEFORE_MS): string {
  const expiresMs = Date.parse(expiresAtIso);
  if (Number.isNaN(expiresMs)) return new Date(Date.now()).toISOString();
  return new Date(Math.max(0, expiresMs - renewBeforeMs)).toISOString();
}

/**
 * Proactive 7-day subscription manager for Executor MCP Events.
 *
 * Persists only non-secret metadata (`subscriptionId`, `event`, `webhookUrl`, `expiresAt`,
 * `refreshBefore`); signing secrets are fetched fresh via `getDeliveryCredentials()` and never
 * written to disk. On renewal, subscribes the replacement **before** unsubscribing any superseded
 * descriptor (when the webhook URL or arguments changed) so zero events are dropped across rollover.
 */
export class SubscriptionRenewer {
  private readonly client: ExecutorEventsClient;
  private readonly store: SubscriptionStateStore;
  private readonly getDeliveryCredentials: SubscriptionRenewerOptions["getDeliveryCredentials"];
  private readonly renewBeforeMs: number;
  private readonly ttlMs: number;
  private readonly now: () => number;

  constructor(options: SubscriptionRenewerOptions) {
    this.client = options.client;
    this.store = options.store;
    this.getDeliveryCredentials = options.getDeliveryCredentials;
    this.renewBeforeMs = options.renewBeforeMs ?? DEFAULT_RENEW_BEFORE_MS;
    this.ttlMs =
      options.ttlMs ??
      (options.ttlSeconds !== undefined
        ? Math.min(Math.max(60, Math.floor(options.ttlSeconds)), EXECUTOR_SUBSCRIPTION_MAX_TTL_SECONDS) * 1000
        : EXECUTOR_SUBSCRIPTION_MAX_TTL_MS);
    this.now = options.now ?? (() => Date.now());
  }

  /** Subscribe an event and persist its non-secret renewal record under `key` (default `event`). */
  async ensureSubscribed(
    event: string,
    opts: { readonly key?: string; readonly arguments?: ExecutorEventFilter; readonly filter?: ExecutorEventFilter } = {},
  ): Promise<ManagedSubscriptionRecord> {
    const key = opts.key ?? event;
    const eventArgs = opts.arguments ?? opts.filter;
    const existing = (await this.store.listManagedSubscriptions()).find((r) => r.key === key);
    if (existing && Date.parse(existing.refreshBefore) > this.now()) {
      return existing;
    }
    const creds = await this.getDeliveryCredentials();
    const sub = await this.client.subscribe({
      name: event,
      ...(eventArgs !== undefined ? { arguments: eventArgs } : {}),
      delivery: { mode: "webhook", url: creds.url, secret: creds.secret },
      ttlMs: this.ttlMs,
    });
    const refreshBefore = sub.refreshBefore ?? computeRefreshBeforeIso(sub.expiresAt, this.renewBeforeMs);
    const record: ManagedSubscriptionRecord = {
      key,
      event,
      subscriptionId: sub.subscriptionId,
      webhookUrl: creds.url,
      expiresAt: sub.expiresAt,
      refreshBefore,
      ...(eventArgs !== undefined ? { filter: eventArgs } : {}),
    };
    await this.store.saveManagedSubscription(record);
    if (
      existing &&
      existing.subscriptionId !== sub.subscriptionId &&
      !sameSubscriptionDescriptor(existing, event, eventArgs, creds.url)
    ) {
      try {
        await this.client.unsubscribe({
          name: existing.event,
          arguments: existing.arguments ?? existing.filter ?? {},
          delivery: { mode: "webhook", url: existing.webhookUrl },
        });
      } catch {
        // Best-effort cleanup of expiring predecessor after replacement succeeded.
      }
    }
    return record;
  }

  /** Unsubscribe and remove a managed subscription record. */
  async remove(key: string): Promise<boolean> {
    const existing = (await this.store.listManagedSubscriptions()).find((r) => r.key === key);
    if (!existing) return false;
    await this.client.unsubscribe({
      name: existing.event,
      arguments: existing.arguments ?? existing.filter ?? {},
      delivery: { mode: "webhook", url: existing.webhookUrl },
    });
    await this.store.deleteManagedSubscription(key);
    return true;
  }

  /** Renew every managed subscription whose `refreshBefore <= now`, keeping failed records intact for retry. */
  async renewDue(): Promise<RenewalPassResult> {
    const records = await this.store.listManagedSubscriptions();
    const nowMs = this.now();
    const renewed: ManagedSubscriptionRecord[] = [];
    const failed: { readonly key: string; readonly error: string }[] = [];

    for (const rec of records) {
      const refreshMs = Date.parse(rec.refreshBefore);
      if (!Number.isNaN(refreshMs) && refreshMs > nowMs) continue;
      const recArgs = rec.arguments ?? rec.filter;
      try {
        const creds = await this.getDeliveryCredentials();
        const fresh = await this.client.subscribe({
          name: rec.event,
          ...(recArgs !== undefined ? { arguments: recArgs } : {}),
          delivery: { mode: "webhook", url: creds.url, secret: creds.secret },
          ttlMs: this.ttlMs,
        });
        const refreshBefore = fresh.refreshBefore ?? computeRefreshBeforeIso(fresh.expiresAt, this.renewBeforeMs);
        const next: ManagedSubscriptionRecord = {
          key: rec.key,
          event: rec.event,
          subscriptionId: fresh.subscriptionId,
          webhookUrl: creds.url,
          expiresAt: fresh.expiresAt,
          refreshBefore,
          ...(recArgs !== undefined ? { filter: recArgs } : {}),
        };
        await this.store.saveManagedSubscription(next);
        if (
          rec.subscriptionId !== fresh.subscriptionId &&
          !sameSubscriptionDescriptor(rec, rec.event, recArgs, creds.url)
        ) {
          try {
            await this.client.unsubscribe({
              name: rec.event,
              arguments: recArgs ?? {},
              delivery: { mode: "webhook", url: rec.webhookUrl },
            });
          } catch {
            // Best-effort unsubscribe of predecessor.
          }
        }
        renewed.push(next);
      } catch (err) {
        failed.push({ key: rec.key, error: err instanceof Error ? err.message : String(err) });
      }
    }

    return { checked: records.length, renewed, failed };
  }
}
