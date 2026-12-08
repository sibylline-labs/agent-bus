/**
 * Executor `2026-07-28` MCP Events JSON-RPC client and proactive 7-day subscription renewer.
 *
 * Pure Web Standard TypeScript (`fetch` + WebCrypto) — runs in Bun, Node 20+, and workerd.
 * Spec reference: https://executor.sh/docs/mcp/events (protocol version `2026-07-28`).
 */

export const MCP_EVENTS_PROTOCOL_VERSION = "2026-07-28" as const;

/** Executor Cloud caps webhook subscriptions at 7 days (604,800 seconds). */
export const EXECUTOR_SUBSCRIPTION_MAX_TTL_SECONDS = 7 * 24 * 60 * 60;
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

export interface ExecutorSubscribeParams {
  readonly event: string;
  readonly delivery: {
    readonly type: "webhook";
    readonly url: string;
    readonly secret: string;
  };
  readonly filter?: ExecutorEventFilter;
  readonly ttlSeconds?: number;
}

export interface ExecutorSubscription {
  readonly subscriptionId: string;
  readonly event: string;
  readonly status?: string;
  readonly createdAt?: string;
  readonly expiresAt: string;
  readonly delivery?: {
    readonly type: "webhook";
    readonly url: string;
  };
  readonly filter?: ExecutorEventFilter;
}

export interface ExecutorEventsClientOptions {
  /** Executor MCP endpoint URL (e.g. `https://app.executor.sh/mcp` or local `http://127.0.0.1:4788/mcp`). */
  readonly endpoint: string;
  /** Optional Bearer token for Executor Cloud / authenticated MCP endpoints. Never logged. */
  readonly token?: string;
  /** Optional MCP session id (`mcp-session-id` header). */
  readonly sessionId?: string;
  /** Custom `fetch` implementation. */
  readonly fetchImpl?: typeof fetch;
  /** Request timeout in milliseconds (default: 15,000). */
  readonly timeoutMs?: number;
  /** Extra non-secret headers (e.g. `mcp-protocol-version`). */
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

function parseMaybeSseJson(raw: string, contentType: string): unknown {
  if (contentType.includes("text/event-stream")) {
    const lines = raw.split(/\r?\n/);
    let lastData: string | null = null;
    for (const line of lines) {
      if (line.startsWith("data:")) {
        const payload = line.slice(5).trim();
        if (payload.length > 0) lastData = payload;
      }
    }
    if (lastData === null) throw new Error("Empty SSE response from Executor MCP endpoint");
    return JSON.parse(lastData) as unknown;
  }
  return JSON.parse(raw) as unknown;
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
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        "mcp-protocol-version": MCP_EVENTS_PROTOCOL_VERSION,
        ...this.extraHeaders,
      };
      if (this.token !== undefined) headers.authorization = `Bearer ${this.token}`;
      if (this.sessionId !== undefined) headers["mcp-session-id"] = this.sessionId;

      const response = await this.fetchImpl(this.endpoint, {
        method: "POST",
        headers,
        body: JSON.stringify({ jsonrpc: "2.0", id, method, params }),
        signal: controller.signal,
      });

      const contentType = response.headers.get("content-type") ?? "";
      const bodyText = await response.text();
      if (!response.ok) {
        let rpcErr: { code: number; message: string; data?: unknown } | undefined;
        try {
          const parsed = parseMaybeSseJson(bodyText, contentType) as JsonRpcResponse;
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

      const parsed = parseMaybeSseJson(bodyText, contentType) as JsonRpcResponse;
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
    if (!params.delivery.secret.startsWith("whsec_")) {
      throw new Error("Executor webhook delivery secret must be a Standard Webhooks whsec_ secret");
    }
    const payload: Record<string, unknown> = {
      event: params.event,
      delivery: {
        type: "webhook",
        url: params.delivery.url,
        secret: params.delivery.secret,
      },
    };
    if (params.filter !== undefined) payload.filter = params.filter;
    if (params.ttlSeconds !== undefined) {
      payload.ttlSeconds = Math.min(Math.max(60, Math.floor(params.ttlSeconds)), EXECUTOR_SUBSCRIPTION_MAX_TTL_SECONDS);
    }
    const res = await this.rpc<Record<string, unknown>>("events/subscribe", payload);
    const subscriptionId =
      typeof res.subscriptionId === "string"
        ? res.subscriptionId
        : typeof res.id === "string"
          ? res.id
          : undefined;
    const expiresAt = typeof res.expiresAt === "string" ? res.expiresAt : undefined;
    if (!subscriptionId || !expiresAt) {
      throw new ExecutorRpcError("Executor events/subscribe response missing subscriptionId or expiresAt", {
        code: -32603,
      });
    }
    return {
      subscriptionId,
      event: typeof res.event === "string" ? res.event : params.event,
      ...(typeof res.status === "string" ? { status: res.status } : {}),
      ...(typeof res.createdAt === "string" ? { createdAt: res.createdAt } : {}),
      expiresAt,
      delivery: { type: "webhook", url: params.delivery.url },
      ...(params.filter !== undefined ? { filter: params.filter } : {}),
    };
  }

  async unsubscribe(subscriptionId: string): Promise<void> {
    await this.rpc("events/unsubscribe", { subscriptionId });
  }

  async listSubscriptions(): Promise<readonly ExecutorSubscription[]> {
    const res = await this.rpc<{ readonly subscriptions?: readonly ExecutorSubscription[] }>(
      "events/subscriptions/list",
      {},
    );
    return Array.isArray(res?.subscriptions) ? res.subscriptions : [];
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
  /** Optional TTL requested on renew (default 7 days). */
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
 * written to disk. On renewal, subscribes the replacement **before** unsubscribing the old id
 * so zero events are dropped across the rollover window.
 */
export class SubscriptionRenewer {
  private readonly client: ExecutorEventsClient;
  private readonly store: SubscriptionStateStore;
  private readonly getDeliveryCredentials: SubscriptionRenewerOptions["getDeliveryCredentials"];
  private readonly renewBeforeMs: number;
  private readonly ttlSeconds: number;
  private readonly now: () => number;

  constructor(options: SubscriptionRenewerOptions) {
    this.client = options.client;
    this.store = options.store;
    this.getDeliveryCredentials = options.getDeliveryCredentials;
    this.renewBeforeMs = options.renewBeforeMs ?? DEFAULT_RENEW_BEFORE_MS;
    this.ttlSeconds = options.ttlSeconds ?? EXECUTOR_SUBSCRIPTION_MAX_TTL_SECONDS;
    this.now = options.now ?? (() => Date.now());
  }

  /** Subscribe an event and persist its non-secret renewal record under `key` (default `event`). */
  async ensureSubscribed(
    event: string,
    opts: { readonly key?: string; readonly filter?: ExecutorEventFilter } = {},
  ): Promise<ManagedSubscriptionRecord> {
    const key = opts.key ?? event;
    const existing = (await this.store.listManagedSubscriptions()).find((r) => r.key === key);
    if (existing && Date.parse(existing.refreshBefore) > this.now()) {
      return existing;
    }
    const creds = await this.getDeliveryCredentials();
    const sub = await this.client.subscribe({
      event,
      delivery: { type: "webhook", url: creds.url, secret: creds.secret },
      ...(opts.filter !== undefined ? { filter: opts.filter } : {}),
      ttlSeconds: this.ttlSeconds,
    });
    const record: ManagedSubscriptionRecord = {
      key,
      event,
      subscriptionId: sub.subscriptionId,
      webhookUrl: creds.url,
      expiresAt: sub.expiresAt,
      refreshBefore: computeRefreshBeforeIso(sub.expiresAt, this.renewBeforeMs),
      ...(opts.filter !== undefined ? { filter: opts.filter } : {}),
    };
    await this.store.saveManagedSubscription(record);
    if (existing && existing.subscriptionId !== sub.subscriptionId) {
      try {
        await this.client.unsubscribe(existing.subscriptionId);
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
    await this.client.unsubscribe(existing.subscriptionId);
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
      try {
        const creds = await this.getDeliveryCredentials();
        const fresh = await this.client.subscribe({
          event: rec.event,
          delivery: { type: "webhook", url: creds.url, secret: creds.secret },
          ...(rec.filter !== undefined ? { filter: rec.filter } : {}),
          ttlSeconds: this.ttlSeconds,
        });
        const next: ManagedSubscriptionRecord = {
          key: rec.key,
          event: rec.event,
          subscriptionId: fresh.subscriptionId,
          webhookUrl: creds.url,
          expiresAt: fresh.expiresAt,
          refreshBefore: computeRefreshBeforeIso(fresh.expiresAt, this.renewBeforeMs),
          ...(rec.filter !== undefined ? { filter: rec.filter } : {}),
        };
        await this.store.saveManagedSubscription(next);
        if (rec.subscriptionId !== fresh.subscriptionId) {
          try {
            await this.client.unsubscribe(rec.subscriptionId);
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
