/**
 * Durable local cursor stores for Bun and Node 20+:
 *  - `FileCursorStore`: zero-dependency JSON file store with atomic write-temp + rename (`0o600`).
 *  - `SqliteCursorStore`: SQLite store using `bun:sqlite` (on Bun) or `node:sqlite` (on Node 22.5+).
 */

import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import type { BusEnvelope } from "./envelope.js";
import type { ManagedSubscriptionRecord } from "./executor-events.js";
import type { CursorSnapshot, CursorStore, StoredBusEvent } from "./memory-store.js";

const DEFAULT_MAX_RETAINED_EVENTS = 1000;

interface PersistedStateV1 {
  readonly version: 1;
  readonly hubCursor: number;
  readonly highestStoredSeq: number;
  readonly highestHandledSeq: number;
  readonly events: readonly StoredBusEvent[];
  readonly handledSeqs: readonly number[];
  readonly subscriptions: readonly ManagedSubscriptionRecord[];
}

export interface FileCursorStoreOptions {
  /** Maximum stored events retained on disk (oldest handled events trimmed first; default 1000). */
  readonly maxRetainedEvents?: number;
}

/**
 * Durable JSON cursor store using atomic temp-file + `renameSync` so a crash or laptop sleep
 * mid-write never corrupts cursor state. Zero native dependencies — runs identically on Node 20+
 * and Bun.
 */
export class FileCursorStore implements CursorStore {
  private readonly filePath: string;
  private readonly maxRetainedEvents: number;
  private hubCursor = 0;
  private highestStoredSeq = 0;
  private highestHandledSeq = 0;
  private readonly events = new Map<number, StoredBusEvent>();
  private readonly deliveryIds = new Map<string, number>();
  private readonly handled = new Set<number>();
  private readonly subscriptions = new Map<string, ManagedSubscriptionRecord>();

  constructor(filePath: string, opts: FileCursorStoreOptions = {}) {
    this.filePath = filePath;
    this.maxRetainedEvents = opts.maxRetainedEvents ?? DEFAULT_MAX_RETAINED_EVENTS;
    this.load();
  }

  private load(): void {
    let raw: string;
    try {
      raw = readFileSync(this.filePath, "utf8");
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code === "ENOENT") return;
      throw err;
    }
    const parsed = JSON.parse(raw) as Partial<PersistedStateV1>;
    if (parsed.version !== 1) return;
    if (typeof parsed.hubCursor === "number" && Number.isSafeInteger(parsed.hubCursor) && parsed.hubCursor >= 0) {
      this.hubCursor = parsed.hubCursor;
    }
    if (
      typeof parsed.highestStoredSeq === "number" &&
      Number.isSafeInteger(parsed.highestStoredSeq) &&
      parsed.highestStoredSeq >= 0
    ) {
      this.highestStoredSeq = parsed.highestStoredSeq;
    }
    if (
      typeof parsed.highestHandledSeq === "number" &&
      Number.isSafeInteger(parsed.highestHandledSeq) &&
      parsed.highestHandledSeq >= 0
    ) {
      this.highestHandledSeq = parsed.highestHandledSeq;
    }
    if (Array.isArray(parsed.events)) {
      for (const ev of parsed.events) {
        if (ev && typeof ev.seq === "number" && ev.envelope && typeof ev.envelope.delivery_id === "string") {
          this.events.set(ev.seq, ev);
          this.deliveryIds.set(ev.envelope.delivery_id, ev.seq);
          if (ev.seq > this.highestStoredSeq) this.highestStoredSeq = ev.seq;
        }
      }
    }
    if (Array.isArray(parsed.handledSeqs)) {
      for (const seq of parsed.handledSeqs) {
        if (typeof seq === "number" && Number.isSafeInteger(seq) && seq >= 1) {
          this.handled.add(seq);
          if (seq > this.highestHandledSeq) this.highestHandledSeq = seq;
        }
      }
    }
    if (Array.isArray(parsed.subscriptions)) {
      for (const sub of parsed.subscriptions) {
        if (sub && typeof sub.key === "string") {
          this.subscriptions.set(sub.key, sub);
        }
      }
    }
  }

  private prune(): void {
    if (this.events.size <= this.maxRetainedEvents) return;
    const sorted = [...this.events.values()].sort((a, b) => a.seq - b.seq);
    for (const ev of sorted) {
      if (this.events.size <= this.maxRetainedEvents) break;
      if (this.handled.has(ev.seq)) {
        this.events.delete(ev.seq);
        this.deliveryIds.delete(ev.envelope.delivery_id);
      }
    }
  }

  private flush(): void {
    this.prune();
    mkdirSync(dirname(this.filePath), { recursive: true, mode: 0o700 });
    const state: PersistedStateV1 = {
      version: 1,
      hubCursor: this.hubCursor,
      highestStoredSeq: this.highestStoredSeq,
      highestHandledSeq: this.highestHandledSeq,
      events: [...this.events.values()].sort((a, b) => a.seq - b.seq),
      handledSeqs: [...this.handled.values()].sort((a, b) => a - b),
      subscriptions: [...this.subscriptions.values()],
    };
    const tmp = `${this.filePath}.tmp-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    writeFileSync(tmp, `${JSON.stringify(state, null, 2)}\n`, { mode: 0o600 });
    renameSync(tmp, this.filePath);
  }

  getHubCursor(): number {
    return this.hubCursor;
  }

  setHubCursor(seq: number): void {
    if (Number.isSafeInteger(seq) && seq > this.hubCursor) {
      this.hubCursor = seq;
      this.flush();
    }
  }

  putEvent(seq: number, envelope: BusEnvelope, receivedAt = new Date().toISOString()): boolean {
    if (!Number.isSafeInteger(seq) || seq < 1) return false;
    let changed = false;
    if (seq > this.highestStoredSeq) {
      this.highestStoredSeq = seq;
      changed = true;
    }
    if (this.events.has(seq) || this.deliveryIds.has(envelope.delivery_id)) {
      if (changed) this.flush();
      return false;
    }
    this.events.set(seq, { seq, envelope, receivedAt });
    this.deliveryIds.set(envelope.delivery_id, seq);
    this.flush();
    return true;
  }

  isHandled(seq: number): boolean {
    return this.handled.has(seq);
  }

  markHandled(seq: number): void {
    if (!Number.isSafeInteger(seq) || seq < 1) return;
    if (this.handled.has(seq)) return;
    this.handled.add(seq);
    if (seq > this.highestHandledSeq) this.highestHandledSeq = seq;
    this.flush();
  }

  listPending(limit = 100): readonly StoredBusEvent[] {
    const out: StoredBusEvent[] = [];
    for (const ev of this.events.values()) {
      if (!this.handled.has(ev.seq)) out.push(ev);
    }
    out.sort((a, b) => a.seq - b.seq);
    return out.slice(0, Math.max(0, limit));
  }

  getHighestStoredSeq(): number {
    return this.highestStoredSeq;
  }

  getHighestHandledSeq(): number {
    return this.highestHandledSeq;
  }

  snapshot(): CursorSnapshot {
    let pendingCount = 0;
    for (const seq of this.events.keys()) {
      if (!this.handled.has(seq)) pendingCount++;
    }
    return {
      hubCursor: this.hubCursor,
      highestStoredSeq: this.highestStoredSeq,
      highestHandledSeq: this.highestHandledSeq,
      pendingCount,
    };
  }

  listManagedSubscriptions(): readonly ManagedSubscriptionRecord[] {
    return [...this.subscriptions.values()];
  }

  saveManagedSubscription(record: ManagedSubscriptionRecord): void {
    this.subscriptions.set(record.key, record);
    this.flush();
  }

  deleteManagedSubscription(key: string): void {
    if (this.subscriptions.delete(key)) this.flush();
  }
}

interface SqliteStatementLike {
  get(...params: unknown[]): unknown;
  all(...params: unknown[]): unknown[];
  run(...params: unknown[]): unknown;
}

interface SqliteDbLike {
  exec(sql: string): void;
  prepare(sql: string): SqliteStatementLike;
  close(): void;
}

const SQLITE_SCHEMA = `
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  seq INTEGER PRIMARY KEY,
  delivery_id TEXT NOT NULL UNIQUE,
  envelope_json TEXT NOT NULL,
  received_at TEXT NOT NULL,
  handled INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_events_handled_seq ON events(handled, seq);
CREATE TABLE IF NOT EXISTS managed_subscriptions (
  key TEXT PRIMARY KEY,
  event TEXT NOT NULL,
  subscription_id TEXT NOT NULL,
  webhook_url TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  refresh_before TEXT NOT NULL,
  filter_json TEXT
);
`;

async function openRuntimeSqlite(dbPath: string): Promise<SqliteDbLike> {
  if (dbPath !== ":memory:") {
    mkdirSync(dirname(dbPath), { recursive: true, mode: 0o700 });
  }
  if (typeof (globalThis as { Bun?: unknown }).Bun !== "undefined") {
    const modName = "bun:sqlite";
    const mod = (await import(modName)) as { Database: new (path: string) => SqliteDbLike };
    const db = new mod.Database(dbPath);
    db.exec("PRAGMA journal_mode = WAL;");
    return db;
  }
  try {
    const modName = "node:sqlite";
    const mod = (await import(modName)) as { DatabaseSync: new (path: string) => SqliteDbLike };
    const db = new mod.DatabaseSync(dbPath);
    db.exec("PRAGMA journal_mode = WAL;");
    return db;
  } catch {
    throw new Error(
      "SqliteCursorStore requires Bun (`bun:sqlite`) or Node >= 22.5 (`node:sqlite`); use FileCursorStore on older Node runtimes.",
    );
  }
}

/**
 * SQLite-backed `CursorStore` using the runtime's built-in SQLite (`bun:sqlite` or `node:sqlite`),
 * keeping zero npm dependencies. Open via `await SqliteCursorStore.open(path)`.
 */
export class SqliteCursorStore implements CursorStore {
  private readonly db: SqliteDbLike;

  private constructor(db: SqliteDbLike) {
    this.db = db;
    this.db.exec(SQLITE_SCHEMA);
  }

  static async open(dbPath: string): Promise<SqliteCursorStore> {
    const db = await openRuntimeSqlite(dbPath);
    return new SqliteCursorStore(db);
  }

  close(): void {
    this.db.close();
  }

  private getMeta(key: string): number {
    const row = this.db.prepare("SELECT value FROM meta WHERE key = ?").get(key) as { value?: number } | undefined;
    return typeof row?.value === "number" ? row.value : 0;
  }

  private bumpMeta(key: string, nextValue: number): void {
    if (!Number.isSafeInteger(nextValue) || nextValue < 0) return;
    this.db
      .prepare(
        "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = CASE WHEN excluded.value > meta.value THEN excluded.value ELSE meta.value END",
      )
      .run(key, nextValue);
  }

  getHubCursor(): number {
    return this.getMeta("hub_cursor");
  }

  setHubCursor(seq: number): void {
    this.bumpMeta("hub_cursor", seq);
  }

  putEvent(seq: number, envelope: BusEnvelope, receivedAt = new Date().toISOString()): boolean {
    if (!Number.isSafeInteger(seq) || seq < 1) return false;
    this.bumpMeta("highest_stored_seq", seq);
    const existing = this.db
      .prepare("SELECT seq FROM events WHERE seq = ? OR delivery_id = ? LIMIT 1")
      .get(seq, envelope.delivery_id);
    if (existing !== undefined && existing !== null) return false;
    this.db
      .prepare("INSERT OR IGNORE INTO events (seq, delivery_id, envelope_json, received_at, handled) VALUES (?, ?, ?, ?, 0)")
      .run(seq, envelope.delivery_id, JSON.stringify(envelope), receivedAt);
    return true;
  }

  isHandled(seq: number): boolean {
    const row = this.db.prepare("SELECT handled FROM events WHERE seq = ?").get(seq) as { handled?: number } | undefined;
    return row?.handled === 1;
  }

  markHandled(seq: number): void {
    if (!Number.isSafeInteger(seq) || seq < 1) return;
    this.db.prepare("UPDATE events SET handled = 1 WHERE seq = ?").run(seq);
    this.bumpMeta("highest_handled_seq", seq);
  }

  listPending(limit = 100): readonly StoredBusEvent[] {
    const rows = this.db
      .prepare("SELECT seq, envelope_json, received_at FROM events WHERE handled = 0 ORDER BY seq ASC LIMIT ?")
      .all(Math.max(0, limit)) as { seq: number; envelope_json: string; received_at: string }[];
    return rows.map((r) => ({
      seq: r.seq,
      envelope: JSON.parse(r.envelope_json) as BusEnvelope,
      receivedAt: r.received_at,
    }));
  }

  getHighestStoredSeq(): number {
    return this.getMeta("highest_stored_seq");
  }

  getHighestHandledSeq(): number {
    return this.getMeta("highest_handled_seq");
  }

  snapshot(): CursorSnapshot {
    const row = this.db.prepare("SELECT COUNT(*) AS cnt FROM events WHERE handled = 0").get() as { cnt?: number } | undefined;
    return {
      hubCursor: this.getHubCursor(),
      highestStoredSeq: this.getHighestStoredSeq(),
      highestHandledSeq: this.getHighestHandledSeq(),
      pendingCount: Number(row?.cnt ?? 0),
    };
  }

  listManagedSubscriptions(): readonly ManagedSubscriptionRecord[] {
    const rows = this.db
      .prepare("SELECT key, event, subscription_id, webhook_url, expires_at, refresh_before, filter_json FROM managed_subscriptions")
      .all() as {
      key: string;
      event: string;
      subscription_id: string;
      webhook_url: string;
      expires_at: string;
      refresh_before: string;
      filter_json: string | null;
    }[];
    return rows.map((r) => ({
      key: r.key,
      event: r.event,
      subscriptionId: r.subscription_id,
      webhookUrl: r.webhook_url,
      expiresAt: r.expires_at,
      refreshBefore: r.refresh_before,
      ...(r.filter_json !== null ? { filter: JSON.parse(r.filter_json) as Record<string, unknown> } : {}),
    }));
  }

  saveManagedSubscription(record: ManagedSubscriptionRecord): void {
    this.db
      .prepare(
        `INSERT INTO managed_subscriptions (key, event, subscription_id, webhook_url, expires_at, refresh_before, filter_json)
         VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(key) DO UPDATE SET
           event = excluded.event,
           subscription_id = excluded.subscription_id,
           webhook_url = excluded.webhook_url,
           expires_at = excluded.expires_at,
           refresh_before = excluded.refresh_before,
           filter_json = excluded.filter_json`,
      )
      .run(
        record.key,
        record.event,
        record.subscriptionId,
        record.webhookUrl,
        record.expiresAt,
        record.refreshBefore,
        record.filter !== undefined ? JSON.stringify(record.filter) : null,
      );
  }

  deleteManagedSubscription(key: string): void {
    this.db.prepare("DELETE FROM managed_subscriptions WHERE key = ?").run(key);
  }
}
