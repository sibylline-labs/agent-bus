/**
 * Cursor & event storage contract plus pure-JS `MemoryCursorStore` (workerd-safe).
 *
 * Invariants:
 *  - Monotonic cursor: `setHubCursor(seq)` and `markHandled(seq)` never move backwards.
 *  - Idempotent event writes: `putEvent(seq, envelope)` deduplicates by `seq` and `delivery_id`.
 *  - Pending reads (`listPending`) always return events in strictly ascending `seq` order.
 */

import type { BusEnvelope } from "./envelope.js";
import type { ManagedSubscriptionRecord, SubscriptionStateStore } from "./executor-events.js";

export interface StoredBusEvent {
  readonly seq: number;
  readonly envelope: BusEnvelope;
  readonly receivedAt: string;
}

export interface CursorSnapshot {
  readonly hubCursor: number;
  readonly highestStoredSeq: number;
  readonly highestHandledSeq: number;
  readonly pendingCount: number;
}

export interface CursorStore extends SubscriptionStateStore {
  /** Monotonic hub cursor acknowledged to Olympus Bus. */
  getHubCursor(): Promise<number> | number;
  setHubCursor(seq: number): Promise<void> | void;

  /** Store an event from live push or replay (idempotent on `seq` and `delivery_id`). */
  putEvent(seq: number, envelope: BusEnvelope, receivedAt?: string): Promise<boolean> | boolean;
  /** Return whether `seq` has already been handled locally. */
  isHandled(seq: number): Promise<boolean> | boolean;
  /** Mark `seq` (and any matching stored event) as handled locally. */
  markHandled(seq: number): Promise<void> | void;
  /** Unhandled stored events in strictly ascending `seq` order. */
  listPending(limit?: number): Promise<readonly StoredBusEvent[]> | readonly StoredBusEvent[];
  /** Highest `seq` ever stored locally (used as `replay.after` to avoid refetching stored gaps). */
  getHighestStoredSeq(): Promise<number> | number;
  /** Highest `seq` locally marked handled. */
  getHighestHandledSeq(): Promise<number> | number;
  /** Summary snapshot for diagnostics and status views. */
  snapshot(): Promise<CursorSnapshot> | CursorSnapshot;
}

/**
 * In-memory `CursorStore` implementation suitable for tests, ephemeral CLI commands,
 * and Cloudflare Workers (`@sibylline-labs/agent-bus/core`).
 */
export class MemoryCursorStore implements CursorStore {
  private hubCursor = 0;
  private highestStoredSeq = 0;
  private highestHandledSeq = 0;
  private readonly events = new Map<number, StoredBusEvent>();
  private readonly deliveryIds = new Map<string, number>();
  private readonly handled = new Set<number>();
  private readonly subscriptions = new Map<string, ManagedSubscriptionRecord>();

  getHubCursor(): number {
    return this.hubCursor;
  }

  setHubCursor(seq: number): void {
    if (Number.isSafeInteger(seq) && seq > this.hubCursor) {
      this.hubCursor = seq;
    }
  }

  putEvent(seq: number, envelope: BusEnvelope, receivedAt = new Date().toISOString()): boolean {
    if (!Number.isSafeInteger(seq) || seq < 1) return false;
    if (seq > this.highestStoredSeq) this.highestStoredSeq = seq;
    if (this.events.has(seq) || this.deliveryIds.has(envelope.delivery_id)) return false;
    this.events.set(seq, { seq, envelope, receivedAt });
    this.deliveryIds.set(envelope.delivery_id, seq);
    return true;
  }

  isHandled(seq: number): boolean {
    return this.handled.has(seq);
  }

  markHandled(seq: number): void {
    if (!Number.isSafeInteger(seq) || seq < 1) return;
    this.handled.add(seq);
    if (seq > this.highestHandledSeq) this.highestHandledSeq = seq;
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
  }

  deleteManagedSubscription(key: string): void {
    this.subscriptions.delete(key);
  }
}
