/**
 * `LocalWakeBridge`: bridges replayed and live Olympus Bus events (including `executor.event`)
 * into a local coding agent session (OpenCode, Claude Code, Cursor, or custom SDK handler),
 * advancing the durable cursor **only** after `onWake` succeeds.
 *
 * Pure Web Standard TypeScript — zero Node-only imports.
 */

import type { AgentBusClient, BusEventDelivery, BusSubscriptionHandle } from "./client.js";
import type { BusEnvelope } from "./envelope.js";
import type { SubscriptionRenewer } from "./executor-events.js";

export type LocalAgentTarget = "opencode" | "claude-code" | "cursor" | "custom";

export interface LocalWakePayload {
  readonly seq: number;
  readonly replayed: boolean;
  readonly target: LocalAgentTarget;
  readonly sessionId?: string;
  readonly envelope: BusEnvelope;
  /** Compact one-line summary safe to inject into an agent prompt (contains no untrusted payload body). */
  readonly summary: string;
}

export interface LocalWakeBridgeOptions {
  /** Subject/glob patterns to subscribe to (default: `["executor:*"]`). */
  readonly patterns?: readonly string[];
  /** Target local coding agent runtime (default: `"opencode"`). */
  readonly target?: LocalAgentTarget;
  /** Optional explicit local session identifier to correlate wakes across boundaries. */
  readonly sessionId?: string;
  /** Called for each matching event in strictly ascending `seq` order. Returning resolves & calls `ack(seq)`; throwing leaves the event unacked for replay. */
  readonly onWake: (payload: LocalWakePayload) => Promise<void> | void;
  /** Optional Executor 7-day subscription renewer invoked on start and periodically while running. */
  readonly renewer?: SubscriptionRenewer;
  /** How often to invoke `renewer.renewDue()` in milliseconds (default: 6 hours). */
  readonly renewIntervalMs?: number;
  /** When `true`, skip pre-existing unhandled backlog on start (default: `false` for sleep-proof replay). */
  readonly fromNow?: boolean;
  /** Error callback when `onWake` or `renewer.renewDue()` fails. */
  readonly onError?: (err: unknown) => void;
}

const DEFAULT_RENEW_INTERVAL_MS = 6 * 60 * 60 * 1000;

/** Format a content-free single-line wake summary for a coding agent harness. */
export function formatWakeSummary(seq: number, envelope: BusEnvelope): string {
  const parts: string[] = [`#${seq}`, `${envelope.type}.${envelope.action}`];
  if (envelope.facts.app && envelope.facts.event) {
    parts.push(`${envelope.facts.app}.${envelope.facts.event}`);
  }
  if (envelope.subjects.length > 0) {
    parts.push(envelope.subjects[0]!);
  }
  if (envelope.facts.event_id) {
    parts.push(`event_id=${envelope.facts.event_id}`);
  }
  parts.push(`trust=${envelope.actor_trust}`);
  return parts.join(" ");
}

/**
 * Connects a local agent runtime to `AgentBusClient`, replaying every missed event across laptop
 * sleep/disconnects and acknowledging each `seq` only after `onWake` resolves cleanly.
 */
export class LocalWakeBridge {
  private readonly client: AgentBusClient;
  private readonly options: LocalWakeBridgeOptions;
  private handle: BusSubscriptionHandle | null = null;
  private renewTimer: ReturnType<typeof setInterval> | null = null;
  private started = false;

  constructor(client: AgentBusClient, options: LocalWakeBridgeOptions) {
    this.client = client;
    this.options = options;
  }

  async start(): Promise<void> {
    if (this.started) return;
    this.started = true;

    const patterns = this.options.patterns ?? ["executor:*"];
    const target = this.options.target ?? "opencode";

    this.handle = this.client.subscribe({
      patterns,
      ...(this.options.fromNow !== undefined ? { fromNow: this.options.fromNow } : {}),
      onEvent: async (delivery: BusEventDelivery) => {
        const payload: LocalWakePayload = {
          seq: delivery.seq,
          replayed: delivery.replayed,
          target,
          ...(this.options.sessionId !== undefined ? { sessionId: this.options.sessionId } : {}),
          envelope: delivery.envelope,
          summary: formatWakeSummary(delivery.seq, delivery.envelope),
        };
        try {
          await this.options.onWake(payload);
        } catch (err) {
          this.options.onError?.(err);
          throw err;
        }
        await delivery.ack();
      },
    });

    if (this.options.renewer) {
      const runRenewal = async () => {
        try {
          await this.options.renewer?.renewDue();
        } catch (err) {
          this.options.onError?.(err);
        }
      };
      await runRenewal();
      const interval = this.options.renewIntervalMs ?? DEFAULT_RENEW_INTERVAL_MS;
      if (interval > 0) {
        this.renewTimer = setInterval(() => {
          void runRenewal();
        }, interval);
      }
    }

    await this.client.connect();
  }

  async stop(): Promise<void> {
    this.started = false;
    if (this.renewTimer !== null) {
      clearInterval(this.renewTimer);
      this.renewTimer = null;
    }
    this.handle?.unsubscribe();
    this.handle = null;
    await this.client.disconnect();
  }
}
