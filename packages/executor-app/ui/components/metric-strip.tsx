import type { ReactNode } from "react";
import { cn } from "./cn.js";

export interface Metric {
  readonly label: string;
  readonly value: string;
  readonly note?: ReactNode;
  readonly tone?: "ink" | "accent" | "ok" | "warn" | "danger";
}

export interface MetricStripProps {
  readonly metrics: readonly Metric[];
  /** On a phone, a row to each metric with its value at the end, in place of two columns. */
  readonly stack?: boolean;
  readonly className?: string;
}

const TONES = { ink: "text-ink", accent: "text-accent", ok: "text-ok", warn: "text-warn", danger: "text-danger" } as const;

/**
 * Figures side by side. The metrics share one label, value and note row through subgrid, so the figures stand on one line
 * however many lines a label wraps to.
 */
export const MetricStrip = ({ metrics, stack = false, className }: MetricStripProps) => (
  <dl
    className={cn(
      "grid grid-cols-[repeat(auto-fit,minmax(min(100%,9rem),1fr))] gap-x-5 gap-y-6",
      stack && "max-sm:grid-cols-1 max-sm:gap-y-0",
      className,
    )}
  >
    {metrics.map(({ label, value, note, tone = "ink" }) => (
      <div
        key={label}
        className={cn(
          "row-span-3 grid min-w-0 grid-rows-subgrid gap-y-1 border-t border-rule pt-3",
          stack && "max-sm:row-span-1 max-sm:grid-cols-[1fr_auto] max-sm:grid-rows-none max-sm:items-baseline max-sm:gap-x-4 max-sm:py-3",
        )}
      >
        <dt className="self-end type-ui text-ink-2">{label}</dt>
        <dd data-metric="" className={cn("whitespace-nowrap type-figure tabular-nums", TONES[tone])}>
          {value}
        </dd>
        {note !== undefined && <dd className={cn("type-note text-ink-3", stack && "max-sm:col-span-2")}>{note}</dd>}
      </div>
    ))}
  </dl>
);
