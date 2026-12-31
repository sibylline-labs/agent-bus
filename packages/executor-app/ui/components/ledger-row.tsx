import type { ComponentProps, ReactNode } from "react";
import { cn } from "./cn.js";

/** Rows of terms and money, ruled as a ledger is. Its children are `LedgerRow`s. */
export const Ledger = ({ className, ...props }: ComponentProps<"dl">) => <dl {...props} className={cn("grid min-w-0", className)} />;

export interface LedgerRowProps {
  readonly label: string;
  /** When it happened, or what it was part of. */
  readonly note?: string;
  /** Money, an id or a time, whose figures have to line up. */
  readonly figure?: boolean;
  /** `due` rules the total off from the rows above it. `settled` also rules twice under it: nothing follows. */
  readonly total?: "due" | "settled";
  readonly className?: string;
  /** The value. */
  readonly children: ReactNode;
}

/** One line. Where there is not room for both, the value goes under its label. */
export const LedgerRow = ({ label, note, figure = false, total, className, children }: LedgerRowProps) => (
  <div
    className={cn(
      "flex flex-wrap items-baseline justify-between gap-x-5 gap-y-1 border-t border-hairline py-2.5 type-row",
      total && "border-rule pt-3.5",
      className,
    )}
  >
    <dt className={cn("min-w-0 text-ink-2", total && "font-semibold text-ink")}>
      {label}
      {note !== undefined && <span className="block type-note text-ink-3">{note}</span>}
    </dt>
    <dd
      className={cn(
        "ml-auto max-w-60 min-w-0 text-right font-medium text-ink [overflow-wrap:anywhere]",
        figure && "type-money tabular-nums",
        // The double rule has its room from the start, so settling moves nothing.
        total && "border-b-3 border-double border-transparent pb-0.5 type-total tabular-nums",
        total === "settled" && "border-current",
      )}
    >
      {children}
    </dd>
  </div>
);
