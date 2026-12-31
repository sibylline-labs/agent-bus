import type { ComponentProps } from "react";
import { cn } from "./cn.js";

/** Whose move it is, or how it ended. */
export type StatusTone = "ask" | "busy" | "good" | "bad" | "quiet";

export interface StatusProps extends ComponentProps<"p"> {
  readonly tone: StatusTone;
  /** Reads a change aloud, for a status that can change while the page is open. */
  readonly live?: boolean;
}

const TEXT = { ask: "text-ink", busy: "text-ink", good: "text-ok", bad: "text-danger", quiet: "text-ink-3" } as const;

/** Each has its own shape: a ringed dot, half a dot, a dot, a diamond and an open ring. */
const MARKS = {
  ask: "size-2 rounded-[50%] bg-accent outline-[1.5px] outline-offset-2 outline-accent",
  busy: "size-3 rounded-[50%] border-[1.5px] border-accent bg-linear-to-r from-accent from-50% to-transparent to-50% motion-safe:animate-pulse",
  good: "size-2.5 rounded-[50%] bg-current",
  bad: "size-2.5 rotate-45 bg-current",
  quiet: "size-2.5 rounded-[50%] border-[1.5px] border-current",
} as const;

/** Where something stands: a word, and a mark whose shape says it again for anyone who cannot tell the colours apart. */
export const Status = ({ tone, live = false, className, children, ...props }: StatusProps) => (
  <p {...props} {...(live ? { role: "status" } : {})} className={cn("flex items-center gap-2 type-ui", TEXT[tone], className)}>
    <span aria-hidden="true" className="grid size-4 shrink-0 place-items-center">
      <span className={MARKS[tone]} />
    </span>
    <span>{children}</span>
  </p>
);
