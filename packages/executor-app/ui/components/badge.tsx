import { cva, type VariantProps } from "class-variance-authority";
import type { ComponentProps } from "react";
import { cn } from "./cn.js";

const badge = cva(
  "inline-flex max-w-full items-center gap-1.5 rounded-xs border bg-sunken px-2 py-0.5 type-note font-medium tabular-nums [&_svg]:size-3.5 [&_svg]:shrink-0",
  {
    variants: {
      tone: {
        neutral: "border-hairline-strong text-ink-2",
        accent: "border-accent text-accent",
        ok: "border-ok text-ok",
        warn: "border-warn text-warn",
        danger: "border-danger text-danger",
      },
    },
    defaultVariants: { tone: "neutral" },
  },
);

export interface BadgeProps extends ComponentProps<"span">, VariantProps<typeof badge> {}

/** A fact about the thing beside it: a code, a count, a class. For where something stands, use `Status`. */
export const Badge = ({ tone, className, ...props }: BadgeProps) => <span {...props} className={cn(badge({ tone }), className)} />;
