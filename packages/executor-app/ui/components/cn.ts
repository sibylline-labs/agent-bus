import { type ClassValue, clsx } from "clsx";
import { extendTailwindMerge } from "tailwind-merge";
import { easings, radii, shadows, typeRoles, widths } from "@sibylline-labs/ui/tokens";

/**
 * Joins classes, and where two set the same property keeps the last. The theme's own names are registered from the tokens:
 * unregistered, `text-ui` reads as a colour, and `text-ui text-ink` silently loses one of the two.
 */
const merge = extendTailwindMerge({
  extend: {
    theme: {
      text: Object.keys(typeRoles),
      font: ["display", "sans", "mono"],
      shadow: [...Object.keys(shadows), "action", "action-2"],
      radius: Object.keys(radii),
      ease: Object.keys(easings),
      container: Object.keys(widths),
    },
  },
});

export const cn = (...classes: ClassValue[]): string => merge(clsx(classes));

/** A part's props with a plain class. The parts also take a function of their state, which cannot be merged with ours. */
export type Styled<Props> = Omit<Props, "className"> & { readonly className?: string | undefined };
