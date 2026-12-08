import * as TooltipPrimitive from "@radix-ui/react-tooltip";
import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

export const TooltipProvider = TooltipPrimitive.Provider;

export function SimpleTooltip({
  content,
  children,
  enabled = true,
  side = "right",
}: {
  content: string;
  children: ReactNode;
  enabled?: boolean;
  side?: "top" | "right" | "bottom" | "left";
}) {
  if (!enabled) {
    return <>{children}</>;
  }
  return (
    <TooltipPrimitive.Root delayDuration={200}>
      <TooltipPrimitive.Trigger asChild>{children}</TooltipPrimitive.Trigger>
      <TooltipPrimitive.Portal>
        <TooltipPrimitive.Content
          side={side}
          sideOffset={8}
          className={cn(
            "z-50 rounded-[6px] border border-[var(--border-strong)] bg-[var(--bg-surface-elevated)] px-2.5 py-1 text-[12px] font-medium text-[var(--text-primary)] shadow-sm",
          )}
        >
          {content}
        </TooltipPrimitive.Content>
      </TooltipPrimitive.Portal>
    </TooltipPrimitive.Root>
  );
}
