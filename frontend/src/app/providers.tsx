import { QueryClientProvider, type QueryClient } from "@tanstack/react-query";
import { useState, type ReactNode } from "react";
import { ApplicationErrorBoundary } from "@/components/states/StatePrimitives";
import { TooltipProvider } from "@/components/ui/Tooltip";
import { createLighthouseQueryClient } from "@/lib/query";
import { ThemeProvider } from "@/lib/theme";

export function AppProviders({
  children,
  queryClient,
}: {
  children: ReactNode;
  queryClient?: QueryClient;
}) {
  const [defaultClient] = useState(() => createLighthouseQueryClient());

  return (
    <ApplicationErrorBoundary>
      <ThemeProvider>
        <QueryClientProvider client={queryClient ?? defaultClient}>
          <TooltipProvider>{children}</TooltipProvider>
        </QueryClientProvider>
      </ThemeProvider>
    </ApplicationErrorBoundary>
  );
}
