import { QueryClient } from "@tanstack/react-query";

export const systemStatusQueryKeys = {
  all: ["lighthouse", "foundation"] as const,
  health: ["lighthouse", "foundation", "health"] as const,
  readiness: ["lighthouse", "foundation", "readiness"] as const,
  systemInfo: ["lighthouse", "foundation", "system-info"] as const,
};

export function createLighthouseQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        // Avoid aggressive retries against a stopped local server; fail fast and surface Retry.
        retry: false,
        refetchOnWindowFocus: false,
        refetchOnReconnect: true,
        staleTime: 15_000,
        gcTime: 5 * 60_000,
      },
    },
  });
}
