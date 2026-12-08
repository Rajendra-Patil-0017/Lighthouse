import { useCallback, useMemo, useRef, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { fetchHealth, fetchReadiness, fetchSystemInfo } from "@/lib/api/client";
import { systemStatusQueryKeys } from "@/lib/query";
import { deriveFoundationStatusModel, type FoundationStatusModel } from "./statusModel";

export interface UseFoundationStatusResult extends FoundationStatusModel {
  refreshAll: () => Promise<void>;
}

export function useFoundationStatus(): UseFoundationStatusResult {
  const queryClient = useQueryClient();
  const inFlightRefresh = useRef<Promise<void> | null>(null);
  const [manualRefreshing, setManualRefreshing] = useState(false);

  const healthQuery = useQuery({
    queryKey: systemStatusQueryKeys.health,
    queryFn: ({ signal }) => fetchHealth(signal),
  });

  const readinessQuery = useQuery({
    queryKey: systemStatusQueryKeys.readiness,
    queryFn: ({ signal }) => fetchReadiness(signal),
  });

  const systemInfoQuery = useQuery({
    queryKey: systemStatusQueryKeys.systemInfo,
    queryFn: ({ signal }) => fetchSystemInfo(signal),
  });

  const refreshAll = useCallback(async () => {
    if (inFlightRefresh.current !== null) {
      return inFlightRefresh.current;
    }
    setManualRefreshing(true);
    const task = Promise.allSettled([
      queryClient.refetchQueries({ queryKey: systemStatusQueryKeys.health }),
      queryClient.refetchQueries({ queryKey: systemStatusQueryKeys.readiness }),
      queryClient.refetchQueries({ queryKey: systemStatusQueryKeys.systemInfo }),
    ])
      .then(() => undefined)
      .finally(() => {
        inFlightRefresh.current = null;
        setManualRefreshing(false);
      });

    inFlightRefresh.current = task;
    return task;
  }, [queryClient]);

  const model = useMemo(
    () =>
      deriveFoundationStatusModel(
        {
          data: healthQuery.data,
          error: healthQuery.error,
          isLoading: healthQuery.isLoading,
          isFetching: healthQuery.isFetching,
          isError: healthQuery.isError,
          dataUpdatedAt: healthQuery.dataUpdatedAt,
        },
        {
          data: readinessQuery.data,
          error: readinessQuery.error,
          isLoading: readinessQuery.isLoading,
          isFetching: readinessQuery.isFetching,
          isError: readinessQuery.isError,
          dataUpdatedAt: readinessQuery.dataUpdatedAt,
        },
        {
          data: systemInfoQuery.data,
          error: systemInfoQuery.error,
          isLoading: systemInfoQuery.isLoading,
          isFetching: systemInfoQuery.isFetching,
          isError: systemInfoQuery.isError,
          dataUpdatedAt: systemInfoQuery.dataUpdatedAt,
        },
      ),
    [
      healthQuery.data,
      healthQuery.error,
      healthQuery.isLoading,
      healthQuery.isFetching,
      healthQuery.isError,
      healthQuery.dataUpdatedAt,
      readinessQuery.data,
      readinessQuery.error,
      readinessQuery.isLoading,
      readinessQuery.isFetching,
      readinessQuery.isError,
      readinessQuery.dataUpdatedAt,
      systemInfoQuery.data,
      systemInfoQuery.error,
      systemInfoQuery.isLoading,
      systemInfoQuery.isFetching,
      systemInfoQuery.isError,
      systemInfoQuery.dataUpdatedAt,
    ],
  );

  return {
    ...model,
    isRefreshing: model.isRefreshing || manualRefreshing,
    refreshAll,
  };
}
