import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { LighthouseApiError } from "@/lib/api/client";
import {
  executeSafeDatasetDeletion,
  fetchConnectorInfo,
  fetchDatasetDeletionPlan,
  fetchDatasetDetail,
  fetchDatasetsRegistry,
  fetchDatasetSnapshots,
  fetchMaterializationPreview,
  fetchMaterializationSchema,
  fetchProfileAssessments,
  fetchProfileDetail,
  fetchProfilingHistory,
  fetchQualityAssessmentObservations,
  fetchQualityAssessmentOutcomes,
  fetchQualityAssessmentSummary,
  ingestSourceFile,
  materializeSnapshot,
  runMaterializationProfile,
  runProfileQualityAssessment,
} from "@/lib/api/datasetsClient";
import type { MaterializeSnapshotRequest } from "@/lib/api/datasetsContracts";

export const datasetsKeys = {
  all: ["datasets"] as const,
  registry: () => [...datasetsKeys.all, "registry"] as const,
  detail: (datasetId: string) => [...datasetsKeys.all, "detail", datasetId] as const,
  snapshots: (datasetId: string) => [...datasetsKeys.all, "snapshots", datasetId] as const,
  connectorInfo: (snapshotId: string) => [...datasetsKeys.all, "connector", snapshotId] as const,
  schema: (matId: string) => [...datasetsKeys.all, "schema", matId] as const,
  preview: (matId: string, offset: number, limit: number) =>
    [...datasetsKeys.all, "preview", matId, offset, limit] as const,
  profiles: (matId: string) => [...datasetsKeys.all, "profiles", matId] as const,
  profileDetail: (profileId: string) => [...datasetsKeys.all, "profileDetail", profileId] as const,
  assessments: (profileId: string) => [...datasetsKeys.all, "assessments", profileId] as const,
  assessmentSummary: (assessmentId: string) =>
    [...datasetsKeys.all, "assessmentSummary", assessmentId] as const,
  assessmentObservations: (
    assessmentId: string,
    offset: number,
    scope: string,
    availability: string,
    columnName: string,
  ) =>
    [
      ...datasetsKeys.all,
      "assessmentObservations",
      assessmentId,
      offset,
      scope,
      availability,
      columnName,
    ] as const,
  assessmentOutcomes: (
    assessmentId: string,
    offset: number,
    status: string,
    severity: string,
  ) =>
    [...datasetsKeys.all, "assessmentOutcomes", assessmentId, offset, status, severity] as const,
  deletionPlan: (datasetId: string) => [...datasetsKeys.all, "deletionPlan", datasetId] as const,
};

export function useDatasetsRegistry() {
  return useQuery({
    queryKey: datasetsKeys.registry(),
    queryFn: ({ signal }) => fetchDatasetsRegistry({ limit: 50, signal }),
  });
}

export function useDatasetDetail(datasetId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.detail(datasetId ?? ""),
    queryFn: ({ signal }) => fetchDatasetDetail(datasetId ?? "", signal),
    enabled: datasetId !== null,
  });
}

export function useDatasetSnapshots(datasetId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.snapshots(datasetId ?? ""),
    queryFn: ({ signal }) => fetchDatasetSnapshots(datasetId ?? "", signal),
    enabled: datasetId !== null,
  });
}

export function useConnectorInfo(snapshotId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.connectorInfo(snapshotId ?? ""),
    queryFn: ({ signal }) => fetchConnectorInfo(snapshotId ?? "", signal),
    enabled: snapshotId !== null,
    // Retry narrowly on transient workspace-lock contention only; never retry other 409/4xx errors.
    retry: (failureCount, error) =>
      failureCount < 2 &&
      error instanceof LighthouseApiError &&
      error.httpStatus === 409 &&
      error.errorCode === "CONNECTOR_BUSY",
    retryDelay: (attemptIndex) => Math.min(250 * (attemptIndex + 1), 750),
  });
}

export function useMaterializationSchema(materializationId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.schema(materializationId ?? ""),
    queryFn: ({ signal }) => fetchMaterializationSchema(materializationId ?? "", signal),
    enabled: materializationId !== null,
  });
}

export function useMaterializationPreview(
  materializationId: string | null,
  offset: number,
  limit: number,
) {
  return useQuery({
    queryKey: datasetsKeys.preview(materializationId ?? "", offset, limit),
    queryFn: ({ signal }) =>
      fetchMaterializationPreview({
        materializationId: materializationId ?? "",
        offset,
        limit,
        signal,
      }),
    enabled: materializationId !== null,
  });
}

export function useProfilingHistory(materializationId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.profiles(materializationId ?? ""),
    queryFn: ({ signal }) => fetchProfilingHistory(materializationId ?? "", signal),
    enabled: materializationId !== null,
  });
}

export function useProfileDetail(profileId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.profileDetail(profileId ?? ""),
    queryFn: ({ signal }) => fetchProfileDetail(profileId ?? "", signal),
    enabled: profileId !== null,
  });
}

export function useDeletionPlan(datasetId: string | null, enabled: boolean) {
  return useQuery({
    queryKey: datasetsKeys.deletionPlan(datasetId ?? ""),
    queryFn: ({ signal }) => fetchDatasetDeletionPlan(datasetId ?? "", signal),
    enabled: datasetId !== null && enabled,
    staleTime: 0,
  });
}

export function useIngestDatasetMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (params: { file: File; datasetName: string }) => ingestSourceFile(params),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: datasetsKeys.registry() });
    },
  });
}

export function useMaterializeSnapshotMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (params: { snapshotId: string; payload: MaterializeSnapshotRequest }) =>
      materializeSnapshot(params.snapshotId, params.payload),
    onSuccess: (res) => {
      const dsId = res.data.dataset_id;
      void qc.invalidateQueries({ queryKey: datasetsKeys.registry() });
      void qc.invalidateQueries({ queryKey: datasetsKeys.detail(dsId) });
      void qc.invalidateQueries({ queryKey: datasetsKeys.snapshots(dsId) });
    },
  });
}

export function useRunProfileMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (materializationId: string) => runMaterializationProfile(materializationId),
    onSuccess: (res) => {
      void qc.invalidateQueries({ queryKey: datasetsKeys.profiles(res.data.materialization_id) });
    },
  });
}

export function useProfileAssessments(profileId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.assessments(profileId ?? ""),
    queryFn: ({ signal }) => fetchProfileAssessments(profileId ?? "", signal),
    enabled: profileId !== null,
  });
}

export function useQualityAssessmentSummary(assessmentId: string | null) {
  return useQuery({
    queryKey: datasetsKeys.assessmentSummary(assessmentId ?? ""),
    queryFn: ({ signal }) => fetchQualityAssessmentSummary(assessmentId ?? "", signal),
    enabled: assessmentId !== null,
  });
}

export function useQualityAssessmentObservations(params: {
  assessmentId: string | null;
  limit?: number;
  offset: number;
  scope: string;
  availability: string;
  columnName: string;
}) {
  return useQuery({
    queryKey: datasetsKeys.assessmentObservations(
      params.assessmentId ?? "",
      params.offset,
      params.scope,
      params.availability,
      params.columnName,
    ),
    queryFn: ({ signal }) =>
      fetchQualityAssessmentObservations({
        assessmentId: params.assessmentId ?? "",
        limit: params.limit ?? 25,
        offset: params.offset,
        ...(params.scope ? { scope: params.scope } : {}),
        ...(params.availability ? { availability: params.availability } : {}),
        ...(params.columnName ? { columnName: params.columnName } : {}),
        signal,
      }),
    enabled: params.assessmentId !== null,
  });
}

export function useQualityAssessmentOutcomes(params: {
  assessmentId: string | null;
  limit?: number;
  offset: number;
  status: string;
  severity: string;
}) {
  return useQuery({
    queryKey: datasetsKeys.assessmentOutcomes(
      params.assessmentId ?? "",
      params.offset,
      params.status,
      params.severity,
    ),
    queryFn: ({ signal }) =>
      fetchQualityAssessmentOutcomes({
        assessmentId: params.assessmentId ?? "",
        limit: params.limit ?? 25,
        offset: params.offset,
        ...(params.status ? { status: params.status } : {}),
        ...(params.severity ? { severity: params.severity } : {}),
        signal,
      }),
    enabled: params.assessmentId !== null,
  });
}

export function useRunQualityAssessmentMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (profileId: string) => runProfileQualityAssessment(profileId),
    onSuccess: (res) => {
      void qc.invalidateQueries({ queryKey: datasetsKeys.assessments(res.data.profile_id) });
    },
  });
}

export function useDeleteDatasetMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (params: { datasetId: string; planFingerprint: string }) =>
      executeSafeDatasetDeletion(params),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: datasetsKeys.registry() });
    },
  });
}
