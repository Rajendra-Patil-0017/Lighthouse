import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  applyPipelineApprovalDecision,
  authorizePipelineExecution,
  createPipeline,
  createPipelineVersion,
  executeAuthorizedPipeline,
  executePipelineWithRecovery,
  fetchPipelineDetail,
  fetchPipelineRecoveryApproval,
  fetchPipelineSchemaDrift,
  fetchPipelinesList,
  fetchPipelineVersionDetail,
  submitPipelineRecoveryDecision,
} from "@/lib/api/pipelinesClient";
import type {
  PipelineApprovalDecisionRequest,
  PipelineCreateRequest,
  PipelineVersionCreateRequest,
} from "@/lib/api/pipelinesContracts";

export const pipelinesKeys = {
  all: ["pipelines"] as const,
  list: () => [...pipelinesKeys.all, "list"] as const,
  detail: (pipelineId: string) => [...pipelinesKeys.all, "detail", pipelineId] as const,
  version: (pipelineId: string, versionId: string) =>
    [...pipelinesKeys.all, "version", pipelineId, versionId] as const,
  drift: (pipelineId: string, versionId: string, matId: string) =>
    [...pipelinesKeys.all, "drift", pipelineId, versionId, matId] as const,
  recovery: (pipelineId: string, versionId: string, recoveryId: string) =>
    [...pipelinesKeys.all, "recovery", pipelineId, versionId, recoveryId] as const,
};

export function usePipelinesList() {
  return useQuery({
    queryKey: pipelinesKeys.list(),
    queryFn: ({ signal }) => fetchPipelinesList({ limit: 50, signal }),
  });
}

export function usePipelineDetail(pipelineId: string | null) {
  return useQuery({
    queryKey: pipelinesKeys.detail(pipelineId ?? ""),
    queryFn: ({ signal }) => fetchPipelineDetail(pipelineId ?? "", signal),
    enabled: pipelineId !== null,
  });
}

export function usePipelineVersionDetail(pipelineId: string | null, versionId: string | null) {
  return useQuery({
    queryKey: pipelinesKeys.version(pipelineId ?? "", versionId ?? ""),
    queryFn: ({ signal }) =>
      fetchPipelineVersionDetail(pipelineId ?? "", versionId ?? "", signal),
    enabled: pipelineId !== null && versionId !== null,
  });
}

export function usePipelineSchemaDrift(
  pipelineId: string | null,
  versionId: string | null,
  materializationId: string | null,
  enabled: boolean,
) {
  return useQuery({
    queryKey: pipelinesKeys.drift(pipelineId ?? "", versionId ?? "", materializationId ?? ""),
    queryFn: ({ signal }) =>
      fetchPipelineSchemaDrift(pipelineId ?? "", versionId ?? "", materializationId ?? "", signal),
    enabled: enabled && pipelineId !== null && versionId !== null && materializationId !== null,
    staleTime: 0,
    retry: false,
  });
}

export function usePipelineRecoveryApproval(
  pipelineId: string | null,
  versionId: string | null,
  recoveryId: string | null,
) {
  return useQuery({
    queryKey: pipelinesKeys.recovery(pipelineId ?? "", versionId ?? "", recoveryId ?? ""),
    queryFn: ({ signal }) =>
      fetchPipelineRecoveryApproval(pipelineId ?? "", versionId ?? "", recoveryId ?? "", signal),
    enabled: pipelineId !== null && versionId !== null && recoveryId !== null,
    staleTime: 0,
    retry: false,
  });
}

export function useCreatePipelineMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (payload: PipelineCreateRequest) => createPipeline(payload),
    retry: false,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: pipelinesKeys.list() });
    },
  });
}

export function useCreatePipelineVersionMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (params: { pipelineId: string; payload: PipelineVersionCreateRequest }) =>
      createPipelineVersion(params.pipelineId, params.payload),
    retry: false,
    onSuccess: (_res, vars) => {
      void qc.invalidateQueries({ queryKey: pipelinesKeys.detail(vars.pipelineId) });
    },
  });
}

export function usePipelineApprovalMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (params: {
      pipelineId: string;
      versionId: string;
      payload: PipelineApprovalDecisionRequest;
    }) => applyPipelineApprovalDecision(params.pipelineId, params.versionId, params.payload),
    retry: false,
    onSuccess: (_res, vars) => {
      void qc.invalidateQueries({ queryKey: pipelinesKeys.detail(vars.pipelineId) });
      void qc.invalidateQueries({
        queryKey: pipelinesKeys.version(vars.pipelineId, vars.versionId),
      });
    },
  });
}

/** Single-use authorization mutation. Never cached or retried. */
export function useAuthorizePipelineMutation() {
  return useMutation({
    mutationFn: (params: {
      pipelineId: string;
      versionId: string;
      materializationId: string;
      explicitConfirmation: boolean;
    }) =>
      authorizePipelineExecution(params.pipelineId, params.versionId, {
        materialization_id: params.materializationId,
        explicit_confirmation: params.explicitConfirmation,
      }),
    retry: false,
    gcTime: 0,
  });
}

/** Single-use execution mutation. Never cached or retried. */
export function useExecutePipelineMutation() {
  return useMutation({
    mutationFn: (params: {
      pipelineId: string;
      versionId: string;
      materializationId: string;
      confirmationToken: string;
      explicitConfirmation: boolean;
    }) =>
      executeAuthorizedPipeline(params.pipelineId, params.versionId, {
        materialization_id: params.materializationId,
        confirmation_token: params.confirmationToken,
        explicit_confirmation: params.explicitConfirmation,
      }),
    retry: false,
    gcTime: 0,
  });
}

/** Explicit human-approved recovery decision mutation. Never cached or retried. */
export function useSubmitRecoveryDecisionMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (params: {
      pipelineId: string;
      versionId: string;
      payload: {
        materialization_id: string;
        proposed_mapping: Record<string, string>;
        decision: "approve" | "reject";
        explicit_confirmation: boolean;
        decided_by: string;
        decision_note: string;
        recovery_id?: string;
      };
    }) => submitPipelineRecoveryDecision(params.pipelineId, params.versionId, params.payload),
    retry: false,
    gcTime: 0,
    onSuccess: (res, vars) => {
      void qc.invalidateQueries({
        queryKey: pipelinesKeys.recovery(vars.pipelineId, vars.versionId, res.data.recovery_id),
      });
    },
  });
}

/** Single-use approved recovery execution mutation. Never cached or retried. */
export function useExecuteRecoveryMutation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (params: {
      pipelineId: string;
      versionId: string;
      payload: {
        materialization_id: string;
        recovery_id: string;
        recovery_token: string;
        proposed_mapping: Record<string, string>;
        explicit_confirmation: boolean;
      };
    }) => executePipelineWithRecovery(params.pipelineId, params.versionId, params.payload),
    retry: false,
    gcTime: 0,
    onSuccess: (_res, vars) => {
      void qc.invalidateQueries({
        queryKey: pipelinesKeys.recovery(vars.pipelineId, vars.versionId, vars.payload.recovery_id),
      });
    },
  });
}
