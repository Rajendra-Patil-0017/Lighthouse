import type { PipelineStepPayload } from "@/lib/api/pipelinesContracts";

export type SupportedStepOperation = PipelineStepPayload["configuration"]["operation"];

export interface DraftStep {
  id: string;
  operation: SupportedStepOperation;
  columnsCsv: string;
  targetColumn: string;
  renameFrom: string;
  renameTo: string;
  replaceFrom: string;
  replaceTo: string;
  missingTokensCsv: string;
  normalizeEmptyString: boolean;
  normalizeWhitespaceOnly: boolean;
  castType: "Int64" | "Decimal" | "Boolean" | "Date";
  castPrecision: string;
  castScale: string;
  dateFormat: "YYYY-MM-DD" | "DD/MM/YYYY" | "MM/DD/YYYY";
}

export function defaultDraftStep(index: number): DraftStep {
  return {
    id: `step_${String(index + 1)}`,
    operation: "trim_whitespace",
    columnsCsv: "",
    targetColumn: "",
    renameFrom: "",
    renameTo: "",
    replaceFrom: "",
    replaceTo: "",
    missingTokensCsv: "N/A,NA,null",
    normalizeEmptyString: false,
    normalizeWhitespaceOnly: false,
    castType: "Int64",
    castPrecision: "18",
    castScale: "2",
    dateFormat: "YYYY-MM-DD",
  };
}

export function buildStepPayload(step: DraftStep, index: number): PipelineStepPayload {
  let parameters: Record<string, unknown>;
  switch (step.operation) {
    case "trim_whitespace": {
      const cols = step.columnsCsv
        .split(",")
        .map((c) => c.trim())
        .filter(Boolean);
      parameters = { columns: cols };
      break;
    }
    case "rename_columns":
      parameters = { renames: [{ source: step.renameFrom.trim(), target: step.renameTo.trim() }] };
      break;
    case "replace_values":
      parameters = {
        column: step.targetColumn.trim(),
        replacements: [{ from: step.replaceFrom, to: step.replaceTo }],
      };
      break;
    case "normalize_missing_values": {
      const markers = step.missingTokensCsv
        .split(",")
        .map((m) => m.trim())
        .filter(Boolean);
      parameters = {
        column: step.targetColumn.trim(),
        exact_markers: markers,
        normalize_empty_string: step.normalizeEmptyString,
        normalize_whitespace_only: step.normalizeWhitespaceOnly,
      };
      break;
    }
    case "cast_column":
      if (step.castType === "Decimal") {
        parameters = {
          column: step.targetColumn.trim(),
          target_type: "Decimal",
          precision: Number(step.castPrecision),
          scale: Number(step.castScale),
        };
      } else if (step.castType === "Date") {
        parameters = {
          column: step.targetColumn.trim(),
          target_type: "Date",
          date_format: step.dateFormat,
        };
      } else {
        parameters = {
          column: step.targetColumn.trim(),
          target_type: step.castType,
        };
      }
      break;
    case "remove_exact_duplicates":
      parameters = {
        comparison: "full_row_exact",
        retention: "first_input_occurrence",
      };
      break;
  }

  return {
    step_index: index,
    step_id: step.id.trim() || `step_${String(index + 1)}`,
    configuration: {
      config_version: "transformation_configuration_v1",
      operation: step.operation,
      parameters,
    },
  };
}
