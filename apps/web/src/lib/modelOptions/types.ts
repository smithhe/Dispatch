import type { AgentModelOption } from "../../types";

export interface CapabilitySelectOption {
  value: string;
  label: string;
}

export interface ExtraCapabilityDimension {
  key: string;
  label: string;
  isBoolean: boolean;
  options: CapabilitySelectOption[];
}

export type CapabilityOptionSlot = "effort" | "context" | "fast" | "extra";

export interface ModelCapabilityOptionSpec {
  id: string;
  name: string;
  slot: CapabilityOptionSlot;
  defaultValue?: string;
  isBoolean: boolean;
  values: CapabilitySelectOption[];
}

export interface ParsedModelVariant {
  id: string;
  raw: AgentModelOption;
  baseId: string;
  effort?: string;
  context?: string;
  fast?: boolean;
  extras: Record<string, string>;
  hasExplicitBracketOrSuffix: boolean;
  /** Exact option-id -> value map for backend-parameterized models (`base.optionSpecs.length > 0`). */
  optionValues?: Record<string, string>;
}

export interface BaseModelGroup {
  baseId: string;
  displayName: string;
  isDefault: boolean;
  variants: ParsedModelVariant[];
  effortOptions: CapabilitySelectOption[];
  contextOptions: CapabilitySelectOption[];
  fastOptions: CapabilitySelectOption[];
  extraDimensions: ExtraCapabilityDimension[];
  /** Present when built from backend-advertised `model.options`. */
  optionSpecs: ModelCapabilityOptionSpec[];
  effortOptionId?: string;
  contextOptionId?: string;
  fastOptionId?: string;
  /** Original raw backend model for `optionSpecs`-backed models. */
  rawModel?: AgentModelOption;
}

export interface ParsedModelCatalog {
  baseModels: BaseModelGroup[];
  byBaseId: Map<string, BaseModelGroup>;
  byVariantId: Map<string, { base: BaseModelGroup; variant: ParsedModelVariant }>;
}

export type CapabilityChange =
  | { kind: "effort"; value: string }
  | { kind: "context"; value: string }
  | { kind: "fast"; value: "true" | "false" }
  | { kind: "extra"; key: string; value: string };
