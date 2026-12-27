import type {
  AgentModelCapabilityOption,
  AgentModelOption,
} from "../types";

const KNOWN_EFFORT_ORDER = [
  "",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
  "ultra",
  "persistent",
] as const;

const KNOWN_EFFORT_SET = new Set<string>([
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
  "ultra",
  "persistent",
]);

const EFFORT_KEYS = new Set([
  "effort",
  "reasoning_effort",
  "reasoningeffort",
  "reasoning",
  "thought_level",
  "thoughtlevel",
]);
const CONTEXT_KEYS = new Set(["context", "context_window", "contextwindow"]);
const FAST_KEYS = new Set(["fast", "fast_mode", "fastmode"]);

const BRACKET_ID_RE = /^([^\[\]]+)\[([^\]]+)\]$/;
const EFFORT_SUFFIX_RE = /^(.+)-(minimal|low|medium|high|xhigh|max)$/i;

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

function normalizeParamKey(key: string): string {
  return key.trim().toLowerCase();
}

function parseBooleanValue(raw: string): boolean | undefined {
  const lower = raw.trim().toLowerCase();
  if (lower === "true" || lower === "1" || lower === "on" || lower === "yes") {
    return true;
  }
  if (lower === "false" || lower === "0" || lower === "off" || lower === "no") {
    return false;
  }
  return undefined;
}

/**
 * Strictly parses `base[k1=v1,k2=v2]` into `{ baseId, pairs }`.
 * Returns `{ baseId: raw, pairs: [] }` for plain IDs or bare bracket modifiers like `claude[1m]`.
 */
export function parseParameterizedModelId(raw: string): {
  baseId: string;
  pairs: Array<[string, string]>;
} {
  const trimmed = raw.trim();
  const match = trimmed.match(BRACKET_ID_RE);
  if (!match) {
    return { baseId: trimmed, pairs: [] };
  }
  const baseId = match[1]!.trim();
  const inside = match[2]!;
  if (!baseId || /\s/.test(baseId) || !inside) {
    return { baseId: trimmed, pairs: [] };
  }
  const tokens = inside.split(",");
  const pairs: Array<[string, string]> = [];
  for (const rawToken of tokens) {
    if (!rawToken || /\s/.test(rawToken)) {
      return { baseId: trimmed, pairs: [] };
    }
    const eqIdx = rawToken.indexOf("=");
    if (eqIdx <= 0) {
      return { baseId: trimmed, pairs: [] };
    }
    const key = rawToken.slice(0, eqIdx);
    const val = rawToken.slice(eqIdx + 1);
    if (!key || !val || key.includes("=")) {
      return { baseId: trimmed, pairs: [] };
    }
    pairs.push([key, val]);
  }
  if (pairs.length === 0) {
    return { baseId: trimmed, pairs: [] };
  }
  return { baseId, pairs };
}

export function formatEffortLabel(value: string): string {
  const lower = value.trim().toLowerCase();
  if (!lower) return "Default";
  switch (lower) {
    case "minimal":
      return "Minimal";
    case "low":
      return "Low";
    case "medium":
      return "Medium";
    case "high":
      return "High";
    case "xhigh":
      return "XHigh";
    case "max":
      return "Max";
    case "ultra":
      return "Ultra";
    case "persistent":
      return "Persistent";
    default:
      return lower.charAt(0).toUpperCase() + lower.slice(1);
  }
}

export function formatContextWindowLabel(value: string): string {
  const trimmed = value.trim();
  if (!trimmed) return "Default";
  const match = trimmed.match(/^(\d+(?:\.\d+)?)([km])$/i);
  if (match) {
    const num = match[1]!;
    const unit = match[2]!.toLowerCase();
    return unit === "m" ? `${num}M` : `${num}k`;
  }
  return trimmed;
}

function parseContextTokens(value: string): number {
  const trimmed = value.trim().toLowerCase();
  if (!trimmed) return -1;
  const match = trimmed.match(/^(\d+(?:\.\d+)?)([km])?$/);
  if (!match) return Number.MAX_SAFE_INTEGER;
  const num = Number.parseFloat(match[1]!);
  const unit = match[2];
  if (unit === "m") return num * 1_000_000;
  if (unit === "k") return num * 1_000;
  return num;
}

export function formatCapabilityKeyLabel(key: string): string {
  const spaced = key
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/[_-]+/g, " ")
    .trim();
  if (!spaced) return "Option";
  return spaced
    .split(/\s+/)
    .map((word) => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase())
    .join(" ");
}

export function formatCapabilityValueLabel(
  value: string,
  isBoolean = false,
): string {
  if (!value) return "Default";
  if (isBoolean) {
    return value === "true" ? "On" : "Off";
  }
  const spaced = value
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/[_-]+/g, " ")
    .trim();
  return spaced
    .split(/\s+/)
    .map((word) => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase())
    .join(" ");
}

function looksLikeCapabilityAnnotation(
  content: string,
  knownValues: Set<string>,
): boolean {
  const tokens = content
    .split(/[,;/·]+/)
    .map((t) => t.trim().toLowerCase())
    .filter(Boolean);
  if (tokens.length === 0) return false;
  return tokens.every((token) => {
    if (token.includes("=")) {
      const [k] = token.split("=");
      return Boolean(k && k.trim().length > 0);
    }
    if (knownValues.has(token)) return true;
    if (KNOWN_EFFORT_SET.has(token)) return true;
    if (/^\d+(?:\.\d+)?[km](?:\s+context)?$/.test(token)) return true;
    if (
      token === "fast" ||
      token === "fast mode" ||
      token === "standard" ||
      token === "thinking" ||
      token === "no thinking" ||
      token === "default"
    ) {
      return true;
    }
    if (
      /^(minimal|low|medium|high|xhigh|max|ultra|persistent)\s+effort$/.test(
        token,
      )
    ) {
      return true;
    }
    return false;
  });
}

function parenContainsEffortAnnotation(
  content: string,
  effortSuffix?: string,
): boolean {
  const tokens = content
    .split(/[,;/·]+/)
    .map((t) => t.trim().toLowerCase())
    .filter(Boolean);
  const effortLower = effortSuffix?.toLowerCase();
  return tokens.some((token) => {
    if (effortLower && token === effortLower) return true;
    if (KNOWN_EFFORT_SET.has(token)) return true;
    if (
      /^(minimal|low|medium|high|xhigh|max|ultra|persistent)\s+effort$/.test(
        token,
      )
    ) {
      return true;
    }
    if (token.includes("=")) {
      const [k] = token.split("=");
      if (k && EFFORT_KEYS.has(normalizeParamKey(k))) return true;
    }
    return false;
  });
}

function cleanBaseDisplayName(
  rawDisplayName: string,
  baseId: string,
  effortSuffix?: string,
  knownValues: Set<string> = new Set(),
): string {
  let name = rawDisplayName.trim();
  if (!name) return baseId;

  // Strip trailing bracket parameter block, e.g. "Grok 4.6 [effort=high,fast=true]".
  name = name.replace(/\s*\[[^\]]+\]\s*$/, "").trim();

  // Strip trailing parenthetical capability summary if it only describes capabilities.
  // Only mark `strippedEffortParen` when the parenthetical itself contained an effort/thought-level
  // label so e.g. `"Gemini 4 Neon High (1M)"` still strips trailing `High`.
  let strippedEffortParen = false;
  const parenMatch = name.match(/^(.*?)\s*\(([^()]+)\)\s*$/);
  if (parenMatch) {
    const candidateBase = parenMatch[1]!.trim();
    const parenContent = parenMatch[2]!.trim();
    if (
      candidateBase &&
      (looksLikeCapabilityAnnotation(parenContent, knownValues) ||
        (effortSuffix &&
          parenContent.toLowerCase() === effortSuffix.toLowerCase()))
    ) {
      name = candidateBase;
      if (parenContainsEffortAnnotation(parenContent, effortSuffix)) {
        strippedEffortParen = true;
      }
    }
  }

  // Strip trailing effort suffix word for effort-suffixed variants (e.g. "Gemini 4 Neon High" or "Gemini 4 Neon - XHigh").
  if (effortSuffix && !strippedEffortParen) {
    const suffixRe = new RegExp(
      `(?:\\s+[-–—·]\\s*|\\s+|[-–—·]\\s*)${effortSuffix}\\s*$`,
      "i",
    );
    const stripped = name.replace(suffixRe, "").trim();
    if (stripped) {
      name = stripped;
    }
  }

  return name || baseId;
}

function classifyBackendOptionSlot(
  opt: AgentModelCapabilityOption,
  usedSlots: Set<CapabilityOptionSlot>,
): CapabilityOptionSlot {
  const catLower = (opt.category ?? "").trim().toLowerCase();
  const idLower = normalizeParamKey(opt.id);

  if (
    !usedSlots.has("effort") &&
    (catLower === "thought_level" || EFFORT_KEYS.has(idLower))
  ) {
    return "effort";
  }
  if (
    !usedSlots.has("context") &&
    (catLower === "context_window" || CONTEXT_KEYS.has(idLower))
  ) {
    return "context";
  }
  if (
    !usedSlots.has("fast") &&
    (catLower === "fast_mode" || FAST_KEYS.has(idLower))
  ) {
    const vals = opt.values ?? [];
    const allBool =
      vals.length > 0 &&
      vals.every((v) => parseBooleanValue(v.value) !== undefined);
    if (allBool) {
      return "fast";
    }
  }
  return "extra";
}

export function serializeParameterizedModelId(
  base: BaseModelGroup,
  optionValues: Record<string, string>,
): string {
  if (base.optionSpecs.length === 0) {
    return base.baseId;
  }
  const pairs: string[] = [];
  for (const spec of base.optionSpecs) {
    const val = optionValues[spec.id];
    if (val !== undefined && val !== "") {
      pairs.push(`${spec.id}=${val}`);
    }
  }
  if (pairs.length === 0) {
    return base.baseId;
  }
  return `${base.baseId}[${pairs.join(",")}]`;
}

function buildVariantFromOptionValues(
  base: BaseModelGroup,
  optionValues: Record<string, string>,
  overrideId?: string,
): ParsedModelVariant {
  const extras: Record<string, string> = {};
  let effort: string | undefined;
  let context: string | undefined;
  let fast: boolean | undefined;

  for (const spec of base.optionSpecs) {
    const val = optionValues[spec.id];
    if (val === undefined) continue;
    switch (spec.slot) {
      case "effort":
        effort = val;
        break;
      case "context":
        context = val;
        break;
      case "fast":
        fast = parseBooleanValue(val) ?? false;
        break;
      case "extra":
        extras[spec.id] = val;
        break;
    }
  }

  const id = overrideId ?? serializeParameterizedModelId(base, optionValues);
  return {
    id,
    raw: base.rawModel ?? {
      id: base.baseId,
      display_name: base.displayName,
      is_default: base.isDefault,
    },
    baseId: base.baseId,
    effort,
    context,
    fast,
    extras,
    hasExplicitBracketOrSuffix: id !== base.baseId,
    optionValues: { ...optionValues },
  };
}

function buildBackendOptionsGroup(model: AgentModelOption): BaseModelGroup {
  const baseId = model.id.trim();
  const displayName = (model.display_name ?? "").trim() || baseId;
  const rawOptions = model.options ?? [];

  const usedSlots = new Set<CapabilityOptionSlot>();
  const optionSpecs: ModelCapabilityOptionSpec[] = [];
  let effortOptions: CapabilitySelectOption[] = [];
  let contextOptions: CapabilitySelectOption[] = [];
  let fastOptions: CapabilitySelectOption[] = [];
  const extraDimensions: ExtraCapabilityDimension[] = [];
  let effortOptionId: string | undefined;
  let contextOptionId: string | undefined;
  let fastOptionId: string | undefined;

  for (const opt of rawOptions) {
    const optId = opt.id.trim();
    const validValues = (opt.values ?? []).filter((v) =>
      Boolean(v.value?.trim()),
    );
    if (!optId || validValues.length === 0) continue;
    const slot = classifyBackendOptionSlot(opt, usedSlots);
    if (slot !== "extra") {
      usedSlots.add(slot);
    }

    const isBoolean =
      slot === "fast" ||
      validValues.every((v) => parseBooleanValue(v.value) !== undefined);

    const choices: CapabilitySelectOption[] = validValues.map((choice) => {
      const normalizedValue =
        slot === "fast"
          ? String(parseBooleanValue(choice.value) ?? false)
          : choice.value.trim();
      const label =
        (choice.label ?? "").trim() ||
        (slot === "effort"
          ? formatEffortLabel(normalizedValue)
          : slot === "context"
            ? formatContextWindowLabel(normalizedValue)
            : formatCapabilityValueLabel(normalizedValue, isBoolean));
      return { value: normalizedValue, label };
    });

    const normalizedDefault = (() => {
      const rawDef = (opt.default_value ?? "").trim();
      if (!rawDef) return undefined;
      if (slot === "fast") {
        const b = parseBooleanValue(rawDef);
        if (b !== undefined) {
          const s = String(b);
          if (choices.some((c) => c.value === s)) return s;
        }
      }
      const exact = choices.find((c) => c.value === rawDef);
      if (exact) return exact.value;
      const ci = choices.find(
        (c) => c.value.toLowerCase() === rawDef.toLowerCase(),
      );
      return ci?.value;
    })();

    const spec: ModelCapabilityOptionSpec = {
      id: optId,
      name: (opt.name ?? "").trim() || formatCapabilityKeyLabel(optId),
      slot,
      defaultValue: normalizedDefault,
      isBoolean,
      values: choices,
    };
    optionSpecs.push(spec);

    if (slot === "effort") {
      effortOptionId = optId;
      effortOptions = choices;
    } else if (slot === "context") {
      contextOptionId = optId;
      contextOptions = choices;
    } else if (slot === "fast") {
      fastOptionId = optId;
      fastOptions =
        choices.length === 1
          ? choices.map((c) => ({
              value: c.value,
              label:
                c.value === "true" ? "On (only option)" : "Off (only option)",
            }))
          : choices;
    } else {
      extraDimensions.push({
        key: optId,
        label: spec.name,
        isBoolean,
        options:
          isBoolean && choices.length === 1
            ? choices.map((c) => ({
                value: c.value,
                label:
                  c.value === "true" ? "On (only option)" : "Off (only option)",
              }))
            : choices,
      });
    }
  }

  const group: BaseModelGroup = {
    baseId,
    displayName,
    isDefault: Boolean(model.is_default),
    variants: [],
    effortOptions,
    contextOptions,
    fastOptions,
    extraDimensions,
    optionSpecs,
    effortOptionId,
    contextOptionId,
    fastOptionId,
    rawModel: model,
  };

  group.variants = [pickDefaultVariantForBase(group)];
  return group;
}

interface RawParsedEntry {
  raw: AgentModelOption;
  baseId: string;
  effort?: string;
  context?: string;
  fast?: boolean;
  extras: Record<string, string>;
  hasExplicitBracketOrSuffix: boolean;
  effortSuffix?: string;
}

/**
 * Parses a flat list of discovered harness models into structured Base Models
 * and their selectable capability options/variants.
 *
 * - Models carrying backend-provided `model.options` are parsed directly from
 *   those structured option schemas (Cursor `cursor/list_available_models`, Codex
 *   `model/list`) and serialize deterministically to `base[id1=val1,id2=val2,...]`.
 * - Models without `model.options` fall back to bracket-parameterized variant
 *   grouping and Antigravity effort-suffix grouping, always resolving back to
 *   exact discovered `model.id` strings.
 */
export function parseModelCatalog(
  models: readonly AgentModelOption[],
): ParsedModelCatalog {
  const baseModels: BaseModelGroup[] = [];
  const byBaseId = new Map<string, BaseModelGroup>();
  const byVariantId = new Map<
    string,
    { base: BaseModelGroup; variant: ParsedModelVariant }
  >();

  // Preserve original discovery ordering across both backend-option models and legacy flat models.
  type SlotItem =
    | { kind: "backend_options"; model: AgentModelOption }
    | { kind: "legacy_placeholder"; baseId: string };

  const legacyModels: AgentModelOption[] = [];
  const backendModels: AgentModelOption[] = [];
  const orderedIds: Array<{
    kind: "backend" | "legacy";
    model: AgentModelOption;
  }> = [];

  for (const model of models) {
    const hasValidBackendOption = Boolean(
      model.options?.some(
        (opt) =>
          Boolean(opt.id?.trim()) &&
          Boolean(opt.values?.some((choice) => Boolean(choice.value?.trim()))),
      ),
    );
    if (hasValidBackendOption) {
      backendModels.push(model);
      orderedIds.push({ kind: "backend", model });
    } else {
      legacyModels.push(model);
      orderedIds.push({ kind: "legacy", model });
    }
  }

  // Build backend-option groups keyed by baseId.
  const backendGroupsByBaseId = new Map<string, BaseModelGroup>();
  for (const model of backendModels) {
    const group = buildBackendOptionsGroup(model);
    if (!backendGroupsByBaseId.has(group.baseId)) {
      backendGroupsByBaseId.set(group.baseId, group);
    }
  }

  // Pass 1 (legacy models): Identify bracket-parameterized models and potential effort-suffixed stems.
  const suffixStemCounts = new Map<string, number>();
  const parsedPreliminary: Array<
    | {
        kind: "bracket";
        raw: AgentModelOption;
        baseId: string;
        effort?: string;
        context?: string;
        fast?: boolean;
        extras: Record<string, string>;
      }
    | {
        kind: "plain";
        raw: AgentModelOption;
        suffixStem?: string;
        suffixEffort?: string;
      }
  > = [];

  for (const model of legacyModels) {
    const trimmedId = model.id.trim();
    const bracketMatch = trimmedId.match(BRACKET_ID_RE);
    if (bracketMatch) {
      const baseId = bracketMatch[1]!.trim();
      const paramList = bracketMatch[2]!
        .split(",")
        .map((t) => t.trim())
        .filter(Boolean);
      let allValid = paramList.length > 0;
      let effort: string | undefined;
      let context: string | undefined;
      let fast: boolean | undefined;
      const extras: Record<string, string> = {};

      for (const pair of paramList) {
        const eqIdx = pair.indexOf("=");
        if (eqIdx <= 0) {
          allValid = false;
          break;
        }
        const rawKey = pair.slice(0, eqIdx).trim();
        const rawVal = pair.slice(eqIdx + 1).trim();
        if (!rawKey || !rawVal) {
          allValid = false;
          break;
        }
        const keyLower = normalizeParamKey(rawKey);
        if (EFFORT_KEYS.has(keyLower)) {
          effort = rawVal.toLowerCase();
        } else if (CONTEXT_KEYS.has(keyLower)) {
          context = rawVal.toLowerCase();
        } else if (FAST_KEYS.has(keyLower)) {
          const parsedBool = parseBooleanValue(rawVal);
          if (parsedBool !== undefined) {
            fast = parsedBool;
          } else {
            extras[keyLower] = rawVal;
          }
        } else {
          extras[keyLower] = rawVal;
        }
      }

      if (allValid) {
        parsedPreliminary.push({
          kind: "bracket",
          raw: model,
          baseId,
          effort,
          context,
          fast,
          extras,
        });
      } else {
        parsedPreliminary.push({
          kind: "plain",
          raw: model,
        });
      }
    } else {
      const suffixMatch = trimmedId.match(EFFORT_SUFFIX_RE);
      if (suffixMatch) {
        const stem = suffixMatch[1]!;
        const effortToken = suffixMatch[2]!.toLowerCase();
        const stemKey = stem.toLowerCase();
        suffixStemCounts.set(stemKey, (suffixStemCounts.get(stemKey) ?? 0) + 1);
        parsedPreliminary.push({
          kind: "plain",
          raw: model,
          suffixStem: stem,
          suffixEffort: effortToken,
        });
      } else {
        parsedPreliminary.push({
          kind: "plain",
          raw: model,
        });
      }
    }
  }

  // Pass 2 (legacy models): Materialize entries, only grouping effort-suffixed models when 2+ share a stem.
  const entriesByBaseId = new Map<string, RawParsedEntry[]>();
  const legacyRawToBaseId = new Map<AgentModelOption, string>();

  for (const item of parsedPreliminary) {
    let entry: RawParsedEntry;
    if (item.kind === "bracket") {
      entry = {
        raw: item.raw,
        baseId: item.baseId,
        effort: item.effort,
        context: item.context,
        fast: item.fast,
        extras: item.extras,
        hasExplicitBracketOrSuffix: true,
      };
    } else if (
      item.suffixStem &&
      item.suffixEffort &&
      (suffixStemCounts.get(item.suffixStem.toLowerCase()) ?? 0) >= 2
    ) {
      entry = {
        raw: item.raw,
        baseId: item.suffixStem,
        effort: item.suffixEffort,
        extras: {},
        hasExplicitBracketOrSuffix: true,
        effortSuffix: item.suffixEffort,
      };
    } else {
      entry = {
        raw: item.raw,
        baseId: item.raw.id.trim(),
        extras: {},
        hasExplicitBracketOrSuffix: false,
      };
    }

    legacyRawToBaseId.set(entry.raw, entry.baseId);
    if (!entriesByBaseId.has(entry.baseId)) {
      entriesByBaseId.set(entry.baseId, []);
    }
    entriesByBaseId.get(entry.baseId)!.push(entry);
  }

  // Pass 3 (legacy models): Build legacy BaseModelGroups.
  const legacyGroupsByBaseId = new Map<string, BaseModelGroup>();
  for (const [baseId, rawEntries] of entriesByBaseId.entries()) {
    if (backendGroupsByBaseId.has(baseId)) {
      continue;
    }
    const hasEffort = rawEntries.some((e) => e.effort !== undefined);
    const hasContext = rawEntries.some((e) => e.context !== undefined);
    const hasFast = rawEntries.some((e) => e.fast !== undefined);

    const extraKeys: string[] = [];
    const extraKeySeen = new Set<string>();
    const extraExplicitValues = new Map<string, Set<string>>();
    for (const e of rawEntries) {
      for (const [k, v] of Object.entries(e.extras)) {
        if (!extraKeySeen.has(k)) {
          extraKeySeen.add(k);
          extraKeys.push(k);
          extraExplicitValues.set(k, new Set());
        }
        extraExplicitValues.get(k)!.add(v.toLowerCase());
      }
    }

    const extraIsBoolean = new Map<string, boolean>();
    for (const k of extraKeys) {
      const vals = Array.from(extraExplicitValues.get(k) ?? []);
      const allBool =
        vals.length > 0 && vals.every((v) => parseBooleanValue(v) !== undefined);
      extraIsBoolean.set(k, allBool);
    }

    const variants: ParsedModelVariant[] = rawEntries.map((e) => {
      const normalizedExtras: Record<string, string> = {};
      for (const k of extraKeys) {
        const rawVal = e.extras[k];
        if (extraIsBoolean.get(k)) {
          const parsedBool =
            rawVal !== undefined ? parseBooleanValue(rawVal) : false;
          normalizedExtras[k] = parsedBool ? "true" : "false";
        } else {
          normalizedExtras[k] = rawVal ?? "";
        }
      }
      return {
        id: e.raw.id,
        raw: e.raw,
        baseId,
        effort: hasEffort ? (e.effort ?? "") : undefined,
        context: hasContext ? (e.context ?? "") : undefined,
        fast: hasFast ? (e.fast ?? false) : undefined,
        extras: normalizedExtras,
        hasExplicitBracketOrSuffix: e.hasExplicitBracketOrSuffix,
      };
    });

    const effortOptions: CapabilitySelectOption[] = hasEffort
      ? Array.from(new Set(variants.map((v) => v.effort ?? "")))
          .sort((a, b) => {
            const idxA = KNOWN_EFFORT_ORDER.indexOf(
              a as (typeof KNOWN_EFFORT_ORDER)[number],
            );
            const idxB = KNOWN_EFFORT_ORDER.indexOf(
              b as (typeof KNOWN_EFFORT_ORDER)[number],
            );
            if (idxA !== -1 && idxB !== -1) return idxA - idxB;
            if (idxA !== -1) return -1;
            if (idxB !== -1) return 1;
            return a.localeCompare(b);
          })
          .map((value) => ({
            value,
            label: formatEffortLabel(value),
          }))
      : [];

    const contextOptions: CapabilitySelectOption[] = hasContext
      ? Array.from(new Set(variants.map((v) => v.context ?? "")))
          .sort((a, b) => {
            const tokA = parseContextTokens(a);
            const tokB = parseContextTokens(b);
            if (tokA !== tokB) return tokA - tokB;
            return a.localeCompare(b);
          })
          .map((value) => ({
            value,
            label: formatContextWindowLabel(value),
          }))
      : [];

    const fastValues = hasFast
      ? (["false", "true"] as const).filter((val) =>
          variants.some((v) => String(Boolean(v.fast)) === val),
        )
      : [];
    const fastOptions: CapabilitySelectOption[] = fastValues.map((value) => {
      if (fastValues.length === 1) {
        return {
          value,
          label: value === "true" ? "On (only option)" : "Off (only option)",
        };
      }
      return {
        value,
        label: value === "true" ? "On" : "Off",
      };
    });

    const extraDimensions: ExtraCapabilityDimension[] = extraKeys.map((key) => {
      const isBoolean = Boolean(extraIsBoolean.get(key));
      const rawVals = Array.from(
        new Set(variants.map((v) => v.extras[key] ?? "")),
      );
      const sortedVals = isBoolean
        ? (["false", "true"] as const).filter((v) => rawVals.includes(v))
        : rawVals.sort((a, b) => {
            if (a === "" && b !== "") return -1;
            if (b === "" && a !== "") return 1;
            return a.localeCompare(b);
          });
      const options: CapabilitySelectOption[] = sortedVals.map((value) => {
        if (isBoolean && sortedVals.length === 1) {
          return {
            value,
            label: value === "true" ? "On (only option)" : "Off (only option)",
          };
        }
        return {
          value,
          label: formatCapabilityValueLabel(value, isBoolean),
        };
      });
      return {
        key,
        label: formatCapabilityKeyLabel(key),
        isBoolean,
        options,
      };
    });

    const knownAnnotationValues = new Set<string>();
    for (const v of variants) {
      if (v.effort) knownAnnotationValues.add(v.effort.toLowerCase());
      if (v.context) knownAnnotationValues.add(v.context.toLowerCase());
      for (const val of Object.values(v.extras)) {
        if (val) knownAnnotationValues.add(val.toLowerCase());
      }
    }

    let displayName: string;
    if (variants.length === 1 && !variants[0]!.hasExplicitBracketOrSuffix) {
      displayName = variants[0]!.raw.display_name || baseId;
    } else {
      const bareEntry = rawEntries.find((e) => !e.hasExplicitBracketOrSuffix);
      if (bareEntry && bareEntry.raw.display_name.trim()) {
        displayName = bareEntry.raw.display_name.trim();
      } else {
        const firstEntry = rawEntries[0]!;
        displayName = cleanBaseDisplayName(
          firstEntry.raw.display_name,
          baseId,
          firstEntry.effortSuffix,
          knownAnnotationValues,
        );
      }
    }

    legacyGroupsByBaseId.set(baseId, {
      baseId,
      displayName,
      isDefault: variants.some((v) => Boolean(v.raw.is_default)),
      variants,
      effortOptions,
      contextOptions,
      fastOptions,
      extraDimensions,
      optionSpecs: [],
    });
  }

  // Emit groups in original discovery order without duplicates.
  const emittedBaseIds = new Set<string>();
  const itemsToEmit: SlotItem[] = [];
  for (const item of orderedIds) {
    if (item.kind === "backend") {
      const baseId = item.model.id.trim();
      if (!emittedBaseIds.has(baseId)) {
        emittedBaseIds.add(baseId);
        itemsToEmit.push({ kind: "backend_options", model: item.model });
      }
    } else {
      const baseId = legacyRawToBaseId.get(item.model) ?? item.model.id.trim();
      if (!emittedBaseIds.has(baseId)) {
        emittedBaseIds.add(baseId);
        itemsToEmit.push({ kind: "legacy_placeholder", baseId });
      }
    }
  }

  for (const slotItem of itemsToEmit) {
    const group =
      slotItem.kind === "backend_options"
        ? (backendGroupsByBaseId.get(slotItem.model.id.trim()) ??
          legacyGroupsByBaseId.get(slotItem.model.id.trim()))
        : (backendGroupsByBaseId.get(slotItem.baseId) ??
          legacyGroupsByBaseId.get(slotItem.baseId));
    if (!group) continue;
    baseModels.push(group);
    byBaseId.set(group.baseId, group);
    for (const variant of group.variants) {
      byVariantId.set(variant.id, { base: group, variant });
    }
  }

  return { baseModels, byBaseId, byVariantId };
}

/**
 * Resolves a persisted or draft model ID against the parsed catalog.
 *
 * - Matches exact discovered legacy variants via `catalog.byVariantId`.
 * - For backend-option models (`optionSpecs.length > 0`), matches either plain
 *   `baseId` or parameterized `baseId[k1=v1,k2=v2,...]`, accurately hydrating
 *   every capability dropdown (preserving explicit params such as `fast=true`
 *   on open and falling back to backend option defaults for omitted params).
 * - Returns `null` when an explicit parameter key or value is not supported by
 *   the model, allowing the caller to display it safely as a synthetic option.
 */
export function resolveSelectedModel(
  catalog: ParsedModelCatalog,
  modelId: string,
): { base: BaseModelGroup; variant: ParsedModelVariant } | null {
  const trimmed = modelId.trim();
  if (!trimmed) return null;

  const exact = catalog.byVariantId.get(trimmed);
  if (exact && exact.base.optionSpecs.length === 0) {
    return exact;
  }

  const { baseId, pairs } = parseParameterizedModelId(trimmed);
  const base = catalog.byBaseId.get(baseId);
  if (!base || base.optionSpecs.length === 0) {
    return exact ?? null;
  }

  // Build option values map starting with backend defaults (NOT forcing Fast Mode off on hydration).
  const optionValues: Record<string, string> = {};
  for (const spec of base.optionSpecs) {
    optionValues[spec.id] = spec.defaultValue ?? spec.values[0]!.value;
  }

  for (const [rawKey, rawVal] of pairs) {
    const keyLower = normalizeParamKey(rawKey);
    let spec = base.optionSpecs.find(
      (s) => s.id === rawKey || normalizeParamKey(s.id) === keyLower,
    );
    if (!spec) {
      if (EFFORT_KEYS.has(keyLower)) {
        spec = base.optionSpecs.find((s) => s.slot === "effort");
      } else if (CONTEXT_KEYS.has(keyLower)) {
        spec = base.optionSpecs.find((s) => s.slot === "context");
      } else if (FAST_KEYS.has(keyLower)) {
        spec = base.optionSpecs.find((s) => s.slot === "fast");
      }
    }
    if (!spec) {
      return null;
    }

    let matchedChoice = spec.values.find((c) => c.value === rawVal);
    if (!matchedChoice) {
      matchedChoice = spec.values.find(
        (c) => c.value.toLowerCase() === rawVal.toLowerCase(),
      );
    }
    if (!matchedChoice && spec.isBoolean) {
      const parsedBool = parseBooleanValue(rawVal);
      if (parsedBool !== undefined) {
        matchedChoice = spec.values.find(
          (c) => parseBooleanValue(c.value) === parsedBool,
        );
      }
    }
    if (!matchedChoice) {
      return null;
    }
    optionValues[spec.id] = matchedChoice.value;
  }

  return {
    base,
    variant: buildVariantFromOptionValues(base, optionValues, trimmed),
  };
}

/**
 * Picks the deterministic default variant when switching to a base model.
 * Whenever a base model offers both `fast=false` and `fast=true` options,
 * defaults Fast Mode to `Off` (`false`) even if the harness default is `true`.
 */
export function pickDefaultVariantForBase(
  base: BaseModelGroup,
): ParsedModelVariant {
  if (base.optionSpecs.length > 0) {
    const optionValues: Record<string, string> = {};
    for (const spec of base.optionSpecs) {
      if (spec.slot === "fast") {
        const hasFalse = spec.values.some((v) => v.value === "false");
        const hasTrue = spec.values.some((v) => v.value === "true");
        if (hasFalse && hasTrue) {
          optionValues[spec.id] = "false";
          continue;
        }
      }
      if (spec.defaultValue !== undefined) {
        optionValues[spec.id] = spec.defaultValue;
        continue;
      }
      if (spec.slot === "effort") {
        const medium = spec.values.find(
          (v) => v.value.toLowerCase() === "medium",
        );
        if (medium) {
          optionValues[spec.id] = medium.value;
          continue;
        }
        const high = spec.values.find((v) => v.value.toLowerCase() === "high");
        if (high) {
          optionValues[spec.id] = high.value;
          continue;
        }
      }
      optionValues[spec.id] = spec.values[0]!.value;
    }
    return buildVariantFromOptionValues(base, optionValues);
  }

  const nonFastVariants = base.variants.filter((v) => v.fast !== true);
  const harnessDefault = base.variants.find((v) => Boolean(v.raw.is_default));
  if (harnessDefault) {
    if (harnessDefault.fast === true && nonFastVariants.length > 0) {
      return resolveVariantForCapabilityChange(base, harnessDefault, {
        kind: "fast",
        value: "false",
      });
    }
    return harnessDefault;
  }

  const pool = nonFastVariants.length > 0 ? nonFastVariants : base.variants;

  const mediumEffort = pool.find((v) => v.effort === "medium");
  if (mediumEffort) {
    return mediumEffort;
  }

  const highEffort = pool.find((v) => v.effort === "high");
  if (highEffort) {
    return highEffort;
  }

  return pool[0]!;
}

function variantMatchesChange(
  variant: ParsedModelVariant,
  change: CapabilityChange,
): boolean {
  switch (change.kind) {
    case "effort":
      return (variant.effort ?? "") === change.value;
    case "context":
      return (variant.context ?? "") === change.value;
    case "fast":
      return String(Boolean(variant.fast)) === change.value;
    case "extra":
      return (variant.extras[change.key] ?? "") === change.value;
  }
}

/**
 * Resolves a single capability dropdown change to a parameterized model ID (for
 * backend-option models) or exact discovered variant (for legacy flat models),
 * preserving all other selected dimensions.
 */
export function resolveVariantForCapabilityChange(
  base: BaseModelGroup,
  current: ParsedModelVariant,
  change: CapabilityChange,
): ParsedModelVariant {
  if (base.optionSpecs.length > 0) {
    const nextValues: Record<string, string> = {};
    for (const spec of base.optionSpecs) {
      nextValues[spec.id] =
        current.optionValues?.[spec.id] ??
        spec.defaultValue ??
        spec.values[0]!.value;
    }

    let targetSpec: ModelCapabilityOptionSpec | undefined;
    let targetValue = change.value;
    switch (change.kind) {
      case "effort":
        targetSpec = base.optionSpecs.find((s) => s.slot === "effort");
        break;
      case "context":
        targetSpec = base.optionSpecs.find((s) => s.slot === "context");
        break;
      case "fast":
        targetSpec = base.optionSpecs.find((s) => s.slot === "fast");
        break;
      case "extra":
        targetSpec = base.optionSpecs.find((s) => s.id === change.key);
        break;
    }
    if (!targetSpec) {
      return current;
    }
    const matched = targetSpec.values.find((c) => c.value === targetValue);
    if (!matched) {
      return current;
    }
    nextValues[targetSpec.id] = matched.value;
    return buildVariantFromOptionValues(base, nextValues);
  }

  const candidates = base.variants.filter((v) =>
    variantMatchesChange(v, change),
  );
  if (candidates.length === 0) {
    return current;
  }
  if (candidates.length === 1) {
    return candidates[0]!;
  }

  let best = candidates[0]!;
  let bestScore = -1;

  for (const candidate of candidates) {
    let score = 0;
    if (change.kind !== "effort" && candidate.effort === current.effort) {
      score += 4;
    }
    if (change.kind !== "context" && candidate.context === current.context) {
      score += 4;
    }
    if (change.kind !== "fast") {
      if (candidate.fast === current.fast) {
        score += 8;
      } else if (candidate.fast !== true) {
        score += 2;
      }
    }
    for (const dim of base.extraDimensions) {
      if (change.kind === "extra" && change.key === dim.key) continue;
      if (candidate.extras[dim.key] === current.extras[dim.key]) {
        score += 4;
      }
    }
    if (candidate.raw.is_default) {
      score += 1;
    }
    if (score > bestScore) {
      bestScore = score;
      best = candidate;
    }
  }

  return best;
}

/**
 * Formats a persisted/parameterized model ID for compact UI headers, agent cards, and
 * message badges:
 * - `"grok-4.6[effort=high,fast=false]"` -> `"grok-4.6 High"`
 * - `"grok-4.6[effort=high,fast=true]"` -> `"grok-4.6 High · Fast"`
 * - `"grok-4.7[context=500k,reasoning_effort=high,fast=false]"` -> `"grok-4.7 High · 500K"`
 * - `"grok-4.7[context=500k,reasoning_effort=high,fast=true]"` -> `"grok-4.7 High · 500K · Fast"`
 * - Plain IDs without bracket parameters are returned unchanged.
 */
export function formatModelDisplayLabel(
  rawModelId: string | null | undefined,
): string {
  const trimmed = rawModelId?.trim() ?? "";
  if (!trimmed) return "";

  const match = BRACKET_ID_RE.exec(trimmed);
  if (!match) {
    return trimmed;
  }

  const baseId = match[1]!.trim();
  const inside = match[2]!.trim();
  if (!baseId || !inside) {
    return trimmed;
  }

  let effort: string | undefined;
  let context: string | undefined;
  let fast = false;
  const extras: string[] = [];

  for (const token of inside.split(",")) {
    const part = token.trim();
    if (!part) continue;
    const eqIdx = part.indexOf("=");
    if (eqIdx <= 0 || eqIdx === part.length - 1) {
      // Bare bracket modifier (e.g. `claude-sonnet-4-5[1m]`): keep literal ID intact.
      return trimmed;
    }
    const key = normalizeParamKey(part.slice(0, eqIdx));
    const val = part.slice(eqIdx + 1).trim();
    if (!val) return trimmed;

    if (EFFORT_KEYS.has(key)) {
      effort = formatEffortLabel(val);
    } else if (CONTEXT_KEYS.has(key)) {
      context = formatContextWindowLabel(val);
    } else if (
      FAST_KEYS.has(key) ||
      key === "service_tier" ||
      key === "servicetier"
    ) {
      const lower = val.toLowerCase();
      if (
        lower === "true" ||
        lower === "1" ||
        lower === "on" ||
        lower === "yes" ||
        lower === "priority"
      ) {
        fast = true;
      }
      // When fast is false / default, intentionally omit any badge.
    } else {
      const boolVal = parseBooleanValue(val);
      if (boolVal === true) {
        extras.push(formatCapabilityKeyLabel(key));
      } else if (boolVal !== false) {
        extras.push(formatCapabilityValueLabel(val, false));
      }
    }
  }

  const head = effort ? `${baseId} ${effort}` : baseId;
  const tail: string[] = [];
  if (context) tail.push(context);
  if (fast) tail.push("Fast");
  tail.push(...extras);
  return tail.length > 0 ? `${head} · ${tail.join(" · ")}` : head;
}
