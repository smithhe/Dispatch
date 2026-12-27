import type { AgentModelOption } from "../types";

const KNOWN_EFFORT_ORDER = [
  "",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
] as const;

const KNOWN_EFFORT_SET = new Set<string>([
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
]);

const EFFORT_KEYS = new Set(["effort", "reasoning_effort", "reasoningeffort"]);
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

export interface ParsedModelVariant {
  id: string;
  raw: AgentModelOption;
  baseId: string;
  effort?: string;
  context?: string;
  fast?: boolean;
  extras: Record<string, string>;
  hasExplicitBracketOrSuffix: boolean;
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
    if (/^(minimal|low|medium|high|xhigh|max)\s+effort$/.test(token)) {
      return true;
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
  let strippedParen = false;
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
      strippedParen = true;
    }
  }

  // Strip trailing effort suffix word for effort-suffixed variants (e.g. "Gemini 4 Neon High" or "Gemini 4 Neon - XHigh").
  if (effortSuffix && !strippedParen) {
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
 * and their selectable capability variants, always resolving back to exact
 * discovered `model.id` strings.
 */
export function parseModelCatalog(
  models: readonly AgentModelOption[],
): ParsedModelCatalog {
  // Pass 1: Identify bracket-parameterized models and potential effort-suffixed stems.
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

  for (const model of models) {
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

  // Pass 2: Materialize entries, only grouping effort-suffixed models when 2+ share a stem.
  const entriesByBaseId = new Map<string, RawParsedEntry[]>();
  const baseOrder: string[] = [];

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

    if (!entriesByBaseId.has(entry.baseId)) {
      baseOrder.push(entry.baseId);
      entriesByBaseId.set(entry.baseId, []);
    }
    entriesByBaseId.get(entry.baseId)!.push(entry);
  }

  // Pass 3: Build BaseModelGroups with normalized dimensions and options.
  const baseModels: BaseModelGroup[] = [];
  const byBaseId = new Map<string, BaseModelGroup>();
  const byVariantId = new Map<
    string,
    { base: BaseModelGroup; variant: ParsedModelVariant }
  >();

  for (const baseId of baseOrder) {
    const rawEntries = entriesByBaseId.get(baseId)!;
    const hasEffort = rawEntries.some((e) => e.effort !== undefined);
    const hasContext = rawEntries.some((e) => e.context !== undefined);
    const hasFast = rawEntries.some((e) => e.fast !== undefined);

    // Collect extra keys in first-seen order and check whether each extra key is boolean-like.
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

    // Normalize variants within the base group:
    // - When a base model has any variant with a `fast` param, treat sibling variants
    //   without an explicit `fast` param as `fast: false`.
    // - Similarly for boolean extra dimensions, treat omitted as `"false"`.
    // - For effort/context/non-boolean extras, when some variants omit them, normalize omitted to `""`.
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

    // Build sorted options for each dimension.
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

    // Compute clean base display name.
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

    const group: BaseModelGroup = {
      baseId,
      displayName,
      isDefault: variants.some((v) => Boolean(v.raw.is_default)),
      variants,
      effortOptions,
      contextOptions,
      fastOptions,
      extraDimensions,
    };

    baseModels.push(group);
    byBaseId.set(baseId, group);
    for (const variant of variants) {
      byVariantId.set(variant.id, { base: group, variant });
    }
  }

  return { baseModels, byBaseId, byVariantId };
}

/**
 * Picks the deterministic default variant when switching to a base model.
 * Whenever a base model offers both `fast=false` and `fast=true` variants,
 * defaults Fast Mode to `Off` (`false`) rather than `fast=true`.
 */
export function pickDefaultVariantForBase(
  base: BaseModelGroup,
): ParsedModelVariant {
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
 * Resolves a single capability dropdown change to an exact discovered variant
 * in `base.variants`, preserving as many other selected dimensions as possible
 * and falling back deterministically if the exact cross-product doesn't exist.
 */
export function resolveVariantForCapabilityChange(
  base: BaseModelGroup,
  current: ParsedModelVariant,
  change: CapabilityChange,
): ParsedModelVariant {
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
