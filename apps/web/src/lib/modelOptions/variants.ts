import { buildVariantFromOptionValues } from "./modelIds";
import type {
  BaseModelGroup,
  CapabilityChange,
  ModelCapabilityOptionSpec,
  ParsedModelVariant,
} from "./types";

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
