import {
  BRACKET_ID_RE,
  CONTEXT_KEYS,
  EFFORT_KEYS,
  FAST_KEYS,
  normalizeParamKey,
  parseBooleanValue,
} from "./parameters";
import type {
  BaseModelGroup,
  ParsedModelCatalog,
  ParsedModelVariant,
} from "./types";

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

export function buildVariantFromOptionValues(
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
