import type { AgentModelOption } from "../../types";
import {
  formatCapabilityKeyLabel,
  formatCapabilityValueLabel,
  formatContextWindowLabel,
  formatEffortLabel,
} from "./labels";
import { cleanBaseDisplayName } from "./legacyDisplayName";
import { parseLegacyEntries } from "./legacyEntries";
import { parseBooleanValue } from "./parameters";
import type {
  BaseModelGroup,
  CapabilitySelectOption,
  ExtraCapabilityDimension,
  ParsedModelVariant,
} from "./types";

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

export function buildLegacyGroups(
  legacyModels: readonly AgentModelOption[],
  backendGroupsByBaseId: ReadonlyMap<string, BaseModelGroup>,
) {
  const { entriesByBaseId, legacyRawToBaseId } = parseLegacyEntries(legacyModels);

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

  return { legacyGroupsByBaseId, legacyRawToBaseId };
}
