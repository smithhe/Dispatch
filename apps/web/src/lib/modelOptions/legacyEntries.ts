import type { AgentModelOption } from "../../types";
import {
  BRACKET_ID_RE,
  CONTEXT_KEYS,
  EFFORT_KEYS,
  FAST_KEYS,
  normalizeParamKey,
  parseBooleanValue,
} from "./parameters";

const EFFORT_SUFFIX_RE = /^(.+)-(minimal|low|medium|high|xhigh|max)$/i;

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

export function parseLegacyEntries(legacyModels: readonly AgentModelOption[]) {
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

  return { entriesByBaseId, legacyRawToBaseId };
}
