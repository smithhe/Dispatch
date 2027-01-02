import { EFFORT_KEYS, normalizeParamKey } from "./parameters";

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

export function cleanBaseDisplayName(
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
