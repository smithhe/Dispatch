import {
  BRACKET_ID_RE,
  CONTEXT_KEYS,
  EFFORT_KEYS,
  FAST_KEYS,
  normalizeParamKey,
  parseBooleanValue,
} from "./parameters";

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
