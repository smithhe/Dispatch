export const EFFORT_KEYS = new Set([
  "effort",
  "reasoning_effort",
  "reasoningeffort",
  "reasoning",
  "thought_level",
  "thoughtlevel",
]);
export const CONTEXT_KEYS = new Set(["context", "context_window", "contextwindow"]);
export const FAST_KEYS = new Set(["fast", "fast_mode", "fastmode"]);

export const BRACKET_ID_RE = /^([^\[\]]+)\[([^\]]+)\]$/;

export function normalizeParamKey(key: string): string {
  return key.trim().toLowerCase();
}

export function parseBooleanValue(raw: string): boolean | undefined {
  const lower = raw.trim().toLowerCase();
  if (lower === "true" || lower === "1" || lower === "on" || lower === "yes") {
    return true;
  }
  if (lower === "false" || lower === "0" || lower === "off" || lower === "no") {
    return false;
  }
  return undefined;
}
