const ROLE_ACRONYMS = new Set([
  "ceo",
  "cto",
  "cpo",
  "cfo",
  "vp",
  "qa",
  "pm",
  "sre",
  "ui",
  "ux",
  "ml",
  "ai",
]);

function formatRoleWord(word: string): string {
  if (!word) return "";
  const lower = word.toLowerCase();
  if (ROLE_ACRONYMS.has(lower)) {
    return lower.toUpperCase();
  }
  // Preserve intentional mixed casing such as "DevOps" while normalizing
  // all-lowercase ("engineer") or all-uppercase ("ENGINEER") words to Title Case.
  if (word.length > 1 && word === word.toUpperCase()) {
    return word.charAt(0).toUpperCase() + word.slice(1).toLowerCase();
  }
  return word.charAt(0).toUpperCase() + word.slice(1);
}

function formatRoleSegment(segment: string): string {
  if (!segment.includes("/")) {
    return formatRoleWord(segment);
  }
  return segment
    .split("/")
    .map((part) => formatRoleWord(part))
    .join("/");
}

/**
 * Formats an agent role identifier for UI display without mutating stored values.
 * Well-known acronyms (CEO, CTO, QA, UI, UX, ML, AI, etc.) are uppercased while
 * regular words are title-cased.
 */
export function formatAgentRoleLabel(role: string): string {
  const trimmed = role.trim();
  if (!trimmed) return "Agent";
  return trimmed
    .split(/[-_\s]+/)
    .filter(Boolean)
    .map((part) => formatRoleSegment(part))
    .join(" ");
}
