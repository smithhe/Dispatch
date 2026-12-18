import type { ServerMeta } from "../types";

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function isPositiveFiniteNumber(value: unknown): value is number {
  return isFiniteNumber(value) && value > 0;
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

/**
 * Runtime type guard for `/api/v1/meta` payloads.
 * Requires strictly positive (`> 0`) finite values on all 6 execution and project guardrail fields.
 */
export function isServerMeta(value: unknown): value is ServerMeta {
  if (!isRecord(value)) {
    return false;
  }
  if (
    value.service !== "dispatch-server" ||
    !isNonEmptyString(value.version) ||
    typeof value.oidc_configured !== "boolean" ||
    !isFiniteNumber(value.log_retention_days) ||
    value.log_retention_days < 0 ||
    !isNonEmptyString(value.object_store_backend)
  ) {
    return false;
  }
  if (!Array.isArray(value.stages) || !value.stages.every(isNonEmptyString)) {
    return false;
  }
  if (
    !Array.isArray(value.runtimes) ||
    !value.runtimes.every(isNonEmptyString)
  ) {
    return false;
  }
  if (
    !isRecord(value.execution_guardrails) ||
    !isRecord(value.project_guardrails)
  ) {
    return false;
  }
  const exec = value.execution_guardrails;
  const project = value.project_guardrails;
  return (
    isPositiveFiniteNumber(exec.stall_timeout_secs) &&
    isPositiveFiniteNumber(exec.soft_checkpoint_secs) &&
    isPositiveFiniteNumber(exec.hard_ceiling_secs) &&
    isPositiveFiniteNumber(project.max_active_secs) &&
    isPositiveFiniteNumber(project.max_attempts) &&
    isPositiveFiniteNumber(project.max_review_rounds)
  );
}

/**
 * Formats seconds as clean minutes without IEEE-754 floating point noise.
 * Examples: 900 -> "15m", 90 -> "1m 30s", 45 -> "45s", 14400 -> "4h".
 */
export function formatGuardrailDuration(totalSecs: number): string {
  if (!Number.isFinite(totalSecs) || totalSecs <= 0) {
    return "0s";
  }
  const rounded = Math.round(totalSecs);
  if (rounded < 60) {
    return `${rounded}s`;
  }
  if (rounded % 3600 === 0) {
    return `${rounded / 3600}h`;
  }
  const mins = Math.floor(rounded / 60);
  const remSecs = rounded % 60;
  if (remSecs === 0) {
    return `${mins}m`;
  }
  return `${mins}m ${remSecs}s`;
}

/**
 * Formats elapsed seconds against a guardrail ceiling as compact human text (e.g., "1h 20m / 4h").
 */
export function formatElapsedOverLimit(
  elapsedSecs: number,
  limitSecs: number,
): string {
  const safeElapsed = Math.max(0, Math.round(elapsedSecs));
  const formatCompact = (secs: number): string => {
    if (secs < 60) return `${secs}s`;
    const hours = Math.floor(secs / 3600);
    const mins = Math.floor((secs % 3600) / 60);
    if (hours > 0 && mins > 0) return `${hours}h ${mins}m`;
    if (hours > 0) return `${hours}h`;
    return `${mins}m`;
  };
  return `${formatCompact(safeElapsed)} / ${formatGuardrailDuration(limitSecs)}`;
}
