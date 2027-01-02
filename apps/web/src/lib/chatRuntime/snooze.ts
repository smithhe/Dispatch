export type SnoozePreset = "1h" | "4h" | "tomorrow";

export function computeSnoozeUntilIso(
  preset: SnoozePreset,
  now: Date = new Date(),
): string {
  const target = new Date(now.getTime());
  if (preset === "1h") {
    target.setTime(target.getTime() + 60 * 60 * 1000);
  } else if (preset === "4h") {
    target.setTime(target.getTime() + 4 * 60 * 60 * 1000);
  } else {
    target.setDate(target.getDate() + 1);
    target.setHours(9, 0, 0, 0);
  }
  return target.toISOString();
}

export function formatLocalDatetimeInputValue(date: Date): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

export function defaultCustomSnoozeInputValue(now: Date = new Date()): string {
  return formatLocalDatetimeInputValue(
    new Date(now.getTime() + 2 * 60 * 60 * 1000),
  );
}

/**
 * Parses a `<input type="datetime-local">` value and validates that it is strictly in the future.
 */
export function parseCustomSnoozeIso(
  rawValue: string,
  now: Date = new Date(),
): { ok: true; iso: string } | { ok: false; error: string } {
  const trimmed = rawValue.trim();
  if (!trimmed) {
    return { ok: false, error: "Choose a date and time to snooze until." };
  }
  const parsed = new Date(trimmed);
  const ts = parsed.getTime();
  if (Number.isNaN(ts)) {
    return { ok: false, error: "Enter a valid date and time." };
  }
  if (ts <= now.getTime()) {
    return { ok: false, error: "Custom snooze time must be in the future." };
  }
  return { ok: true, iso: parsed.toISOString() };
}
