import type { CommsMessageItem } from "../../types";

export function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

export function asString(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

export function asBool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

export function isCommsMessageObject(value: unknown): value is CommsMessageItem {
  const rec = asRecord(value);
  return (
    typeof rec.id === "string" &&
    typeof rec.room_id === "string" &&
    typeof rec.seq === "number" &&
    typeof rec.content === "string" &&
    typeof rec.sender_kind === "string"
  );
}

export function parseTimestamp(value: string | null | undefined): number | null {
  const t = value ? Date.parse(value) : Number.NaN;
  return Number.isNaN(t) ? null : t;
}

export type TurnEventLike = {
  seq?: number;
  event_type: string;
  turn_id?: string;
  payload_json: unknown;
  created_at: string;
};

export function resolveEventTurnId(event: TurnEventLike): string | undefined {
  return event.turn_id ?? asString(asRecord(event.payload_json).turn_id);
}
