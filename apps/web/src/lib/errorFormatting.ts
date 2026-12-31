import { ApiError } from "../api/client";

export interface FailedToolDetail {
  toolName: string;
  /** Why it failed, when the harness said. */
  reason?: string;
}

/** What someone needs in order to look into a failure that was pasted elsewhere. */
export interface ErrorDetails {
  /** What failed, such as "Turn Failed" or "Pause room failed". */
  title: string;
  message?: string;
  failedTools?: readonly FailedToolDetail[];
  agentName?: string;
  sessionId?: string;
  roomId?: string;
  turnId?: string;
  /** ISO time of the failure. */
  timestamp?: string;
}

/** An error kept on screen, with the time it happened. */
export interface ReportedError {
  message: string;
  at: string;
}

export function reportError(error: unknown, fallback: string): ReportedError {
  return {
    message: error instanceof ApiError ? error.message : fallback,
    at: new Date().toISOString(),
  };
}

/** Plain text, one fact per line, leaving out whatever is unknown. */
export function formatErrorDetails(details: ErrorDetails): string {
  const message = details.message?.trim();
  const fields: [label: string, value: string | undefined][] = [
    ["Agent", details.agentName],
    ["Session", details.sessionId],
    ["Room", details.roomId],
    ["Turn", details.turnId],
    ["Time", details.timestamp],
  ];
  return [
    message ? `${details.title}: ${message}` : details.title,
    ...(details.failedTools ?? []).map(({ toolName, reason }) =>
      reason?.trim()
        ? `Failed tool: ${toolName} - ${reason.trim()}`
        : `Failed tool: ${toolName}`,
    ),
    ...fields.flatMap(([label, value]) => (value ? [`${label}: ${value}`] : [])),
  ].join("\n");
}
