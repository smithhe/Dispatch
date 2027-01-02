import type { components } from "./generated/schema";

export type ErrorResponse = components["schemas"]["ErrorResponse"];

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
  }
}

/** Whether a request may succeed later as it is. Other 4xx answers are final. */
export function isTransientStatus(status: number): boolean {
  return status < 400 || status >= 500 || status === 408 || status === 429;
}

/** Whether repeating a failed read may help: it got no answer, or not a final one. */
export function isTransientError(error: unknown): boolean {
  return !(error instanceof ApiError) || isTransientStatus(error.status);
}

/** The JSON body of a refusal, or `null` without one, or once `timeoutMs` or `signal` ends the wait. */
export function readErrorBody(
  response: Response,
  timeoutMs: number,
  signal: AbortSignal,
): Promise<unknown> {
  return new Promise((resolve) => {
    const settle = (body: unknown) => {
      clearTimeout(timer);
      signal.removeEventListener("abort", giveUp);
      resolve(body);
    };
    const giveUp = () => settle(null);
    const timer = setTimeout(giveUp, timeoutMs);
    signal.addEventListener("abort", giveUp, { once: true });
    response.json().then(settle, giveUp);
  });
}

export function isPlainJsonObject(
  value: unknown,
): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function isErrorResponse(value: unknown): value is ErrorResponse {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    typeof (value as Record<string, unknown>).error === "string" &&
    typeof (value as Record<string, unknown>).message === "string"
  );
}

export function isAbortError(error: unknown, signal?: AbortSignal): boolean {
  return (
    Boolean(signal?.aborted) ||
    (error instanceof DOMException && error.name === "AbortError") ||
    (error instanceof Error && error.name === "AbortError")
  );
}
