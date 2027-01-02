import type { UseQueryResult } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import type { ErrorDetails } from "../lib/errorFormatting";
import { CopyErrorButton } from "./CopyErrorButton";

/** An error that stays until the owner retries, dismisses, or resolves it. */
export function ErrorBanner({
  details,
  className = "",
  retryLabel = "Retry",
  retryDisabled = false,
  onRetry,
  onDismiss,
}: {
  details: ErrorDetails & { message: string };
  className?: string;
  retryLabel?: string;
  retryDisabled?: boolean;
  onRetry?: () => void;
  /** Leave out when the error must stay until it is resolved. */
  onDismiss?: () => void;
}) {
  return (
    <div className={`form-error error-banner ${className}`.trim()} role="alert">
      <span className="error-banner-text">{details.message}</span>
      <span className="error-banner-actions">
        {onRetry ? (
          <button
            type="button"
            className="copy-error-btn"
            disabled={retryDisabled}
            onClick={onRetry}
          >
            {retryLabel}
          </button>
        ) : null}
        <CopyErrorButton details={details} />
        {onDismiss ? (
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss error"
            onClick={onDismiss}
          >
            ×
          </button>
        ) : null}
      </span>
    </div>
  );
}

/**
 * Goes above data that stays on screen although refreshing it failed. Shows nothing while
 * the data is current, or when there is none: then the error takes the data's place. Pass
 * `hasData` when what is on screen does not come from `query` alone.
 */
export function StaleDataBanner({
  query,
  message,
  className,
  hasData = query.data !== undefined,
  onRetry = () => void query.refetch(),
  ...subject
}: {
  query: UseQueryResult<unknown>;
  /** What could not be refreshed, without a full stop: the reason may follow. */
  message: string;
  className?: string;
  hasData?: boolean;
  onRetry?: () => void;
} & Pick<ErrorDetails, "sessionId" | "roomId">) {
  if (!query.isError || !hasData) return null;
  const reason = query.error instanceof ApiError ? query.error.message : null;
  return (
    <ErrorBanner
      className={className}
      details={{
        title: message,
        message: reason ? `${message}: ${reason}` : `${message}.`,
        timestamp: new Date(query.errorUpdatedAt).toISOString(),
        ...subject,
      }}
      retryDisabled={query.isFetching}
      onRetry={onRetry}
    />
  );
}

/** The most UTF-8 bytes the server accepts in one chat or room message. */
export const MAX_MESSAGE_BYTES = 8192;
const MESSAGE_COUNTER_FROM_BYTES = Math.floor(MAX_MESSAGE_BYTES * 0.9);
const MESSAGE_LIMIT_LABEL = MAX_MESSAGE_BYTES.toLocaleString("en-US");

/**
 * Whether the server trims a UTF-16 code unit off a message: Unicode `White_Space`. Unlike what
 * `String.prototype.trim` takes off, that includes U+0085 and leaves out U+FEFF.
 */
function isWhiteSpace(code: number): boolean {
  return (
    code === 0x20 ||
    (code >= 0x09 && code <= 0x0d) ||
    code === 0x85 ||
    code === 0xa0 ||
    code === 0x1680 ||
    (code >= 0x2000 && code <= 0x200a) ||
    code === 0x2028 ||
    code === 0x2029 ||
    code === 0x202f ||
    code === 0x205f ||
    code === 0x3000
  );
}

function trimmedStart(text: string): number {
  let start = 0;
  while (start < text.length && isWhiteSpace(text.charCodeAt(start))) start += 1;
  return start;
}

function trimmedEnd(text: string, start: number): number {
  let end = text.length;
  while (end > start && isWhiteSpace(text.charCodeAt(end - 1))) end -= 1;
  return end;
}

/** What is left of a message once the server has trimmed it. */
export function trimMessage(text: string): string {
  const start = trimmedStart(text);
  return text.slice(start, trimmedEnd(text, start));
}

/**
 * Counts a message the way the server does: trimmed, and in UTF-8 bytes rather than characters.
 * Every key counts the whole draft again, so this copies nothing.
 */
export function messageByteLength(text: string): number {
  const start = trimmedStart(text);
  const end = trimmedEnd(text, start);
  let bytes = 0;
  for (let i = start; i < end; i += 1) {
    const code = text.charCodeAt(i);
    if (code < 0x80) {
      bytes += 1;
    } else if (code < 0x800) {
      bytes += 2;
    } else if (
      code >= 0xd800 &&
      code <= 0xdbff &&
      i + 1 < end &&
      (text.charCodeAt(i + 1) & 0xfc00) === 0xdc00
    ) {
      // A surrogate pair is one character.
      bytes += 4;
      i += 1;
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

/** Ties a message field to the `MessageLengthNotice` with this id, while there is one. */
export function messageLengthAria(
  bytes: number,
  noticeId: string,
): { "aria-invalid"?: true; "aria-describedby"?: string } {
  return {
    "aria-invalid": bytes > MAX_MESSAGE_BYTES || undefined,
    "aria-describedby":
      bytes >= MESSAGE_COUNTER_FROM_BYTES ? noticeId : undefined,
  };
}

/** Shows the length of a draft once it comes near the message limit, and as an error past it. */
export function MessageLengthNotice({
  bytes,
  id,
}: {
  bytes: number;
  id?: string;
}) {
  if (bytes < MESSAGE_COUNTER_FROM_BYTES) return null;
  const isTooLong = bytes > MAX_MESSAGE_BYTES;
  return (
    <div id={id} className={isTooLong ? "form-error" : "agent-chat-notice"}>
      {/* The count is left out of the alert, which would repeat itself with every key. */}
      {isTooLong ? (
        <span role="alert">
          {`This message exceeds the ${MESSAGE_LIMIT_LABEL}-byte limit. `}
        </span>
      ) : null}
      <span>
        {bytes.toLocaleString("en-US")} / {MESSAGE_LIMIT_LABEL} bytes
      </span>
    </div>
  );
}
