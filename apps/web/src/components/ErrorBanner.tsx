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
const MESSAGE_COUNTER_FROM_BYTES = MAX_MESSAGE_BYTES * 0.9;

const utf8 = new TextEncoder();

/** Counts a message the way the server does: trimmed, and in bytes rather than characters. */
export function messageByteLength(text: string): number {
  return utf8.encode(text.trim()).length;
}

/** Shows the length of a draft once it comes near the message limit, and as an error past it. */
export function MessageLengthNotice({ bytes }: { bytes: number }) {
  if (bytes < MESSAGE_COUNTER_FROM_BYTES) return null;
  const isTooLong = bytes > MAX_MESSAGE_BYTES;
  return (
    <div className={isTooLong ? "form-error" : "agent-chat-notice"}>
      {/* The count is left out of the alert, which would repeat itself with every key. */}
      {isTooLong ? (
        <span role="alert">This message is too long to send. </span>
      ) : null}
      <span>
        {bytes.toLocaleString("en-US")} /{" "}
        {MAX_MESSAGE_BYTES.toLocaleString("en-US")} bytes
      </span>
    </div>
  );
}
