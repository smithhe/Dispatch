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
 * the data is current, or when there is none: then the error takes the data's place.
 */
export function StaleDataBanner({
  query,
  message,
  className,
  onRetry = () => void query.refetch(),
  ...subject
}: {
  query: UseQueryResult<unknown>;
  /** What could not be refreshed, without a full stop: the reason may follow. */
  message: string;
  className?: string;
  onRetry?: () => void;
} & Pick<ErrorDetails, "sessionId" | "roomId">) {
  if (!query.isError || query.data === undefined) return null;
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
