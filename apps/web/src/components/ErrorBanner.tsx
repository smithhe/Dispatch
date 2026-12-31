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
