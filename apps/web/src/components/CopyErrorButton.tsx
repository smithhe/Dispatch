import { useEffect, useRef, useState } from "react";
import { formatErrorDetails, type ErrorDetails } from "../lib/errorFormatting";

const CONFIRMATION_MS = 2000;

/** For pages served over plain HTTP, where `navigator.clipboard` does not exist. */
function copyWithSelection(text: string, trigger: HTMLElement): boolean {
  if (typeof document.execCommand !== "function") return false;
  const field = document.createElement("textarea");
  field.value = text;
  field.className = "sr-only";
  field.setAttribute("aria-hidden", "true");
  // Beside the button, because a modal dialog makes the rest of the page inert.
  trigger.after(field);
  field.focus({ preventScroll: true });
  field.select();
  try {
    return document.execCommand("copy");
  } catch {
    return false;
  } finally {
    field.remove();
    trigger.focus({ preventScroll: true });
  }
}

async function copyText(text: string, trigger: HTMLElement): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return copyWithSelection(text, trigger);
  }
}

export function CopyErrorButton({
  details,
  subject,
}: {
  details: ErrorDetails;
  /** Tells several of these apart for screen readers, such as a tool name. */
  subject?: string;
}) {
  const [result, setResult] = useState<"copied" | "failed" | null>(null);
  const timerRef = useRef<number | undefined>(undefined);
  const mountedRef = useRef(false);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      window.clearTimeout(timerRef.current);
    };
  }, []);

  async function handleCopy(trigger: HTMLElement) {
    const copied = await copyText(formatErrorDetails(details), trigger);
    if (!mountedRef.current) return;
    setResult(copied ? "copied" : "failed");
    window.clearTimeout(timerRef.current);
    timerRef.current = window.setTimeout(
      () => setResult(null),
      CONFIRMATION_MS,
    );
  }

  const resultText =
    result === "copied" ? "Copied" : result === "failed" ? "Copy failed" : null;

  return (
    <span className="copy-error">
      <button
        type="button"
        className="copy-error-btn"
        aria-label={
          resultText ??
          (subject ? `Copy error details for ${subject}` : "Copy error details")
        }
        onClick={(event) => void handleCopy(event.currentTarget)}
      >
        {resultText ?? "Copy error details"}
      </button>
      <span className="sr-only" aria-live="polite">
        {resultText}
      </span>
    </span>
  );
}
