import { useState } from "react";

interface SensitiveTextProps {
  value: string;
  label?: string;
  className?: string;
}

/**
 * Renders sensitive account/PII text blurred by default; clicking toggles visibility.
 * Intentionally omits the raw value from `title` while blurred so hover tooltips cannot
 * leak account details during screen sharing or screenshots.
 */
export function SensitiveText({
  value,
  label = "account info",
  className,
}: SensitiveTextProps) {
  const [revealed, setRevealed] = useState(false);

  return (
    <button
      type="button"
      className={`sensitive-text-toggle${revealed ? " is-revealed" : ""}${className ? ` ${className}` : ""}`}
      aria-pressed={revealed}
      aria-label={revealed ? `Hide ${label}: ${value}` : `Reveal ${label}`}
      title={revealed ? "Click to hide" : "Click to reveal"}
      onClick={(event) => {
        event.stopPropagation();
        if (revealed && window.getSelection()?.toString()) {
          return;
        }
        setRevealed((prev) => !prev);
      }}
    >
      <span className="sensitive-text-value">{value}</span>
    </button>
  );
}
