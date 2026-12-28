import type {
  FormEvent,
  KeyboardEvent as ReactKeyboardEvent,
  ReactNode,
  RefObject,
} from "react";

export interface SlashPaletteEntry {
  kind: "command" | "skill";
  name: string;
  description: string;
  badge: string;
}

export interface ChatComposerSlashPalette {
  open: boolean;
  query: string;
  entries: readonly SlashPaletteEntry[];
  activeIndex: number;
  listRef: RefObject<HTMLDivElement | null>;
  onActiveIndexChange: (index: number) => void;
  onSelect: (entry: SlashPaletteEntry) => void;
  onToggle: () => void;
}

export interface ChatComposerProps {
  wrapRef: RefObject<HTMLDivElement | null>;
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  formLabel?: string;
  textareaLabel: string;
  placeholder: string;
  value: string;
  disabled: boolean;
  onValueChange: (value: string) => void;
  onKeyDown: (event: ReactKeyboardEvent<HTMLTextAreaElement>) => void;
  onSubmit: (event: FormEvent<HTMLFormElement>) => void;
  slash: ChatComposerSlashPalette;
  sendLabel: string;
  sendDisabled: boolean;
  /** Errors and notices stacked above the composer. */
  notices?: ReactNode;
  /** Audience controls docked directly above (never inside) the input box. */
  targeting?: ReactNode;
  /** Extra toolbar controls rendered after the Commands button. */
  tools?: ReactNode;
  /** Extra actions rendered before the Send button. */
  secondaryActions?: ReactNode;
}

/**
 * The one message composer. Personal chat and Agent Comms rooms both render it,
 * so input box, Commands palette, and Send button cannot drift apart.
 */
export function ChatComposer({
  wrapRef,
  textareaRef,
  formLabel,
  textareaLabel,
  placeholder,
  value,
  disabled,
  onValueChange,
  onKeyDown,
  onSubmit,
  slash,
  sendLabel,
  sendDisabled,
  notices,
  targeting,
  tools,
  secondaryActions,
}: ChatComposerProps) {
  return (
    <div ref={wrapRef} className="agent-chat-composer-wrap">
      {notices}

      {slash.open ? (
        <div
          className="chat-slash-palette"
          role="listbox"
          aria-label="Slash commands and skills"
        >
          <div className="chat-slash-palette-head">
            <span>Commands &amp; Skills ({slash.entries.length})</span>
            <span className="chat-slash-palette-hint">
              ↑↓ navigate · Enter/Tab select · Esc close
            </span>
          </div>
          {slash.entries.length === 0 ? (
            <div className="chat-slash-empty">
              No matching commands or skills for &ldquo;/{slash.query}&rdquo;.
            </div>
          ) : (
            <div
              ref={slash.listRef}
              className="chat-slash-items chat-slash-palette-list"
            >
              {slash.entries.map((entry, idx) => (
                <button
                  key={`${entry.kind}:${entry.name}`}
                  type="button"
                  role="option"
                  data-slash-index={idx}
                  aria-selected={idx === slash.activeIndex}
                  className={`chat-slash-item${idx === slash.activeIndex ? " is-active" : ""}`}
                  onMouseEnter={() => slash.onActiveIndexChange(idx)}
                  onMouseDown={(event) => {
                    event.preventDefault();
                    slash.onSelect(entry);
                  }}
                >
                  <div className="chat-slash-item-top">
                    <span className="chat-slash-item-name">/{entry.name}</span>
                    <span className="chat-slash-item-badge">{entry.badge}</span>
                  </div>
                  <span className="chat-slash-item-desc">
                    {entry.description}
                  </span>
                </button>
              ))}
            </div>
          )}
        </div>
      ) : null}

      <form
        className="agent-chat-composer"
        aria-label={formLabel}
        onSubmit={onSubmit}
      >
        {targeting}
        <div
          className={`agent-chat-composer-box${disabled ? " is-disabled" : ""}`}
        >
          <textarea
            ref={textareaRef}
            className="agent-chat-textarea"
            aria-label={textareaLabel}
            rows={2}
            maxLength={8192}
            placeholder={placeholder}
            value={value}
            disabled={disabled}
            onChange={(event) => onValueChange(event.target.value)}
            onKeyDown={onKeyDown}
          />
          <div className="agent-chat-composer-footer">
            <div className="agent-chat-composer-meta">
              <button
                type="button"
                className={`chat-composer-tool-btn chat-composer-commands-btn${slash.open ? " is-active" : ""}`}
                aria-haspopup="listbox"
                aria-expanded={slash.open}
                aria-label="Commands and skills"
                title="Slash commands & skills (/)"
                disabled={disabled}
                onClick={slash.onToggle}
              >
                <span className="chat-composer-slash-glyph">/</span>
                <span>Commands</span>
              </button>
              {tools}
            </div>
            <div className="agent-chat-composer-btns">
              {secondaryActions}
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary agent-chat-send-btn"
                disabled={sendDisabled}
              >
                {sendLabel}
              </button>
            </div>
          </div>
        </div>
      </form>
    </div>
  );
}
