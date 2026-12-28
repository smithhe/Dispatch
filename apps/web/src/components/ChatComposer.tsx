import {
  useId,
  useLayoutEffect,
  useRef,
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
  type ReactNode,
  type RefObject,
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

const PALETTE_MAX_HEIGHT = 310;
/** Enough for the palette heading plus the highlighted first option. */
const PALETTE_MIN_HEIGHT = 150;
const PALETTE_EDGE_GAP = 8;

/** Top edge of the area an element can paint in: the viewport and every clipping ancestor. */
function visibleTopEdge(element: HTMLElement): number {
  let top = 0;
  for (let el = element.parentElement; el; el = el.parentElement) {
    if (getComputedStyle(el).overflowY !== "visible") {
      top = Math.max(top, el.getBoundingClientRect().top + el.clientTop);
    }
  }
  return top;
}

/**
 * Sizes the upward palette to the space above the composer, so a tall draft or a
 * short pane shrinks its list instead of clipping the first options. When there is
 * almost no space above, it slides down over the draft rather than off-screen.
 */
function useFittedPalette(
  open: boolean,
  wrapRef: RefObject<HTMLDivElement | null>,
) {
  const paletteRef = useRef<HTMLDivElement | null>(null);

  useLayoutEffect(() => {
    const wrap = wrapRef.current;
    const palette = paletteRef.current;
    if (!open || !wrap || !palette) return;

    function fit() {
      if (!wrap || !palette) return;
      const space =
        wrap.getBoundingClientRect().top -
        visibleTopEdge(wrap) -
        PALETTE_EDGE_GAP;
      const height = Math.min(
        PALETTE_MAX_HEIGHT,
        Math.max(space, PALETTE_MIN_HEIGHT),
      );
      const overlap = Math.max(0, height - space);
      palette.style.maxHeight = `${height}px`;
      palette.style.marginBottom = `${-overlap}px`;
    }

    fit();
    // The draft auto-grows after this effect, which moves the composer's top edge.
    const observer =
      typeof ResizeObserver === "undefined" ? null : new ResizeObserver(fit);
    observer?.observe(wrap);
    window.addEventListener("resize", fit);
    window.addEventListener("scroll", fit, true);
    return () => {
      observer?.disconnect();
      window.removeEventListener("resize", fit);
      window.removeEventListener("scroll", fit, true);
    };
  }, [open, wrapRef]);

  return paletteRef;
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
  const paletteId = `${useId()}-slash-palette`;
  const paletteRef = useFittedPalette(slash.open, wrapRef);
  const activeEntry = slash.open ? slash.entries[slash.activeIndex] : undefined;

  // Names are part of the id so filtering to a new option is announced as a change.
  function optionId(entry: SlashPaletteEntry, index: number): string {
    return `${paletteId}-${index}-${entry.name.replace(/[^\w-]/g, "_")}`;
  }

  return (
    <div ref={wrapRef} className="agent-chat-composer-wrap">
      {notices}

      {slash.open ? (
        <div
          ref={paletteRef}
          id={paletteId}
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
                  id={optionId(entry, idx)}
                  type="button"
                  role="option"
                  tabIndex={-1}
                  data-slash-index={idx}
                  aria-selected={idx === slash.activeIndex}
                  className={`chat-slash-item${idx === slash.activeIndex ? " is-active" : ""}`}
                  onMouseEnter={() => slash.onActiveIndexChange(idx)}
                  onMouseDown={(event) => {
                    // Keep focus in the textarea; selection itself waits for click.
                    if (event.button === 0) {
                      event.preventDefault();
                    }
                  }}
                  onClick={() => slash.onSelect(entry)}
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
            aria-autocomplete="list"
            aria-controls={slash.open ? paletteId : undefined}
            aria-activedescendant={
              activeEntry
                ? optionId(activeEntry, slash.activeIndex)
                : undefined
            }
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
