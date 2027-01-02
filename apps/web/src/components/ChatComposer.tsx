import {
  useEffect,
  useId,
  useLayoutEffect,
  useRef,
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
  type ReactNode,
  type RefObject,
} from "react";
import { messageLengthAria, MessageLengthNotice } from "./ErrorBanner";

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
  onActiveIndexChange: (index: number) => void;
  onSelect: (entry: SlashPaletteEntry) => void;
  onToggle: () => void;
}

export interface MentionPaletteEntry {
  agentId: string;
  /** Text inserted after `@`. */
  label: string;
  description: string;
  badge: string;
  disabled: boolean;
}

export interface ChatComposerMentionPalette {
  /** Never true while the slash palette is open. */
  open: boolean;
  query: string;
  entries: readonly MentionPaletteEntry[];
  /** -1 when no entry can be selected. */
  activeIndex: number;
  /** Replaces the keyboard hint, e.g. when the mention limit is reached. */
  note?: string;
  onActiveIndexChange: (index: number) => void;
  onSelect: (entry: MentionPaletteEntry) => void;
}

export interface ChatComposerProps {
  wrapRef: RefObject<HTMLDivElement | null>;
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  formLabel?: string;
  textareaLabel: string;
  placeholder: string;
  value: string;
  /** Length of `value` as `messageByteLength` counts it. Shown when it nears the limit. */
  valueBytes: number;
  disabled: boolean;
  onValueChange: (value: string, caretIndex: number) => void;
  /** Fires when the caret moves without an edit (arrow keys, clicks). */
  onCaretChange?: (caretIndex: number) => void;
  onKeyDown: (event: ReactKeyboardEvent<HTMLTextAreaElement>) => void;
  onSubmit: (event: FormEvent<HTMLFormElement>) => void;
  slash: ChatComposerSlashPalette;
  /** `@` autocomplete, for composers that address more than one agent. */
  mention?: ChatComposerMentionPalette;
  sendLabel: string;
  sendDisabled: boolean;
  /** Errors and notices stacked above the composer. */
  notices?: ReactNode;
  /** Extra toolbar controls rendered after the Commands button. */
  tools?: ReactNode;
  /** Extra actions rendered before the Send button. */
  secondaryActions?: ReactNode;
  /** Hides the Send button, e.g. while there is nothing to send. Defaults to true. */
  showSend?: boolean;
  /** Extra actions rendered after the Send button. */
  trailingActions?: ReactNode;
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
  entryCount: number,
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
      palette.style.maxHeight = `${height}px`;
      // A short list needs less than its limit, and may already fit above the composer.
      const needed = Math.min(height, palette.scrollHeight || height);
      // Scrolled out of view, `space` can be negative; never slide out below the composer.
      const maxOverlap = Math.max(0, wrap.offsetHeight - PALETTE_EDGE_GAP);
      const overlap = Math.min(Math.max(0, needed - space), maxOverlap);
      palette.style.marginBottom = `${-overlap}px`;
    }

    /** Only scrolling around the composer moves it, not scrolling the palette or draft. */
    function onScroll(event: Event) {
      const { target, currentTarget } = event;
      // `currentTarget` is the window, which can also scroll itself.
      if (
        target === currentTarget ||
        (target instanceof Node && target.contains(wrap))
      ) {
        fit();
      }
    }

    fit();
    // The draft auto-grows after this effect, which moves the composer's top edge.
    const observer =
      typeof ResizeObserver === "undefined" ? null : new ResizeObserver(fit);
    observer?.observe(wrap);
    observer?.observe(palette);
    window.addEventListener("resize", fit);
    window.addEventListener("scroll", onScroll, true);
    return () => {
      observer?.disconnect();
      window.removeEventListener("resize", fit);
      window.removeEventListener("scroll", onScroll, true);
    };
  }, [open, entryCount, wrapRef]);

  return paletteRef;
}

interface PaletteOption {
  key: string;
  name: string;
  badge: string;
  description: string;
  disabled: boolean;
  onSelect: () => void;
}

interface PaletteView {
  kind: "slash" | "mention";
  label: string;
  heading: string;
  note?: string;
  emptyText: string;
  options: PaletteOption[];
  activeIndex: number;
  onActiveIndexChange: (index: number) => void;
}

function slashView(slash: ChatComposerSlashPalette): PaletteView {
  return {
    kind: "slash",
    label: "Slash commands and skills",
    heading: "Commands & Skills",
    emptyText: `No matching commands or skills for “/${slash.query}”.`,
    options: slash.entries.map((entry) => ({
      key: `${entry.kind}:${entry.name}`,
      name: `/${entry.name}`,
      badge: entry.badge,
      description: entry.description,
      disabled: false,
      onSelect: () => slash.onSelect(entry),
    })),
    activeIndex: slash.activeIndex,
    onActiveIndexChange: slash.onActiveIndexChange,
  };
}

function mentionView(mention: ChatComposerMentionPalette): PaletteView {
  return {
    kind: "mention",
    label: "Mention an agent",
    heading: "Agents",
    note: mention.note,
    emptyText: `No agents in this room match “@${mention.query}”.`,
    options: mention.entries.map((entry) => ({
      key: entry.agentId,
      name: `@${entry.label}`,
      badge: entry.badge,
      description: entry.description,
      disabled: entry.disabled,
      onSelect: () => mention.onSelect(entry),
    })),
    activeIndex: mention.activeIndex,
    onActiveIndexChange: mention.onActiveIndexChange,
  };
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
  valueBytes,
  disabled,
  onValueChange,
  onCaretChange,
  onKeyDown,
  onSubmit,
  slash,
  mention,
  sendLabel,
  sendDisabled,
  notices,
  tools,
  secondaryActions,
  showSend = true,
  trailingActions,
}: ChatComposerProps) {
  const baseId = useId();
  const palette = slash.open
    ? slashView(slash)
    : mention?.open
      ? mentionView(mention)
      : null;
  const paletteId = palette ? `${baseId}-${palette.kind}-palette` : undefined;
  const noteId = palette?.note ? `${paletteId}-note` : undefined;
  const lengthNoticeId = `${baseId}-length`;
  const lengthAria = messageLengthAria(valueBytes, lengthNoticeId);
  const paletteRef = useFittedPalette(
    palette !== null,
    palette?.options.length ?? 0,
    wrapRef,
  );

  // Names are part of the id so filtering to a new option is announced as a change.
  function optionId(option: PaletteOption, index: number): string {
    return `${paletteId}-${index}-${option.key.replace(/[^\w-]/g, "_")}`;
  }

  const activeOption = palette?.options[palette.activeIndex];
  const activeOptionId =
    palette && activeOption
      ? optionId(activeOption, palette.activeIndex)
      : undefined;

  useEffect(() => {
    if (!activeOptionId) return;
    document
      .getElementById(activeOptionId)
      ?.scrollIntoView?.({ block: "nearest" });
  }, [activeOptionId]);

  return (
    <div ref={wrapRef} className="agent-chat-composer-wrap">
      {notices}
      <MessageLengthNotice id={lengthNoticeId} bytes={valueBytes} />

      {palette ? (
        <div
          ref={paletteRef}
          id={paletteId}
          className="chat-slash-palette"
          role="listbox"
          aria-label={palette.label}
          // Any mouse button would otherwise move focus out of the textarea and
          // break arrow keys and Escape. Selection itself waits for click.
          onMouseDown={(event) => event.preventDefault()}
        >
          <div className="chat-slash-palette-head">
            <span>
              {palette.heading} ({palette.options.length})
            </span>
            {palette.note ? (
              <span id={noteId} className="chat-slash-palette-note">
                {palette.note}
              </span>
            ) : (
              <span className="chat-slash-palette-hint">
                ↑↓ navigate · Enter/Tab select · Esc close
              </span>
            )}
          </div>
          {palette.options.length === 0 ? (
            <div className="chat-slash-empty">{palette.emptyText}</div>
          ) : (
            <div className="chat-slash-items chat-slash-palette-list">
              {palette.options.map((option, idx) => (
                <button
                  key={option.key}
                  id={optionId(option, idx)}
                  type="button"
                  role="option"
                  tabIndex={-1}
                  aria-selected={idx === palette.activeIndex}
                  aria-disabled={option.disabled || undefined}
                  className={`chat-slash-item${idx === palette.activeIndex ? " is-active" : ""}`}
                  onMouseEnter={() => {
                    if (!option.disabled) palette.onActiveIndexChange(idx);
                  }}
                  onClick={() => {
                    if (!option.disabled) option.onSelect();
                  }}
                >
                  <div className="chat-slash-item-top">
                    <span className="chat-slash-item-name">{option.name}</span>
                    <span className="chat-slash-item-badge">
                      {option.badge}
                    </span>
                  </div>
                  <span className="chat-slash-item-desc">
                    {option.description}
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
        <div
          className={`agent-chat-composer-box${disabled ? " is-disabled" : ""}`}
        >
          <textarea
            ref={textareaRef}
            className="agent-chat-textarea"
            aria-label={textareaLabel}
            aria-autocomplete="list"
            aria-controls={paletteId}
            aria-activedescendant={activeOptionId}
            aria-invalid={lengthAria["aria-invalid"]}
            aria-describedby={
              [lengthAria["aria-describedby"], noteId]
                .filter(Boolean)
                .join(" ") || undefined
            }
            rows={2}
            placeholder={placeholder}
            value={value}
            disabled={disabled}
            onChange={(event) =>
              onValueChange(event.target.value, event.target.selectionStart)
            }
            onSelect={(event) =>
              onCaretChange?.(event.currentTarget.selectionStart)
            }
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
              {showSend ? (
                <button
                  type="submit"
                  className="inbox-btn inbox-btn-primary agent-chat-send-btn"
                  disabled={sendDisabled}
                >
                  {sendLabel}
                </button>
              ) : null}
              {trailingActions}
            </div>
          </div>
        </div>
      </form>
    </div>
  );
}
