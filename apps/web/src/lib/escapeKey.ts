/**
 * Marks a surface that closes on Escape without being a modal dialog. Put it on the
 * surface's outermost element: `<aside data-escape-surface>`. A drawer that lies under
 * such a surface leaves the key to it.
 */
const ESCAPE_SURFACE = "[data-escape-surface]";

const MODAL_DIALOG =
  ':is([role="dialog"], [role="alertdialog"])[aria-modal="true"]';

/** A field whose suggestions or results are showing. */
const EXPANDED_FIELD =
  ':is(input, textarea, [role="combobox"])[aria-expanded="true"]';

/** A search field with a results popup. Escape leaves it even while the popup is closed. */
const POPUP_SEARCH_FIELD =
  ':is(input[type="search"], [role="searchbox"])[aria-controls]';

/**
 * Whether pressing Escape is meant for something other than `surface`, which also listens
 * for it: an input method's composition, a modal dialog, an open search or suggestion
 * popup, or a non-modal surface on top of it.
 */
export function isEscapeClaimedElsewhere(
  event: KeyboardEvent,
  surface: Element | null,
): boolean {
  if (event.defaultPrevented || isComposingKey(event)) return true;

  const isElsewhere = (element: Element) =>
    !surface || !(element.contains(surface) || surface.contains(element));
  const isShownElsewhere = [MODAL_DIALOG, EXPANDED_FIELD, ESCAPE_SURFACE].some(
    (selector) =>
      Array.from(document.querySelectorAll(selector)).some(isElsewhere),
  );
  if (isShownElsewhere) return true;

  const focused = document.activeElement;
  return Boolean(
    focused && focused.matches(POPUP_SEARCH_FIELD) && isElsewhere(focused),
  );
}

/**
 * Whether a key press belongs to an input method that is composing text, where Enter and
 * Escape pick or drop a candidate. Safari ends the composition before it reports the key,
 * which leaves only the legacy key code 229 to tell.
 */
export function isComposingKey(
  event: Pick<KeyboardEvent, "isComposing" | "keyCode">,
): boolean {
  return event.isComposing || event.keyCode === 229;
}
