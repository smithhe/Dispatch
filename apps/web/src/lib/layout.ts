export const MIN_AI_WIDTH = 280;
export const MAX_AI_WIDTH = 560;
export const DEFAULT_AI_WIDTH = 340;
export const AI_OVERLAY_BREAKPOINT = 900;
export const SIDEBAR_WIDTH_DESKTOP = 220;
export const MIN_MAIN_PANE_WIDTH = 380;
export const AI_RESIZE_KEY_STEP = 16;
export const AI_RESIZE_KEY_FAST_STEP = 40;

/**
 * Computes the maximum safe AI drawer width for the current viewport width so that
 * dragging the resizer on mid-size viewports (e.g. 901–960px) cannot crush `.main-pane`.
 */
export function computeMaxAiWidth(viewportWidth: number): number {
  if (!Number.isFinite(viewportWidth) || viewportWidth <= AI_OVERLAY_BREAKPOINT) {
    return MAX_AI_WIDTH;
  }
  const available = viewportWidth - SIDEBAR_WIDTH_DESKTOP - MIN_MAIN_PANE_WIDTH;
  return Math.min(MAX_AI_WIDTH, Math.max(MIN_AI_WIDTH, available));
}

export function clampAiWidth(width: number, viewportWidth: number): number {
  const maxWidth = computeMaxAiWidth(viewportWidth);
  return Math.min(maxWidth, Math.max(MIN_AI_WIDTH, Math.round(width)));
}

/**
 * Initial open state aligned strictly with the CSS `@media (max-width: 900px)` overlay breakpoint.
 */
export function initialAiDrawerOpen(viewportWidth?: number): boolean {
  if (typeof viewportWidth !== "number") {
    return true;
  }
  return viewportWidth > AI_OVERLAY_BREAKPOINT;
}
