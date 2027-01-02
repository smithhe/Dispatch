import { describe, expect, it } from "vitest";
import {
  AI_OVERLAY_BREAKPOINT,
  clampAiWidth,
  computeMaxAiWidth,
  MAX_AI_WIDTH,
  MIN_AI_WIDTH,
  MIN_MAIN_PANE_WIDTH,
  SIDEBAR_WIDTH_DESKTOP,
} from "./layout";

const VIEWPORTS = Array.from({ length: 200 }, (_, index) => 300 + index * 10);

describe("computeMaxAiWidth", () => {
  it("leaves the main pane its minimum width beside the sidebar and drawer", () => {
    for (const viewport of VIEWPORTS) {
      // Up to this width the drawer covers the page instead of sharing it.
      if (viewport <= AI_OVERLAY_BREAKPOINT) continue;
      const mainPane =
        viewport - SIDEBAR_WIDTH_DESKTOP - computeMaxAiWidth(viewport);
      expect(mainPane).toBeGreaterThanOrEqual(MIN_MAIN_PANE_WIDTH);
    }
  });

  it("gives the drawer exactly what the sidebar and the main pane leave it", () => {
    // 901 - 220 - 380 on the narrowest desktop; on a wide one, no more than the maximum of 560.
    expect(computeMaxAiWidth(901)).toBe(301);
    expect(computeMaxAiWidth(1440)).toBe(560);
  });

  it("allows the full width as an overlay or when the viewport is unknown", () => {
    for (const viewport of [320, AI_OVERLAY_BREAKPOINT, 0, NaN, Infinity]) {
      expect(computeMaxAiWidth(viewport)).toBe(MAX_AI_WIDTH);
    }
  });
});

describe("clampAiWidth", () => {
  it("always returns a whole width in range, which it then leaves alone", () => {
    for (const viewport of VIEWPORTS) {
      for (const width of [-50, 0, MIN_AI_WIDTH, 333.4, 412.5, 560, 9_999]) {
        const clamped = clampAiWidth(width, viewport);
        expect(Number.isInteger(clamped)).toBe(true);
        expect(clamped).toBeGreaterThanOrEqual(MIN_AI_WIDTH);
        expect(clamped).toBeLessThanOrEqual(computeMaxAiWidth(viewport));
        expect(clampAiWidth(clamped, viewport)).toBe(clamped);
      }
    }
  });

  it("keeps a width that already fits", () => {
    expect(clampAiWidth(340, 1440)).toBe(340);
    expect(clampAiWidth(340.4, 1440)).toBe(340);
  });
});
