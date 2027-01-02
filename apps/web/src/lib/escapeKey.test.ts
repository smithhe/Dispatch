import { afterEach, describe, expect, it } from "vitest";
import { isComposingKey, isEscapeClaimedElsewhere } from "./escapeKey";

afterEach(() => {
  document.body.innerHTML = "";
});

/** Whether `#surface` has to leave Escape to something else on a page with this markup. */
function isClaimed(
  markup: string,
  { focus, press }: { focus?: string; press?: KeyboardEventInit } = {},
): boolean {
  document.body.innerHTML = markup;
  if (focus) document.querySelector<HTMLElement>(focus)!.focus();
  return isEscapeClaimedElsewhere(
    new KeyboardEvent("keydown", { key: "Escape", ...press }),
    document.querySelector("#surface"),
  );
}

const SURFACE = `<aside id="surface" data-escape-surface><input id="own" /></aside>`;
const GLOBAL_SEARCH = (expanded: boolean) =>
  `<input id="search" type="search" aria-controls="results" aria-expanded="${expanded}" />`;

describe("isEscapeClaimedElsewhere", () => {
  it("leaves the key to the surface when nothing else is open", () => {
    expect(isClaimed(SURFACE)).toBe(false);
    expect(isClaimed(SURFACE, { focus: "#own" })).toBe(false);
  });

  it.each([
    ["a modal dialog", `<div role="dialog" aria-modal="true"></div>`],
    ["a modal alert dialog", `<div role="alertdialog" aria-modal="true"></div>`],
    ["an open search popup", GLOBAL_SEARCH(true)],
    ["an open combobox", `<div role="combobox" aria-expanded="true"></div>`],
    ["open suggestions", `<textarea aria-expanded="true"></textarea>`],
    ["another surface", `<aside data-escape-surface></aside>`],
  ])("yields to %s", (_what, markup) => {
    expect(isClaimed(SURFACE + markup)).toBe(true);
  });

  it("yields to a focused search field even while its popup is closed", () => {
    const page = SURFACE + GLOBAL_SEARCH(false);
    expect(isClaimed(page, { focus: "#search" })).toBe(true);
    expect(isClaimed(page, { focus: "#own" })).toBe(false);
  });

  it.each([
    ["a dialog that is not modal", `<div role="dialog"></div>`],
    ["a search field without a popup", `<input id="other" type="search" />`],
    ["an expanded disclosure", `<button id="other" aria-expanded="true"></button>`],
    ["the styling of a search", `<input id="other" class="search-input" />`],
    ["the styling of a pane", `<div class="detail-pane"></div>`],
  ])("does not yield to %s", (_what, markup) => {
    const focus = markup.includes("other") ? "#other" : undefined;
    expect(isClaimed(SURFACE + markup, { focus })).toBe(false);
  });

  it("does not yield to what the surface contains or is part of", () => {
    expect(
      isClaimed(
        `<div role="dialog" aria-modal="true"><aside id="surface">${GLOBAL_SEARCH(true)}</aside></div>`,
        { focus: "#search" },
      ),
    ).toBe(false);
  });

  it("yields to whatever already handled the key", () => {
    document.body.innerHTML = SURFACE;
    const event = new KeyboardEvent("keydown", {
      key: "Escape",
      cancelable: true,
    });
    event.preventDefault();
    expect(
      isEscapeClaimedElsewhere(event, document.querySelector("#surface")),
    ).toBe(true);
  });

  it("yields to an input method that is composing text", () => {
    expect(isClaimed(SURFACE, { press: { isComposing: true } })).toBe(true);
  });
});

describe("isComposingKey", () => {
  it("knows a composition by its flag or by its legacy key code", () => {
    expect(isComposingKey({ isComposing: false, keyCode: 13 })).toBe(false);
    expect(isComposingKey({ isComposing: true, keyCode: 13 })).toBe(true);
    expect(isComposingKey({ isComposing: false, keyCode: 229 })).toBe(true);
  });
});
