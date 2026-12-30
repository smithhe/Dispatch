import { createRef } from "react";
import { fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ChatComposer, type SlashPaletteEntry } from "./ChatComposer";

const entries = (count: number): SlashPaletteEntry[] =>
  Array.from({ length: count }, (_, i) => ({
    kind: "command",
    name: `command-${i}`,
    description: "",
    badge: "Command",
  }));

describe("ChatComposer palette fit", () => {
  afterEach(() => vi.restoreAllMocks());

  /** Fakes layout: the composer's top edge and height, and the palette's content height. */
  function setup(initial: { top: number; contentHeight: number }) {
    const layout = { ...initial };
    const isWrap = (el: Element) =>
      el.classList.contains("agent-chat-composer-wrap");
    const rect = vi
      .spyOn(HTMLElement.prototype, "getBoundingClientRect")
      .mockImplementation(function (this: HTMLElement) {
        return { top: isWrap(this) ? layout.top : 0 } as DOMRect;
      });
    vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockImplementation(
      function (this: HTMLElement) {
        return isWrap(this) ? 160 : 0;
      },
    );
    vi.spyOn(Element.prototype, "scrollHeight", "get").mockImplementation(
      () => layout.contentHeight,
    );
    const wrapRef = createRef<HTMLDivElement>();
    const textareaRef = createRef<HTMLTextAreaElement>();
    const ui = (count: number) => (
      <ChatComposer
        wrapRef={wrapRef}
        textareaRef={textareaRef}
        textareaLabel="Message"
        placeholder=""
        value=""
        disabled={false}
        onValueChange={() => {}}
        onKeyDown={() => {}}
        onSubmit={() => {}}
        slash={{
          open: true,
          query: "",
          entries: entries(count),
          activeIndex: 0,
          onActiveIndexChange: () => {},
          onSelect: () => {},
          onToggle: () => {},
        }}
        sendLabel="Send"
        sendDisabled={false}
      />
    );
    const { rerender } = render(ui(8));
    return {
      layout,
      rect,
      palette: screen.getByRole("listbox"),
      showEntries: (count: number) => rerender(ui(count)),
    };
  }

  it("covers the draft only as far as the listed entries need", () => {
    const { layout, palette, showEntries } = setup({
      top: 100,
      contentHeight: 400,
    });
    // 92px above the composer, and a full list wants at least 150px.
    expect(palette.style.maxHeight).toBe("150px");
    expect(palette.style.marginBottom).toBe("-58px");
    layout.contentHeight = 70;
    showEntries(1);
    expect(palette.style.marginBottom).toBe("0px");
  });

  it("never slides below the composer, and ignores scrolling elsewhere", () => {
    const { layout, rect, palette } = setup({ top: 400, contentHeight: 400 });
    expect(palette.style.marginBottom).toBe("0px");

    rect.mockClear();
    fireEvent.scroll(palette);
    fireEvent.scroll(screen.getByLabelText("Message"));
    expect(rect).not.toHaveBeenCalled();

    layout.top = -300;
    fireEvent.scroll(document);
    expect(palette.style.marginBottom).toBe("-152px");
    layout.top = 400;
    fireEvent.scroll(window);
    expect(palette.style.marginBottom).toBe("0px");
  });
});
