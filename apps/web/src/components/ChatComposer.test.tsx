import { createRef, useState } from "react";
import { fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ChatComposer,
  type ChatComposerMentionPalette,
  type SlashPaletteEntry,
} from "./ChatComposer";
import { messageByteLength } from "./ErrorBanner";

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
        valueBytes={0}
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

describe("ChatComposer message length", () => {
  function Composer({ mention }: { mention?: ChatComposerMentionPalette }) {
    const [value, setValue] = useState("");
    const [wrapRef] = useState(() => createRef<HTMLDivElement>());
    const [textareaRef] = useState(() => createRef<HTMLTextAreaElement>());
    return (
      <ChatComposer
        wrapRef={wrapRef}
        textareaRef={textareaRef}
        textareaLabel="Message"
        placeholder=""
        value={value}
        valueBytes={messageByteLength(value)}
        disabled={false}
        onValueChange={setValue}
        onKeyDown={() => {}}
        onSubmit={() => {}}
        slash={{
          open: false,
          query: "",
          entries: [],
          activeIndex: 0,
          onActiveIndexChange: () => {},
          onSelect: () => {},
          onToggle: () => {},
        }}
        mention={mention}
        sendLabel="Send"
        sendDisabled={false}
      />
    );
  }

  it("keeps all of a pasted text that is too long, and says so", async () => {
    const user = userEvent.setup();
    render(<Composer />);
    const textarea = screen.getByRole("textbox", { name: "Message" });
    expect(textarea).not.toHaveAttribute("aria-invalid");
    expect(textarea).not.toHaveAttribute("aria-describedby");

    await user.click(textarea);
    // One byte to a character, so a limit in characters would cut it off in silence.
    await user.paste("a".repeat(8193));
    expect(textarea).toHaveValue("a".repeat(8193));
    expect(screen.getByRole("alert")).toHaveTextContent(
      "This message exceeds the 8,192-byte limit.",
    );
    expect(textarea).toBeInvalid();
    expect(textarea).toHaveAccessibleDescription(
      "This message exceeds the 8,192-byte limit. 8,193 / 8,192 bytes",
    );

    await user.keyboard("{Backspace}");
    expect(screen.queryByRole("alert")).toBeNull();
    expect(textarea).toBeValid();
    expect(textarea).toHaveAccessibleDescription("8,192 / 8,192 bytes");
  });

  it("describes the field with the note of its palette as well", async () => {
    render(
      <Composer
        mention={{
          open: true,
          query: "",
          entries: [],
          activeIndex: -1,
          note: "Max 3 mentions per message",
          onActiveIndexChange: () => {},
          onSelect: () => {},
        }}
      />,
    );
    const textarea = screen.getByRole("textbox", { name: "Message" });
    expect(textarea).toHaveAccessibleDescription("Max 3 mentions per message");
    fireEvent.change(textarea, { target: { value: "a".repeat(8192) } });
    expect(textarea).toHaveAccessibleDescription(
      "8,192 / 8,192 bytes Max 3 mentions per message",
    );
  });
});
