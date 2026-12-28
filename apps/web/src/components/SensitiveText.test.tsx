import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import { SensitiveText } from "./SensitiveText";

describe("SensitiveText", () => {
  it("renders blurred by default without leaking the raw value in title, and toggles on click", async () => {
    const user = userEvent.setup();
    render(<SensitiveText value="alice@example.com" label="account email" />);

    const toggle = screen.getByRole("button", { name: "Reveal account email" });
    expect(toggle).toHaveAttribute("aria-pressed", "false");
    expect(toggle).toHaveAttribute("title", "Click to reveal");
    expect(toggle.className).not.toContain("is-revealed");
    expect(toggle).toHaveTextContent("alice@example.com");

    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-pressed", "true");
    expect(toggle).toHaveAttribute(
      "aria-label",
      "Hide account email: alice@example.com",
    );
    expect(toggle).toHaveAttribute("title", "Click to hide");
    expect(toggle.className).toContain("is-revealed");

    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-pressed", "false");
    expect(toggle.className).not.toContain("is-revealed");
  });
});
