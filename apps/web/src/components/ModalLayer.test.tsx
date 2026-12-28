import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { ModalLayer } from "./ModalLayer";

describe("ModalLayer", () => {
  it("focuses the dialog on open when no descendant is focused and invokes onDismiss at most once per Escape", () => {
    const onDismiss = vi.fn();
    render(
      <ModalLayer labelledBy="modal-title" onDismiss={onDismiss}>
        <div className="modal-dialog">
          <h2 id="modal-title">Static Modal</h2>
          <p>No focusable controls inside.</p>
        </div>
      </ModalLayer>,
    );

    const dialog = screen.getByRole("dialog", { name: "Static Modal" });
    expect(dialog).toHaveAttribute("tabindex", "-1");
    expect(document.activeElement).toBe(dialog);

    // Simulate both Escape keydown and native cancel firing synchronously for the same press.
    fireEvent.keyDown(dialog, { key: "Escape" });
    fireEvent(dialog, new Event("cancel", { cancelable: true }));

    expect(onDismiss).toHaveBeenCalledTimes(1);
  });

  it("ignores backdrop clicks started inside the modal dialog and dismisses only when press and click both target the backdrop", () => {
    const onDismiss = vi.fn();
    render(
      <ModalLayer labelledBy="drag-modal-title" onDismiss={onDismiss}>
        <div className="modal-dialog">
          <h2 id="drag-modal-title">Draggable Text Modal</h2>
          <p>Selectable modal body text</p>
        </div>
      </ModalLayer>,
    );

    const dialog = screen.getByRole("dialog", { name: "Draggable Text Modal" });
    const bodyText = screen.getByText("Selectable modal body text");

    // Drag selection starting inside .modal-dialog and releasing over <dialog> backdrop must NOT dismiss.
    fireEvent.pointerDown(bodyText);
    fireEvent.mouseDown(bodyText);
    fireEvent.click(dialog);
    expect(onDismiss).not.toHaveBeenCalled();

    // Direct press + click on the backdrop DOES dismiss.
    fireEvent.pointerDown(dialog);
    fireEvent.mouseDown(dialog);
    fireEvent.click(dialog);
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });
});
