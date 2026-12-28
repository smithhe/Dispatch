import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

afterEach(() => {
  cleanup();
});

if (typeof window !== "undefined") {
  window.scrollTo = () => {};
}

// jsdom does not yet implement the native dialog lifecycle.
if (!HTMLDialogElement.prototype.showModal) {
  window.addEventListener("keydown", (event) => {
    if (event.key !== "Escape" || event.defaultPrevented) return;
    const dialogs = document.querySelectorAll("dialog[open]");
    dialogs[dialogs.length - 1]?.dispatchEvent(
      new Event("cancel", { cancelable: true }),
    );
  });
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true;
    this.querySelector<HTMLElement>("button, input")?.focus();
  };
  HTMLDialogElement.prototype.close = function () {
    this.open = false;
  };
}
