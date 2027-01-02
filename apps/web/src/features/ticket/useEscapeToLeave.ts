import { useEffect, type RefObject } from "react";
import { isEscapeClaimedElsewhere } from "../../lib/escapeKey";

/** Closes the pane on an Escape that nothing in front of it, or focused elsewhere, claims. */
export function useEscapeToLeave({
  ticketId,
  modalOpen,
  onClose,
  paneRef,
  requestLeave,
}: {
  ticketId: string | null;
  modalOpen: boolean;
  onClose: () => void;
  paneRef: RefObject<HTMLElement | null>;
  requestLeave: (leave: () => void) => void;
}) {
  useEffect(() => {
    if (!ticketId || modalOpen) return;
    function onKeyDown(e: KeyboardEvent) {
      if (
        e.key !== "Escape" ||
        isEscapeClaimedElsewhere(e, paneRef.current)
      ) {
        return;
      }
      e.preventDefault();
      requestLeave(onClose);
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [ticketId, modalOpen, onClose]);
}
