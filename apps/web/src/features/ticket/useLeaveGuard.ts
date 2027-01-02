import { useEffect, useRef, useState } from "react";
import type { TicketDraftState } from "./useTicketDraft";

/** Something that would close the pane or show another ticket, held until the owner decides. */
interface PendingLeave {
  leave: () => void;
  stay?: () => void;
}

/** Asks before anything that would discard edits to the ticket, and carries out the answer. */
export function useLeaveGuard({
  ticketId,
  draft: { hasUnsavedEdits, setDirtyState, setSaveMessage, setSaveError },
}: {
  ticketId: string | null;
  draft: TicketDraftState;
}) {
  // The ref decides who answers the question, the state shows it. Between two renders the
  // state would hand the same question to a second click.
  const pendingLeaveRef = useRef<PendingLeave | null>(null);
  const [isAskingToLeave, setIsAskingToLeave] = useState(false);

  /** Takes the question down and carries out its answer, if nothing has answered it yet. */
  function settlePendingLeave(answer: keyof PendingLeave) {
    const settled = pendingLeaveRef.current;
    pendingLeaveRef.current = null;
    setIsAskingToLeave(false);
    settled?.[answer]?.();
  }

  /** Asks about `next`. What was asked about before stays, or its navigation would hang. */
  function replacePendingLeave(next: PendingLeave) {
    settlePendingLeave("stay");
    pendingLeaveRef.current = next;
    setIsAskingToLeave(true);
  }

  /** Runs `leave` at once, or asks first when it would discard edits. */
  function requestLeave(leave: () => void) {
    if (!hasUnsavedEdits()) {
      leave();
      return;
    }
    replacePendingLeave({ leave });
  }

  function keepEditing() {
    settlePendingLeave("stay");
  }

  function discardEdits() {
    if (!pendingLeaveRef.current) return;
    setDirtyState(false);
    setSaveMessage(null);
    setSaveError(null);
    settlePendingLeave("leave");
  }

  /** Resolves to whether a navigation that would leave the ticket is to be blocked. */
  function askBeforeNavigating(nextTicketId: unknown): boolean | Promise<boolean> {
    if (nextTicketId === ticketId || !hasUnsavedEdits()) return false;
    return new Promise((resolve) => {
      replacePendingLeave({
        leave: () => resolve(false),
        stay: () => resolve(true),
      });
    });
  }

  // The question is about the edits to this ticket. Once another one is shown, or the pane is
  // gone, there is nothing left to ask, and a navigation must not wait for the answer.
  useEffect(() => () => settlePendingLeave("stay"), [ticketId]);

  return {
    isAskingToLeave,
    requestLeave,
    keepEditing,
    discardEdits,
    askBeforeNavigating,
  };
}
