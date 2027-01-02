import { useRef, useState } from "react";
import type { OwnerTicketSummary } from "../../types";
import { draftOf, isSameDraft, type TicketDraft } from "./ticketDraft";

/**
 * The edited fields, and what is known about saving them. Call this from the pane, which stays
 * mounted between tickets: a save under way has to outlive the ticket being left.
 */
export function useTicketDraft(ticketId: string | null) {
  const [titleDraft, setTitleDraft] = useState("");
  const [descDraft, setDescDraft] = useState("");
  const [agentDraft, setAgentDraft] = useState("");
  const [isDirty, setIsDirty] = useState(false);
  const [saveMessage, setSaveMessage] = useState<string | null>(null);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [pendingSavesByTicket, setPendingSavesByTicket] = useState<
    Record<string, number>
  >({});
  const loadedTicketIdRef = useRef<string | null>(null);
  const activeTicketIdRef = useRef<string | null>(ticketId);
  const editRevisionRef = useRef(0);
  const isDirtyRef = useRef(false);
  const inFlightTicketIdsRef = useRef<Set<string>>(new Set());
  const pendingDraftsByTicketRef = useRef<
    Record<string, TicketDraft & { editRevision: number }>
  >({});
  const failedSaveByTicketRef = useRef<
    Record<string, { error: string; draft: TicketDraft }>
  >({});
  // What the fields are compared with: the ticket as it was loaded or last sent to be saved.
  const savedDraftRef = useRef<TicketDraft | null>(null);
  activeTicketIdRef.current = ticketId;

  function setDirtyState(next: boolean) {
    isDirtyRef.current = next;
    setIsDirty(next);
  }

  function showDraft(draft: TicketDraft) {
    setTitleDraft(draft.title);
    setDescDraft(draft.description);
    setAgentDraft(draft.assignedAgentId);
  }

  function showTicket(shown: OwnerTicketSummary) {
    const draft = draftOf(shown);
    savedDraftRef.current = draft;
    showDraft(draft);
  }

  function editDraft(change: Partial<TicketDraft>) {
    const next = {
      title: titleDraft,
      description: descDraft,
      assignedAgentId: agentDraft,
      ...change,
    };
    editRevisionRef.current += 1;
    showDraft(next);
    setDirtyState(
      !savedDraftRef.current || !isSameDraft(next, savedDraftRef.current),
    );
    setSaveMessage(null);
    setSaveError(null);
  }

  /** Edits that leaving would lose. Those being saved are not: a failed save restores them. */
  function hasUnsavedEdits(): boolean {
    const saving = ticketId
      ? pendingDraftsByTicketRef.current[ticketId]
      : undefined;
    return (
      isDirtyRef.current && saving?.editRevision !== editRevisionRef.current
    );
  }

  return {
    titleDraft,
    descDraft,
    agentDraft,
    isDirty,
    saveMessage,
    setSaveMessage,
    saveError,
    setSaveError,
    pendingSavesByTicket,
    setPendingSavesByTicket,
    loadedTicketIdRef,
    activeTicketIdRef,
    editRevisionRef,
    isDirtyRef,
    inFlightTicketIdsRef,
    pendingDraftsByTicketRef,
    failedSaveByTicketRef,
    savedDraftRef,
    setDirtyState,
    showDraft,
    showTicket,
    editDraft,
    hasUnsavedEdits,
  };
}

export type TicketDraftState = ReturnType<typeof useTicketDraft>;
