import { useEffect } from "react";
import type { OwnerTicketSummary } from "../../types";
import { draftOf } from "./ticketDraft";
import type { TicketDetailTab } from "./ticketDetailTab";
import type { TicketDraftState } from "./useTicketDraft";
import type { TicketQuestionAnswers } from "./useTicketQuestionAnswers";

/** Starts the pane over for another ticket, and keeps fields without edits up to date. */
export function useLoadTicketDraft({
  ticketId,
  ticket,
  draft: {
    isDirty,
    setSaveMessage,
    setSaveError,
    loadedTicketIdRef,
    editRevisionRef,
    pendingDraftsByTicketRef,
    failedSaveByTicketRef,
    savedDraftRef,
    setDirtyState,
    showDraft,
    showTicket,
  },
  answers: {
    setSelectedOptionsByQuestion,
    setAnswerNotesByQuestion,
    setQuestionErrorById,
  },
  setActiveTab,
}: {
  ticketId: string | null;
  ticket: OwnerTicketSummary | undefined;
  draft: TicketDraftState;
  answers: TicketQuestionAnswers;
  setActiveTab: (tab: TicketDetailTab) => void;
}) {
  useEffect(() => {
    if (!ticketId) {
      loadedTicketIdRef.current = null;
      editRevisionRef.current += 1;
      setDirtyState(false);
      setSaveMessage(null);
      setSaveError(null);
      return;
    }
    if (loadedTicketIdRef.current !== ticketId) {
      if (!ticket || ticket.id !== ticketId) {
        loadedTicketIdRef.current = null;
        editRevisionRef.current += 1;
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
        return;
      }
      loadedTicketIdRef.current = ticket.id;
      setActiveTab("overview");
      setSelectedOptionsByQuestion({});
      setAnswerNotesByQuestion({});
      setQuestionErrorById({});
      const pendingDraft = pendingDraftsByTicketRef.current[ticket.id];
      const failedSave = failedSaveByTicketRef.current[ticket.id];
      if (pendingDraft) {
        editRevisionRef.current = pendingDraft.editRevision;
        savedDraftRef.current = pendingDraft;
        showDraft(pendingDraft);
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
      } else if (failedSave) {
        delete failedSaveByTicketRef.current[ticket.id];
        editRevisionRef.current += 1;
        savedDraftRef.current = draftOf(ticket);
        showDraft(failedSave.draft);
        setDirtyState(true);
        setSaveMessage(null);
        setSaveError(failedSave.error);
      } else {
        editRevisionRef.current += 1;
        showTicket(ticket);
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
      }
    } else if (ticket && ticket.id === ticketId && !isDirty) {
      if (!pendingDraftsByTicketRef.current[ticket.id]) {
        showTicket(ticket);
      }
    }
  }, [ticketId, ticket, isDirty]);
}
