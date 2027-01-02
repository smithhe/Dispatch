import type { FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type {
  OwnerTicketDetailResponse,
  OwnerTicketSummary,
  UpdateTicketRequest,
} from "../../types";
import { draftOf } from "./ticketDraft";
import type { TicketDraftState } from "./useTicketDraft";

/**
 * Saves the edited fields. Call this from the pane: the answer to a save is still dealt with
 * after another ticket is shown.
 */
export function useSaveTicketDraft({
  ticketId,
  ticket,
  draft: {
    titleDraft,
    descDraft,
    agentDraft,
    setSaveMessage,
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
  },
}: {
  ticketId: string | null;
  ticket: OwnerTicketSummary | undefined;
  draft: TicketDraftState;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const patchMutation = useMutation({
    mutationFn: (vars: {
      ticketId: string;
      body: UpdateTicketRequest;
      editRevision: number;
    }) => api.updateTicket(vars.ticketId, vars.body),
    onMutate: (vars) => {
      setPendingSavesByTicket((prev) => ({
        ...prev,
        [vars.ticketId]: (prev[vars.ticketId] ?? 0) + 1,
      }));
    },
    onSuccess: (updated, vars) => {
      delete pendingDraftsByTicketRef.current[vars.ticketId];
      delete failedSaveByTicketRef.current[vars.ticketId];
      queryClient.setQueryData<OwnerTicketDetailResponse>(
        ["ticket-detail", vars.ticketId],
        (prev) => (prev ? { ...prev, ticket: updated } : prev),
      );
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({
        queryKey: ["ticket-detail", vars.ticketId],
      });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });

      if (
        activeTicketIdRef.current !== vars.ticketId ||
        loadedTicketIdRef.current !== vars.ticketId
      ) {
        return;
      }
      savedDraftRef.current = draftOf(updated);
      if (
        editRevisionRef.current === vars.editRevision ||
        !isDirtyRef.current
      ) {
        setDirtyState(false);
        setSaveError(null);
        setSaveMessage("Saved changes.");
      } else {
        setSaveError(null);
        setSaveMessage("Saved previous changes — unsaved edits remain.");
      }
    },
    onError: (err, vars) => {
      const message =
        err instanceof ApiError ? err.message : "Failed to update ticket.";
      const pendingDraft = pendingDraftsByTicketRef.current[vars.ticketId];
      delete pendingDraftsByTicketRef.current[vars.ticketId];
      if (
        activeTicketIdRef.current !== vars.ticketId ||
        loadedTicketIdRef.current !== vars.ticketId
      ) {
        failedSaveByTicketRef.current[vars.ticketId] = {
          error: message,
          draft: pendingDraft
            ? {
                title: pendingDraft.title,
                description: pendingDraft.description,
                assignedAgentId: pendingDraft.assignedAgentId,
              }
            : {
                title: vars.body.title ?? "",
                description: vars.body.description ?? "",
                assignedAgentId: vars.body.assigned_agent_id ?? "",
              },
        };
        return;
      }
      const saved = queryClient.getQueryData<OwnerTicketDetailResponse>([
        "ticket-detail",
        vars.ticketId,
      ])?.ticket;
      savedDraftRef.current = saved ? draftOf(saved) : null;
      setDirtyState(true);
      setSaveMessage(null);
      setSaveError(message);
    },
    onSettled: (_data, _err, vars) => {
      inFlightTicketIdsRef.current.delete(vars.ticketId);
      setPendingSavesByTicket((prev) => {
        const nextCount = (prev[vars.ticketId] ?? 1) - 1;
        if (nextCount <= 0) {
          const next = { ...prev };
          delete next[vars.ticketId];
          return next;
        }
        return { ...prev, [vars.ticketId]: nextCount };
      });
    },
  });

  const isSavingActiveTicket = Boolean(
    ticket && (pendingSavesByTicket[ticket.id] ?? 0) > 0,
  );

  function handleSave(event: FormEvent) {
    event.preventDefault();
    if (
      !ticket ||
      ticket.id !== ticketId ||
      isSavingActiveTicket ||
      inFlightTicketIdsRef.current.has(ticket.id)
    ) {
      return;
    }
    const trimmedTitle = titleDraft.trim();
    if (!trimmedTitle) {
      setSaveError("Title must not be empty.");
      return;
    }
    const clearAssigned = !agentDraft && Boolean(ticket.assigned_agent_id);
    const editRevision = editRevisionRef.current;
    inFlightTicketIdsRef.current.add(ticket.id);
    const sentDraft = {
      title: trimmedTitle,
      description: descDraft,
      assignedAgentId: agentDraft,
    };
    pendingDraftsByTicketRef.current[ticket.id] = { ...sentDraft, editRevision };
    savedDraftRef.current = sentDraft;
    delete failedSaveByTicketRef.current[ticket.id];
    patchMutation.mutate({
      ticketId: ticket.id,
      editRevision,
      body: {
        title: trimmedTitle,
        description: descDraft,
        assigned_agent_id: agentDraft || undefined,
        clear_assigned_agent: clearAssigned,
      },
    });
  }

  return { isSavingActiveTicket, handleSave };
}
