import { useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type {
  BlockerInput,
  OwnerTicketSummary,
  TicketStage,
} from "../../types";

/**
 * Stage, stop, and resume mutations with the modals that confirm them. Call this from the view
 * rather than the modals: an in-flight change has to outlive its modal being closed or reopened.
 */
export function useBoardTicketActions() {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [blockPromptTicket, setBlockPromptTicket] =
    useState<OwnerTicketSummary | null>(null);
  const [completePromptTicket, setCompletePromptTicket] =
    useState<OwnerTicketSummary | null>(null);
  const [stopPromptTicket, setStopPromptTicket] =
    useState<OwnerTicketSummary | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);

  const blockPromptTicketRef = useRef<OwnerTicketSummary | null>(null);
  const completePromptTicketRef = useRef<OwnerTicketSummary | null>(null);
  const stopPromptTicketRef = useRef<OwnerTicketSummary | null>(null);
  blockPromptTicketRef.current = blockPromptTicket;
  completePromptTicketRef.current = completePromptTicket;
  stopPromptTicketRef.current = stopPromptTicket;

  const hasOpenModal = Boolean(
    blockPromptTicket || completePromptTicket || stopPromptTicket,
  );

  const stageMutation = useMutation({
    mutationFn: (vars: {
      ticketId: string;
      targetStage?: TicketStage;
      blocker?: BlockerInput;
      verified?: boolean;
      prMerged?: boolean;
    }) =>
      api.transitionTicketStage(vars.ticketId, {
        target_stage: vars.targetStage,
        blocker: vars.blocker,
        verified: vars.verified,
        pr_merged: vars.prMerged,
      }),
    onSuccess: (_updated, vars) => {
      const openStageTicketId =
        blockPromptTicketRef.current?.id ?? completePromptTicketRef.current?.id;
      if (!openStageTicketId || openStageTicketId === vars.ticketId) {
        setActionError(null);
      }
      setBlockPromptTicket((curr) =>
        curr?.id === vars.ticketId ? null : curr,
      );
      setCompletePromptTicket((curr) =>
        curr?.id === vars.ticketId ? null : curr,
      );
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({
        queryKey: ["ticket-detail", vars.ticketId],
      });
    },
    onError: (err, vars) => {
      const openStageTicketId =
        blockPromptTicketRef.current?.id ?? completePromptTicketRef.current?.id;
      if (openStageTicketId && openStageTicketId !== vars.ticketId) {
        return;
      }
      setActionError(
        err instanceof ApiError
          ? err.message
          : "Unable to transition ticket stage.",
      );
    },
  });

  const stopMutation = useMutation({
    mutationFn: (vars: { ticketId: string; reason: string }) =>
      api.stopTicket(vars.ticketId, { reason: vars.reason }),
    onSuccess: (_res, vars) => {
      const openStopTicketId = stopPromptTicketRef.current?.id;
      if (!openStopTicketId || openStopTicketId === vars.ticketId) {
        setActionError(null);
      }
      setStopPromptTicket((curr) => (curr?.id === vars.ticketId ? null : curr));
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err, vars) => {
      const openStopTicketId = stopPromptTicketRef.current?.id;
      if (openStopTicketId && openStopTicketId !== vars.ticketId) {
        return;
      }
      setActionError(
        err instanceof ApiError ? err.message : "Unable to stop ticket.",
      );
    },
  });

  const resumeMutation = useMutation({
    mutationFn: (ticketId: string) => api.resumeTicket(ticketId),
    onSuccess: () => {
      setActionError(null);
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Unable to resume ticket.",
      );
    },
  });

  function handleRequestStageChange(
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) {
    if (ticket.stage === targetStage) {
      return;
    }
    setActionError(null);
    if (targetStage === "blocked") {
      setBlockPromptTicket(ticket);
      return;
    }
    if (targetStage === "done") {
      setCompletePromptTicket(ticket);
      return;
    }
    stageMutation.mutate({ ticketId: ticket.id, targetStage });
  }

  return {
    blockPromptTicket,
    setBlockPromptTicket,
    completePromptTicket,
    setCompletePromptTicket,
    stopPromptTicket,
    setStopPromptTicket,
    hasOpenModal,
    actionError,
    setActionError,
    stageMutation,
    stopMutation,
    resumeMutation,
    handleRequestStageChange,
  };
}

export type BoardTicketActionsState = ReturnType<typeof useBoardTicketActions>;
