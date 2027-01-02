import {
  BlockTicketModal,
  CompleteTicketModal,
  StopTicketModal,
} from "../../components/StageModals";
import type { BoardTicketActionsState } from "./useBoardTicketActions";

/** Modals for Blocked metadata, Completion confirmation, and Stop Ticket */
export function BoardTicketModals({
  actions,
}: {
  actions: BoardTicketActionsState;
}) {
  const {
    blockPromptTicket,
    setBlockPromptTicket,
    completePromptTicket,
    setCompletePromptTicket,
    stopPromptTicket,
    setStopPromptTicket,
    actionError,
    setActionError,
    stageMutation,
    stopMutation,
  } = actions;

  return (
    <>
      <BlockTicketModal
        ticket={blockPromptTicket}
        pending={stageMutation.isPending}
        error={blockPromptTicket ? actionError : null}
        onCancel={() => {
          setBlockPromptTicket(null);
          setActionError(null);
        }}
        onConfirm={(blocker) => {
          if (!blockPromptTicket) return;
          stageMutation.mutate({
            ticketId: blockPromptTicket.id,
            targetStage: "blocked",
            blocker,
          });
        }}
      />

      <CompleteTicketModal
        ticket={completePromptTicket}
        pending={stageMutation.isPending}
        error={completePromptTicket ? actionError : null}
        onCancel={() => {
          setCompletePromptTicket(null);
          setActionError(null);
        }}
        onConfirm={({ verified, prMerged }) => {
          if (!completePromptTicket) return;
          stageMutation.mutate({
            ticketId: completePromptTicket.id,
            targetStage: "done",
            verified,
            prMerged,
          });
        }}
      />

      <StopTicketModal
        ticket={stopPromptTicket}
        pending={stopMutation.isPending}
        error={stopPromptTicket ? actionError : null}
        onCancel={() => {
          setStopPromptTicket(null);
          setActionError(null);
        }}
        onConfirm={(reason) => {
          if (!stopPromptTicket) return;
          stopMutation.mutate({ ticketId: stopPromptTicket.id, reason });
        }}
      />
    </>
  );
}
