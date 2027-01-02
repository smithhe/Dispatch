import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type { TicketQuestionAnswers } from "./useTicketQuestionAnswers";

/** Submits an answer. Call this from the pane, so that it outlives the question's card. */
export function useResolveQuestionMutation({
  setSelectedOptionsByQuestion,
  setAnswerNotesByQuestion,
  setQuestionErrorById,
  setPendingQuestionCounts,
}: TicketQuestionAnswers) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const resolveQuestionMutation = useMutation({
    mutationFn: (vars: {
      ticketId: string;
      questionId: string;
      cardId: string;
      selectedOption?: string;
      note?: string;
    }) =>
      api.resolveInboxCard(vars.cardId, {
        action: vars.selectedOption ? "choose_alternative" : "accept",
        selected_option: vars.selectedOption,
        note: vars.note,
      }),
    onMutate: (vars) => {
      setQuestionErrorById((prev) => ({ ...prev, [vars.questionId]: null }));
      setPendingQuestionCounts((prev) => ({
        ...prev,
        [vars.questionId]: (prev[vars.questionId] ?? 0) + 1,
      }));
    },
    onSuccess: (_res, vars) => {
      setSelectedOptionsByQuestion((prev) => {
        const next = { ...prev };
        delete next[vars.questionId];
        return next;
      });
      setAnswerNotesByQuestion((prev) => {
        const next = { ...prev };
        delete next[vars.questionId];
        return next;
      });
      setQuestionErrorById((prev) => ({ ...prev, [vars.questionId]: null }));
      void queryClient.invalidateQueries({
        queryKey: ["ticket-detail", vars.ticketId],
      });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
    },
    onError: (err, vars) => {
      setQuestionErrorById((prev) => ({
        ...prev,
        [vars.questionId]:
          err instanceof ApiError
            ? err.message
            : "Failed to submit answer for this question.",
      }));
    },
    onSettled: (_data, _err, vars) => {
      setPendingQuestionCounts((prev) => {
        const nextCount = (prev[vars.questionId] ?? 1) - 1;
        if (nextCount <= 0) {
          const next = { ...prev };
          delete next[vars.questionId];
          return next;
        }
        return { ...prev, [vars.questionId]: nextCount };
      });
    },
  });

  return resolveQuestionMutation;
}

export type ResolveQuestionMutation = ReturnType<
  typeof useResolveQuestionMutation
>;
