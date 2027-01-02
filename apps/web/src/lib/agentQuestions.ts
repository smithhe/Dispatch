import { useCallback } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import type {
  AgentChatSessionDetailResponse,
  AgentQuestionItem,
  AnswerAgentQuestionRequest,
  CommsRoomDetailResponse,
} from "../types";
import { patchQueriesData } from "./queryRefresher";

/** DOM id of a question's card, so links and banners can scroll to it. */
export function questionElementId(questionId: string): string {
  return `question-${questionId}`;
}

export function isAgentQuestionItem(value: unknown): value is AgentQuestionItem {
  if (typeof value !== "object" || value === null) return false;
  const rec = value as Partial<AgentQuestionItem>;
  return (
    typeof rec.id === "string" &&
    typeof rec.status === "string" &&
    typeof rec.title === "string" &&
    typeof rec.created_at === "string" &&
    Array.isArray(rec.questions)
  );
}

/** Adds or replaces a question. A late "pending" copy never reopens a settled one. */
export function upsertAgentQuestion(
  questions: readonly AgentQuestionItem[] | undefined,
  next: AgentQuestionItem,
): AgentQuestionItem[] {
  const list = questions ?? [];
  const existing = list.find((q) => q.id === next.id);
  if (!existing) return [...list, next];
  if (existing.status !== "pending" && next.status === "pending") {
    return [...list];
  }
  return list.map((q) => (q.id === next.id ? next : q));
}

export interface AgentQuestionActions {
  answer: (
    question: AgentQuestionItem,
    body: AnswerAgentQuestionRequest,
  ) => Promise<void>;
  dismiss: (question: AgentQuestionItem) => Promise<void>;
}

/**
 * Answers or dismisses an inline question, then refreshes every surface that shows it:
 * its chat thread, its room, the inbox, and the counts in the navigation.
 */
export function useAgentQuestionActions(orgId?: string): AgentQuestionActions {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const refresh = useCallback(
    (question: AgentQuestionItem) => {
      const { chat_session_id: sessionId, comms_room_id: roomId } = question;
      const queryKeys: string[][] = [
        ["chat-sessions"],
        ["comms-rooms"],
        ["inbox"],
        ["dashboard"],
      ];
      if (sessionId) {
        queryKeys.push(["chat-session-detail", sessionId]);
        queryKeys.push(["chat-turns", sessionId]);
      }
      if (roomId) queryKeys.push(["comms-room-detail", roomId]);
      for (const queryKey of queryKeys) {
        void queryClient.invalidateQueries({ queryKey });
      }
    },
    [queryClient],
  );

  const settle = useCallback(
    async (
      question: AgentQuestionItem,
      request: () => Promise<AgentQuestionItem>,
    ) => {
      try {
        const updated = await request();
        // Show the outcome at once rather than after the refetch lands.
        if (updated.chat_session_id) {
          patchQueriesData<AgentChatSessionDetailResponse>(
            queryClient,
            { queryKey: ["chat-session-detail", updated.chat_session_id] },
            (prev) =>
              prev && {
                ...prev,
                questions: upsertAgentQuestion(prev.questions, updated),
              },
          );
        }
        if (updated.comms_room_id) {
          patchQueriesData<CommsRoomDetailResponse>(
            queryClient,
            { queryKey: ["comms-room-detail", updated.comms_room_id] },
            (prev) =>
              prev && {
                ...prev,
                questions: upsertAgentQuestion(prev.questions, updated),
              },
          );
        }
        refresh(updated);
      } catch (err) {
        // Settled or removed elsewhere: fetch what actually happened.
        if (
          err instanceof ApiError &&
          (err.status === 409 || err.status === 404)
        ) {
          refresh(question);
        }
        throw err;
      }
    },
    [queryClient, refresh],
  );

  const answer = useCallback<AgentQuestionActions["answer"]>(
    (question, body) =>
      settle(question, () => api.answerQuestion(question.id, body, { orgId })),
    [api, orgId, settle],
  );
  const dismiss = useCallback<AgentQuestionActions["dismiss"]>(
    (question) =>
      settle(question, () => api.dismissQuestion(question.id, { orgId })),
    [api, orgId, settle],
  );
  return { answer, dismiss };
}
