import { useState } from "react";

export const CUSTOM_ANSWER_OPTION = "__custom_answer__";

/** The answers being written to the ticket's questions, by question. */
export function useTicketQuestionAnswers() {
  const [selectedOptionsByQuestion, setSelectedOptionsByQuestion] = useState<
    Record<string, string>
  >({});
  const [answerNotesByQuestion, setAnswerNotesByQuestion] = useState<
    Record<string, string>
  >({});
  const [questionErrorById, setQuestionErrorById] = useState<
    Record<string, string | null>
  >({});
  const [pendingQuestionCounts, setPendingQuestionCounts] = useState<
    Record<string, number>
  >({});

  return {
    selectedOptionsByQuestion,
    setSelectedOptionsByQuestion,
    answerNotesByQuestion,
    setAnswerNotesByQuestion,
    questionErrorById,
    setQuestionErrorById,
    pendingQuestionCounts,
    setPendingQuestionCounts,
  };
}

export type TicketQuestionAnswers = ReturnType<typeof useTicketQuestionAnswers>;
