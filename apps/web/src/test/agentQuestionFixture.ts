import type { AgentQuestionItem } from "../types";

/** A pending single-choice question asked in a chat thread. */
export function makeQuestion(
  overrides: Partial<AgentQuestionItem> = {},
): AgentQuestionItem {
  return {
    id: "q_1",
    org_id: "org_demo",
    source_kind: "chat",
    chat_session_id: "chat_1",
    asked_by_agent_id: "agent_lead",
    asked_by_agent_name: "Lead Engineer",
    title: "Pick a rollout plan",
    status: "pending",
    questions: [
      {
        id: "plan",
        header: "Rollout",
        prompt: "How should we ship this?",
        options: [
          {
            id: "canary",
            label: "Canary first",
            description: "One region for a day.",
            recommended: true,
          },
          { id: "all", label: "Everywhere at once" },
        ],
        allow_custom: true,
      },
    ],
    created_at: "2026-12-27T18:00:00Z",
    updated_at: "2026-12-27T18:00:00Z",
    ...overrides,
  };
}
