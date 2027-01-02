import type {
  InboxCardItem,
  InboxEvidenceItem,
  InboxResolutionAction,
  OwnerDecisionCardKind,
} from "../../types";

export function formatCardKindLabel(kind: OwnerDecisionCardKind): string {
  switch (kind) {
    case "clarification_question":
      return "Clarification";
    case "plan_action_approval":
      return "Plan approval";
    case "infra_exact_plan_approval":
      return "Infrastructure plan";
    case "escalation_hold_resolution":
      return "Hold or escalation";
  }
}

export function cardKindTone(
  kind: OwnerDecisionCardKind,
): "clarification" | "plan" | "infra" | "hold" {
  switch (kind) {
    case "clarification_question":
      return "clarification";
    case "plan_action_approval":
      return "plan";
    case "infra_exact_plan_approval":
      return "infra";
    case "escalation_hold_resolution":
      return "hold";
  }
}

export function formatResolutionActionLabel(action: InboxResolutionAction): string {
  switch (action) {
    case "accept":
      return "Accepted";
    case "choose_alternative":
      return "Alternative Chosen";
    case "request_changes":
      return "Changes Requested";
    case "ask_question":
      return "Question Asked";
  }
}

function pluralize(count: number, singular: string, plural: string): string {
  return `${count} ${count === 1 ? singular : plural}`;
}

export function isQuestionEvidence(evidence: InboxEvidenceItem): boolean {
  return evidence.kind.toLowerCase() === "question";
}

function normalizeText(text: string): string {
  return text.trim().replace(/\s+/g, " ").toLowerCase();
}

/**
 * The questions an agent actually asked, minus any the title or "why you" text
 * already spells out (the server may prefix it: "Agent requested ...: <question>").
 */
export function promotedQuestions(card: InboxCardItem): string[] {
  const title = normalizeText(card.title);
  const whyYou = normalizeText(card.why_you);
  const seen = new Set<string>(["", title, whyYou]);
  const questions: string[] = [];
  for (const evidence of card.evidence) {
    if (!isQuestionEvidence(evidence)) continue;
    const normalized = normalizeText(evidence.reference);
    if (seen.has(normalized) || whyYou.endsWith(`: ${normalized}`)) continue;
    seen.add(normalized);
    questions.push(evidence.reference);
  }
  return questions;
}

/** Accepting an infrastructure plan binds to these, so they are shown beside the buttons. */
export function isInfraPlanCard(card: InboxCardItem): boolean {
  return card.kind === "infra_exact_plan_approval";
}

export function formatTargetEnvironment(card: InboxCardItem): string | null {
  const environment = card.target_environment;
  return environment ? `${environment.name} (${environment.tier})` : null;
}

/** Names what the collapsed section holds so nothing is hidden silently. */
export function describeCardDetails(
  card: InboxCardItem,
  evidenceCount: number,
): string {
  const parts = ["Impact"];
  if (evidenceCount > 0) {
    parts.push(pluralize(evidenceCount, "evidence item", "evidence items"));
  }
  const followUps = card.follow_up_questions?.length ?? 0;
  if (followUps > 0) {
    parts.push(pluralize(followUps, "question asked", "questions asked"));
  }
  if (card.ticket_id) {
    parts.push("linked ticket");
  }
  if (!isInfraPlanCard(card)) {
    if (card.target_environment) parts.push("environment");
    if (card.plan_sha256) parts.push("plan digest");
  }
  return parts.join(", ");
}

export function isMonospaceEvidence(kind: string): boolean {
  const normalized = kind.toLowerCase();
  return (
    normalized === "artifact" ||
    normalized === "log" ||
    normalized === "diff" ||
    normalized === "commit" ||
    normalized === "pr" ||
    normalized === "file"
  );
}
