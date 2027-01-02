import type { AttentionItem } from "../../types";

export interface ConsolidatedAttention {
  id: string;
  primary: AttentionItem;
  title: string;
  summary: string;
  tagLabel: string;
  tone: "danger" | "warning" | "review" | "info";
  secondaryHint?: string;
  createdAt?: string | null;
  destination: "inbox" | "ticket" | "projects";
}

function isGenericInboxSummary(summary: string): boolean {
  const normalized = summary.trim().toLowerCase();
  return (
    normalized === "" ||
    normalized === "pending owner decision card in inbox." ||
    normalized === "pending owner decision card in inbox"
  );
}

function cleanBlockerSummary(summary: string): string {
  const dashIdx = summary.indexOf(" — Owner:");
  if (dashIdx > 0) {
    return summary.slice(0, dashIdx).trim();
  }
  return summary.trim();
}

function classifyAttention(item: AttentionItem): {
  tagLabel: string;
  tone: ConsolidatedAttention["tone"];
} {
  switch (item.kind) {
    case "execution_hold":
      return { tagLabel: "Hold", tone: "danger" };
    case "stop_control":
      return { tagLabel: "Stopped", tone: "danger" };
    case "blocked_ticket":
      return { tagLabel: "Blocked", tone: "warning" };
    case "pending_decision":
      return { tagLabel: "Decision", tone: "review" };
    case "pending_question":
      return { tagLabel: "Question", tone: "info" };
  }
}

/**
 * Consolidates overlapping attention rows that belong to the same underlying
 * decision card or ticket so the Dashboard shows each real issue once.
 */
export function consolidateAttentionItems(
  items: readonly AttentionItem[],
): ConsolidatedAttention[] {
  const decisionByCardId = new Map<string, AttentionItem>();
  const decisionByTicketId = new Map<string, AttentionItem>();

  for (const item of items) {
    if (item.kind === "pending_decision") {
      if (item.decision_card_id) {
        decisionByCardId.set(item.decision_card_id, item);
      }
      if (item.ticket_id && !decisionByTicketId.has(item.ticket_id)) {
        decisionByTicketId.set(item.ticket_id, item);
      }
    }
  }

  const contextByCardId = new Map<
    string,
    {
      summary?: string;
      hasHold?: boolean;
      isBlocked?: boolean;
      createdAt?: string;
    }
  >();
  const absorbedIds = new Set<string>();

  for (const item of items) {
    if (item.kind === "pending_question" && item.decision_card_id) {
      const parent = decisionByCardId.get(item.decision_card_id);
      if (parent) {
        absorbedIds.add(item.id);
        const ctx = contextByCardId.get(parent.id) ?? {};
        if (!ctx.summary && item.title.trim()) {
          ctx.summary = item.title.trim();
        }
        if (!ctx.createdAt && item.created_at) {
          ctx.createdAt = item.created_at;
        }
        contextByCardId.set(parent.id, ctx);
      }
      continue;
    }

    if (
      (item.kind === "execution_hold" || item.kind === "blocked_ticket") &&
      item.ticket_id
    ) {
      const parent = decisionByTicketId.get(item.ticket_id);
      if (parent) {
        absorbedIds.add(item.id);
        const ctx = contextByCardId.get(parent.id) ?? {};
        if (item.kind === "execution_hold") {
          ctx.hasHold = true;
          if (item.summary.trim()) {
            ctx.summary = item.summary.trim();
          }
        } else {
          ctx.isBlocked = true;
          if (!ctx.summary && item.summary.trim()) {
            ctx.summary = cleanBlockerSummary(item.summary);
          }
        }
        if (!ctx.createdAt && item.created_at) {
          ctx.createdAt = item.created_at;
        }
        contextByCardId.set(parent.id, ctx);
      }
    }
  }

  const consolidated: ConsolidatedAttention[] = [];

  for (const item of items) {
    if (absorbedIds.has(item.id)) continue;

    const base = classifyAttention(item);
    const merged = contextByCardId.get(item.id);

    let tagLabel = base.tagLabel;
    let tone = base.tone;
    let secondaryHint: string | undefined;
    let summary =
      item.kind === "blocked_ticket"
        ? cleanBlockerSummary(item.summary)
        : item.summary.trim();
    let createdAt = item.created_at ?? null;

    if (merged) {
      if (merged.hasHold) {
        tagLabel = "Hold";
        tone = "danger";
      }
      if (merged.isBlocked) {
        secondaryHint = "Blocks ticket";
      }
      if (merged.summary && isGenericInboxSummary(summary)) {
        summary = merged.summary;
      }
      if (!createdAt && merged.createdAt) {
        createdAt = merged.createdAt;
      }
    }

    const destination: ConsolidatedAttention["destination"] =
      item.kind === "pending_decision" ||
      item.kind === "pending_question" ||
      item.decision_card_id
        ? "inbox"
        : item.ticket_id
          ? "ticket"
          : item.project_id
            ? "projects"
            : "inbox";

    consolidated.push({
      id: item.id,
      primary: item,
      title: item.title,
      summary: summary || "Action required",
      tagLabel,
      tone,
      secondaryHint,
      createdAt,
      destination,
    });
  }

  const tonePriority: Record<ConsolidatedAttention["tone"], number> = {
    danger: 0,
    warning: 1,
    review: 2,
    info: 3,
  };
  consolidated.sort((a, b) => tonePriority[a.tone] - tonePriority[b.tone]);

  return consolidated;
}
