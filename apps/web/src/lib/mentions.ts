import { formatAgentRoleLabel } from "./formatRole";

/** Server-side cap on distinct agents a single room message can mention. */
export const MAX_MENTIONS = 2;

export interface MentionParticipant {
  agent_id: string;
  agent_name: string;
  agent_role?: string;
}

export interface MentionMatch {
  /** Index of the `@`. */
  start: number;
  /** Index just past the matched name or ID. */
  end: number;
  /** One agent, or several when a bare name is shared by more than one participant. */
  agentIds: string[];
}

export interface ActiveMentionQuery {
  /** Index of the `@` that opened the query. */
  start: number;
  /** Text between the `@` and the caret. */
  query: string;
}

const BEFORE_MENTION = /[\s([{]/;
const AFTER_MENTION = /[\s,.:;!?)\]}'"’”…—]/;

function canStartMention(draft: string, atIndex: number): boolean {
  return atIndex === 0 || BEFORE_MENTION.test(draft.charAt(atIndex - 1));
}

function qualifiedName(participant: MentionParticipant): string {
  return `${participant.agent_name.trim()} (${participant.agent_id})`;
}

/** Everything that can follow `@`, longest first so `@Lead Engineer` beats `@Lead`. */
function mentionTokens(participants: readonly MentionParticipant[]) {
  const byText = new Map<string, Set<string>>();
  function add(text: string, agentId: string) {
    const key = text.toLowerCase();
    if (!key) return;
    byText.set(key, (byText.get(key) ?? new Set()).add(agentId));
  }
  for (const p of participants) {
    add(p.agent_name.trim(), p.agent_id);
    add(qualifiedName(p), p.agent_id);
  }
  // An ID always means its own agent, even if someone else is named after it.
  for (const p of participants) {
    byText.set(p.agent_id.toLowerCase(), new Set([p.agent_id]));
  }
  return [...byText]
    .map(([text, ids]) => ({ text, agentIds: [...ids] }))
    .sort((a, b) => b.text.length - a.text.length);
}

/** Every `@name`, `@agent_id`, or `@Name (agent_id)` in the draft, in order. */
export function findMentions(
  draft: string,
  participants: readonly MentionParticipant[],
): MentionMatch[] {
  const matches: MentionMatch[] = [];
  let at = draft.indexOf("@");
  if (at === -1) return matches;

  const tokens = mentionTokens(participants);
  while (at !== -1) {
    let next = at + 1;
    if (canStartMention(draft, at)) {
      const nameStart = at + 1;
      const token = tokens.find(({ text }) => {
        const end = nameStart + text.length;
        return (
          draft.slice(nameStart, end).toLowerCase() === text &&
          (end === draft.length || AFTER_MENTION.test(draft.charAt(end)))
        );
      });
      if (token) {
        next = nameStart + token.text.length;
        matches.push({ start: at, end: next, agentIds: token.agentIds });
      }
    }
    at = draft.indexOf("@", next);
  }
  return matches;
}

function distinctAgentIds(matches: readonly MentionMatch[]): string[] {
  return [
    ...new Set(
      matches.flatMap((m) => (m.agentIds.length === 1 ? m.agentIds : [])),
    ),
  ];
}

/**
 * Distinct agents mentioned in the draft, in order of first appearance. A bare name
 * shared by several participants identifies nobody; see `mentionProblem`.
 */
export function extractMentionedAgentIds(
  draft: string,
  activeParticipants: readonly MentionParticipant[],
): string[] {
  return distinctAgentIds(findMentions(draft, activeParticipants));
}

/** Why the draft's mentions cannot be sent as written, or null when they can. */
export function mentionProblem(
  draft: string,
  activeParticipants: readonly MentionParticipant[],
): string | null {
  const matches = findMentions(draft, activeParticipants);
  if (distinctAgentIds(matches).length > MAX_MENTIONS) {
    return `Mention at most ${MAX_MENTIONS} agents per message`;
  }
  const ambiguous = matches.find((m) => m.agentIds.length > 1);
  if (ambiguous) {
    const sharers = activeParticipants.filter((p) =>
      ambiguous.agentIds.includes(p.agent_id),
    );
    const choices = sharers.map((p) => `@${qualifiedName(p)}`).join(" or ");
    return `More than one agent is named ${sharers[0]?.agent_name.trim()}. Use ${choices}`;
  }
  return null;
}

/** The `@…` being typed at the caret, if any. The query may contain spaces. */
export function findActiveMentionQuery(
  draft: string,
  caretIndex: number,
): ActiveMentionQuery | null {
  const beforeCaret = draft.slice(0, Math.max(0, caretIndex));
  for (
    let at = beforeCaret.lastIndexOf("@");
    at !== -1;
    at = at === 0 ? -1 : beforeCaret.lastIndexOf("@", at - 1)
  ) {
    if (!canStartMention(beforeCaret, at)) continue;
    const query = beforeCaret.slice(at + 1);
    return /^\s|\n/.test(query) ? null : { start: at, query };
  }
  return null;
}

/**
 * Participants matching a query by name, role, or ID, best name matches first.
 * Once the query contains a space it must still match a name, so that ordinary
 * prose after a finished mention matches nobody.
 */
export function searchMentionParticipants<T extends MentionParticipant>(
  query: string,
  participants: readonly T[],
): T[] {
  const q = query.toLowerCase();
  function rank(p: T): number {
    // Shared names include the ID here, so `@Builder (agent_…` keeps matching.
    const name = mentionText(p, participants).toLowerCase();
    if (name.startsWith(q)) return 0;
    if (p.agent_name.toLowerCase().includes(q)) return 1;
    const role = p.agent_role ?? "";
    if (
      role.toLowerCase().includes(q) ||
      formatAgentRoleLabel(role).toLowerCase().includes(q)
    ) {
      return 2;
    }
    // One or two characters would hit most generated IDs.
    if (q.length > 2 && p.agent_id.toLowerCase().includes(q)) return 2;
    return 3;
  }
  const ranked = participants
    .map((participant) => ({ participant, rank: rank(participant) }))
    .filter((entry) => entry.rank < 3)
    .sort((a, b) => a.rank - b.rank);
  if (/\s/.test(q) && !ranked.some((entry) => entry.rank < 2)) return [];
  return ranked.map((entry) => entry.participant);
}

/** Text after `@` that mentions exactly this participant: the name unless it is shared. */
export function mentionText(
  participant: MentionParticipant,
  participants: readonly MentionParticipant[],
): string {
  const name = participant.agent_name.trim();
  const ids = extractMentionedAgentIds(`@${name}`, participants);
  return ids[0] === participant.agent_id ? name : qualifiedName(participant);
}
