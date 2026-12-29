import { formatAgentRoleLabel } from "./formatRole";

/** Server-side cap on distinct agents a single room message can mention. */
export const MAX_MENTIONS = 3;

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
  /**
   * One agent, several when a bare name is shared by more than one participant, or
   * none when `staleQualifier` is set.
   */
  agentIds: string[];
  /** Set for a valid `@Name (agent_id)`, whose qualifier is part of the mention. */
  qualified?: true;
  /** The ID in `@Name (agent_id)` when no participant has both that name and that ID. */
  staleQualifier?: string;
  /**
   * Set when the text before a stale qualifier is nobody's current name. It may still be
   * prose, so where the mention starts is all that is certain.
   */
  unknownName?: true;
}

export interface MentionCompletion {
  /** Text inserted after `@`. */
  label: string;
  draft: string;
  /** Caret position just past the inserted mention. */
  caret: number;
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

/**
 * Case-folds one code point at a time, so folded text can be matched against a draft
 * without assuming both have the same length: "İ" lowercases to two code units.
 */
function foldChar(char: string): string {
  return char.normalize("NFD").toLowerCase().replace(/ς/g, "σ");
}

function fold(text: string): string {
  return Array.from(text, foldChar).join("");
}

/** Equal for names that `@name` cannot tell apart. */
export function mentionNameKey(name: string): string {
  return fold(name.trim());
}

/** Index in `draft` just past `folded` when it occurs at `from`, or -1. */
function matchFoldedAt(draft: string, from: number, folded: string): number {
  let end = from;
  let matched = 0;
  while (matched < folded.length) {
    const codePoint = draft.codePointAt(end);
    if (codePoint === undefined) return -1;
    const char = String.fromCodePoint(codePoint);
    const foldedChar = foldChar(char);
    if (!folded.startsWith(foldedChar, matched)) return -1;
    matched += foldedChar.length;
    end += char.length;
  }
  return end;
}

const QUALIFIER = /[^\S\n]*\([^\S\n]*([^\s()]+)[^\S\n]*\)/y;
/** Unknown IDs need the underscore, so that prose like `(agent-based)` is left alone. */
const GENERATED_ID = /^agent_./i;
const WORD = String.raw`[^\s@()[\]{},;:!?]+`;
const GAP = String.raw`[^\S\n]`;
/** Most words a former name can have. Anything longer before a qualifier is prose. */
const MAX_NAME_WORDS = 3;
/** The rest of `@Lead Engineer (agent_id)` after `@Lead`. */
const EXTRA_WORDS = new RegExp(
  `(?:${GAP}+${WORD}){1,${MAX_NAME_WORDS - 1}}(?=${GAP}*\\()`,
  "y",
);
/** All of a former name that starts with nobody's current name. */
const FORMER_NAME = new RegExp(
  `${WORD}(?:${GAP}+${WORD}){0,${MAX_NAME_WORDS - 1}}(?=${GAP}*\\()`,
  "y",
);

function foldedWords(text: string): string[] {
  return fold(text).split(/\s+/).filter(Boolean);
}

/** Index just past a match of the sticky `pattern` at `from`, or -1. */
function matchPatternAt(pattern: RegExp, draft: string, from: number): number {
  pattern.lastIndex = from;
  return pattern.test(draft) ? pattern.lastIndex : -1;
}

function endsMention(draft: string, end: number): boolean {
  return end === draft.length || AFTER_MENTION.test(draft.charAt(end));
}

/** Finds the mention, if any, whose name starts at `nameStart`. */
function createMentionMatcher(
  participants: readonly MentionParticipant[],
  knownAgents: readonly MentionParticipant[],
) {
  const everyone = [...participants, ...knownAgents];
  const knownIds = new Set(everyone.map((p) => fold(p.agent_id)));
  // Longest first, so `@Lead Engineer` beats `@Lead`.
  const names = [...new Set(everyone.map((p) => mentionNameKey(p.agent_name)))]
    .filter(Boolean)
    .sort((a, b) => b.length - a.length);

  const byText = new Map<string, Set<string>>();
  for (const p of participants) {
    const key = mentionNameKey(p.agent_name);
    if (!key) continue;
    byText.set(key, (byText.get(key) ?? new Set()).add(p.agent_id));
  }
  // An ID always means its own agent, even if someone else is named after it.
  for (const p of participants) {
    byText.set(fold(p.agent_id), new Set([p.agent_id]));
  }
  const bareTokens = [...byText]
    .map(([text, ids]) => ({ text, agentIds: [...ids] }))
    .sort((a, b) => b.text.length - a.text.length);
  const activeIds = new Set(participants.map((p) => fold(p.agent_id)));

  /** The `(agent_id)` at `from`. Other parenthesized text is just prose. */
  function qualifierAt(draft: string, from: number) {
    QUALIFIER.lastIndex = from;
    const id = QUALIFIER.exec(draft)?.[1];
    if (!id || !(GENERATED_ID.test(id) || knownIds.has(fold(id)))) return null;
    return { id, end: QUALIFIER.lastIndex };
  }

  /**
   * True for "ask Bob" before `(agent_bob)`: the agent's own name after at least one
   * other word. "Engineer" alone may still be the end of a former "Lead Engineer".
   */
  function endsWithOwnName(words: readonly string[], id: string): boolean {
    return everyone.some((p) => {
      if (fold(p.agent_id) !== fold(id)) return false;
      const own = foldedWords(p.agent_name);
      return (
        own.length > 0 &&
        words.length > own.length &&
        own.every((word, i) => word === words[words.length - own.length + i])
      );
    });
  }

  /**
   * The qualifier of `@Former Name (agent_id)`, for an agent since renamed or removed.
   * Prose can look the same, as in `@everyone ask Bob (agent_bob)`, so this only accepts
   * a few words that do not lead up to the agent's current name, and only when they start
   * with a participant's name or the ID is known.
   */
  function formerNameQualifierAt(
    draft: string,
    nameStart: number,
    activeNameEnd: number | null,
  ) {
    const nameEnd =
      activeNameEnd === null
        ? matchPatternAt(FORMER_NAME, draft, nameStart)
        : matchPatternAt(EXTRA_WORDS, draft, activeNameEnd);
    const qualifier = nameEnd === -1 ? null : qualifierAt(draft, nameEnd);
    if (!qualifier) return null;
    // Without a participant's name to start from, only a known ID tells it from prose.
    if (activeNameEnd === null && !knownIds.has(fold(qualifier.id))) return null;

    const words = foldedWords(draft.slice(nameStart, nameEnd));
    if (words.length > MAX_NAME_WORDS) return null;
    const leadingWords =
      activeNameEnd === null
        ? 1
        : foldedWords(draft.slice(nameStart, activeNameEnd)).length;
    return endsWithOwnName(words.slice(leadingWords), qualifier.id)
      ? null
      : qualifier;
  }

  return (
    draft: string,
    nameStart: number,
  ): Omit<MentionMatch, "start"> | null => {
    // A qualifier is authoritative: it never falls back to whoever else has the name.
    for (const name of names) {
      const nameEnd = matchFoldedAt(draft, nameStart, name);
      const qualifier = nameEnd === -1 ? null : qualifierAt(draft, nameEnd);
      if (!qualifier) continue;
      const { id, end } = qualifier;
      const agent = participants.find(
        (p) =>
          fold(p.agent_id) === fold(id) && mentionNameKey(p.agent_name) === name,
      );
      return agent
        ? { end, agentIds: [agent.agent_id], qualified: true }
        : { end, agentIds: [], staleQualifier: id };
    }

    const bare = bareTokens
      .map(({ text, agentIds }) => ({
        text,
        agentIds,
        end: matchFoldedAt(draft, nameStart, text),
      }))
      .find(({ end }) => end !== -1 && endsMention(draft, end));

    // Before any bare name, or `@Lead Engineer (agent_id)` would mention "Lead". A bare
    // ID is exact, so the words after it are never part of a name.
    if (!bare || !activeIds.has(bare.text)) {
      const qualifier = formerNameQualifierAt(
        draft,
        nameStart,
        bare?.end ?? null,
      );
      if (qualifier) {
        return {
          end: qualifier.end,
          agentIds: [],
          staleQualifier: qualifier.id,
          unknownName: true,
        };
      }
    }
    return bare ? { end: bare.end, agentIds: bare.agentIds } : null;
  };
}

/**
 * Every `@name`, `@agent_id`, or `@Name (agent_id)` in the draft, in order.
 *
 * `knownAgents` are agents who cannot be mentioned, such as removed participants. Their
 * names and IDs only help recognize a stale `@Name (agent_id)`.
 */
export function findMentions(
  draft: string,
  participants: readonly MentionParticipant[],
  knownAgents: readonly MentionParticipant[] = [],
): MentionMatch[] {
  const matches: MentionMatch[] = [];
  let at = draft.indexOf("@");
  if (at === -1) return matches;

  const matchMention = createMentionMatcher(participants, knownAgents);
  while (at !== -1) {
    const match = canStartMention(draft, at) ? matchMention(draft, at + 1) : null;
    if (match) matches.push({ start: at, ...match });
    at = draft.indexOf("@", match?.end ?? at + 1);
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
 * shared by several participants, or a stale `@Name (agent_id)`, identifies nobody; see
 * `mentionProblem`.
 */
export function extractMentionedAgentIds(
  draft: string,
  activeParticipants: readonly MentionParticipant[],
  knownAgents: readonly MentionParticipant[] = [],
): string[] {
  return distinctAgentIds(findMentions(draft, activeParticipants, knownAgents));
}

/** Why the draft's mentions cannot be sent as written, or null when they can. */
export function mentionProblem(
  draft: string,
  activeParticipants: readonly MentionParticipant[],
  knownAgents: readonly MentionParticipant[] = [],
): string | null {
  const matches = findMentions(draft, activeParticipants, knownAgents);
  const stale = matches.find((m) => m.staleQualifier !== undefined);
  if (stale) {
    const written = draft.slice(stale.start, stale.end);
    const id = fold(stale.staleQualifier ?? "");
    const renamed = activeParticipants.find((p) => fold(p.agent_id) === id);
    return renamed
      ? `${written} does not match that agent’s name. Use @${qualifiedName(renamed)}`
      : `${written} is not one of this room’s active participants. Remove the mention or choose another agent`;
  }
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
  const q = fold(query);
  function rank(p: T): number {
    // Shared names include the ID here, so `@Builder (agent_…` keeps matching.
    const name = fold(mentionText(p, participants));
    if (name.startsWith(q)) return 0;
    if (fold(p.agent_name).includes(q)) return 1;
    const role = p.agent_role ?? "";
    if (
      fold(role).includes(q) ||
      fold(formatAgentRoleLabel(role)).includes(q)
    ) {
      return 2;
    }
    // One or two characters would hit most generated IDs.
    if (q.length > 2 && fold(p.agent_id).includes(q)) return 2;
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

/**
 * Completes the `@…` query between `start` and `caretIndex` as a mention of
 * `participant`. Uses the qualified form whenever the bare name would mean someone else
 * once joined to the text that follows, as `@Lead` does before "Engineer".
 */
export function completeMention(
  draft: string,
  { start, query }: ActiveMentionQuery,
  participant: MentionParticipant,
  participants: readonly MentionParticipant[],
  knownAgents: readonly MentionParticipant[] = [],
): MentionCompletion {
  const caretIndex = start + 1 + query.length;
  const current = findMentions(draft, participants, knownAgents).find(
    (m) => m.start === start,
  );
  // With the caret inside a finished mention, replace all of it. The exceptions are text
  // that may just be prose, and a fully typed name that only reads as a longer one
  // because of the text after it. A valid qualifier leaves no such doubt.
  const typedInFull =
    mentionNameKey(query) === mentionNameKey(participant.agent_name) &&
    current?.staleQualifier === undefined &&
    !current?.qualified &&
    !current?.agentIds.includes(participant.agent_id);
  const end =
    !current || current.unknownName || typedInFull
      ? caretIndex
      : Math.max(caretIndex, current.end);
  const before = draft.slice(0, start);
  const after = draft.slice(end).replace(/^ /, "");

  const name = participant.agent_name.trim();
  const parsed = findMentions(
    `${before}@${name} ${after}`,
    participants,
    knownAgents,
  ).find((m) => m.start === start);
  const bareIsExact =
    parsed?.end === start + 1 + name.length &&
    parsed.agentIds.length === 1 &&
    parsed.agentIds[0] === participant.agent_id;
  const label = bareIsExact ? name : qualifiedName(participant);
  const inserted = `@${label} `;
  return {
    label,
    draft: before + inserted + after,
    caret: before.length + inserted.length,
  };
}
