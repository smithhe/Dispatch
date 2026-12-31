import { useEffect, useId, useRef, useState, type FormEvent } from "react";
import { ApiError } from "../api/client";
import { questionElementId } from "../lib/agentQuestions";
import { formatRelativeTime } from "../lib/format";
import type {
  AgentQuestionAnswer,
  AgentQuestionItem,
  AgentQuestionPrompt,
  AgentQuestionStatus,
  AnswerAgentQuestionRequest,
} from "../types";
import { ActionIcon } from "./ActionIcon";
import { SafeMarkdown } from "./SafeMarkdown";

/** Longest answer text or note the server stores. */
const MAX_ANSWER_TEXT_LENGTH = 4000;

const STATUS_LABELS: Record<AgentQuestionStatus, string> = {
  pending: "Needs your answer",
  answered: "Answered",
  dismissed: "Dismissed",
};

const STATUS_PILL_CLASSES: Record<AgentQuestionStatus, string> = {
  pending: "pill pill-blocked",
  answered: "pill pill-done",
  dismissed: "pill",
};

interface PromptDraft {
  selectedIds: string[];
  customText: string;
  /** Single choice only: the owner picked "Something else" over the listed options. */
  customChosen: boolean;
}

const EMPTY_DRAFT: PromptDraft = {
  selectedIds: [],
  customText: "",
  customChosen: false,
};

function promptOptions(prompt: AgentQuestionPrompt) {
  return prompt.options ?? [];
}

/** One listed option or the owner's own text, never both. */
function isExclusiveChoice(prompt: AgentQuestionPrompt): boolean {
  return !prompt.multi_select && promptOptions(prompt).length > 0;
}

function toAnswer(
  prompt: AgentQuestionPrompt,
  draft: PromptDraft,
): AgentQuestionAnswer | null {
  const usesCustomText = isExclusiveChoice(prompt) ? draft.customChosen : true;
  const customText = usesCustomText ? draft.customText.trim() : "";
  // Once "Something else" is picked, only the text itself answers the question.
  if (!customText && (draft.selectedIds.length === 0 || draft.customChosen)) {
    return null;
  }
  return {
    question_id: prompt.id,
    selected_option_ids: draft.selectedIds,
    ...(customText ? { custom_text: customText } : {}),
  };
}

function errorMessage(err: unknown, fallback: string): string {
  return err instanceof ApiError ? err.message : fallback;
}

/** Opens the Agent Comms room a chat card came from. */
export function CommsRoomJump({
  roomId,
  questionId,
  onOpenCommsRoom,
}: {
  roomId: string;
  questionId?: string;
  onOpenCommsRoom?: (roomId: string, questionId?: string) => void;
}) {
  if (onOpenCommsRoom) {
    return (
      <button
        type="button"
        className="question-room-jump"
        onClick={() => onOpenCommsRoom(roomId, questionId)}
      >
        View room
      </button>
    );
  }
  const params = new URLSearchParams({ room: roomId });
  if (questionId) params.set("question", questionId);
  return (
    <a className="question-room-jump" href={`/comms?${params.toString()}`}>
      View room
    </a>
  );
}

function PromptHeading({
  id,
  prompt,
}: {
  id?: string;
  prompt: AgentQuestionPrompt;
}) {
  return (
    <div id={id} className="question-prompt-head">
      {prompt.header ? (
        <span className="question-chip">{prompt.header}</span>
      ) : null}
      <SafeMarkdown className="question-prompt-text" content={prompt.prompt} />
    </div>
  );
}

function PromptFields({
  prompt,
  draft,
  disabled,
  onChange,
}: {
  prompt: AgentQuestionPrompt;
  draft: PromptDraft;
  disabled: boolean;
  onChange: (next: PromptDraft) => void;
}) {
  const idBase = useId();
  const promptId = `${idBase}-prompt`;
  const customRef = useRef<HTMLTextAreaElement | null>(null);
  const options = promptOptions(prompt);
  const isExclusive = isExclusiveChoice(prompt);
  const acceptsCustom = Boolean(prompt.allow_custom) || options.length === 0;

  function toggleOption(optionId: string) {
    if (isExclusive) {
      onChange({ ...draft, selectedIds: [optionId], customChosen: false });
      return;
    }
    onChange({
      ...draft,
      selectedIds: draft.selectedIds.includes(optionId)
        ? draft.selectedIds.filter((id) => id !== optionId)
        : [...draft.selectedIds, optionId],
    });
  }

  function chooseCustom(customText: string) {
    onChange(
      isExclusive
        ? { selectedIds: [], customText, customChosen: true }
        : { ...draft, customText },
    );
  }

  const customField = (
    <textarea
      ref={customRef}
      className="field-textarea question-text-input"
      rows={options.length === 0 ? 3 : 1}
      aria-label={options.length === 0 ? undefined : "Your own answer"}
      aria-labelledby={options.length === 0 ? promptId : undefined}
      placeholder={
        options.length === 0
          ? "Type your answer"
          : prompt.multi_select
            ? "Add your own answer"
            : "Write your own answer"
      }
      maxLength={MAX_ANSWER_TEXT_LENGTH}
      value={draft.customText}
      disabled={disabled}
      onChange={(event) => chooseCustom(event.target.value)}
    />
  );

  return (
    <div
      className="question-prompt"
      role={isExclusive ? "radiogroup" : "group"}
      aria-labelledby={promptId}
    >
      <PromptHeading id={promptId} prompt={prompt} />

      {options.length > 0 ? (
        <div className="question-options">
          {options.map((option) => {
            const labelId = `${idBase}-${option.id}-label`;
            const detailId = `${idBase}-${option.id}-detail`;
            const hasDetail =
              Boolean(option.description) || Boolean(option.recommended);
            return (
              <label key={option.id} className="question-option">
                <input
                  type={isExclusive ? "radio" : "checkbox"}
                  name={`${idBase}-choice`}
                  value={option.id}
                  checked={draft.selectedIds.includes(option.id)}
                  disabled={disabled}
                  aria-labelledby={labelId}
                  aria-describedby={hasDetail ? detailId : undefined}
                  onChange={() => toggleOption(option.id)}
                />
                <span className="question-option-copy">
                  <span id={labelId} className="question-option-label">
                    {option.label}
                  </span>
                  {hasDetail ? (
                    <span id={detailId} className="question-option-detail">
                      {option.recommended ? (
                        <span className="question-recommended">
                          Recommended
                        </span>
                      ) : null}
                      {option.description ? (
                        <span>{option.description}</span>
                      ) : null}
                    </span>
                  ) : null}
                </span>
              </label>
            );
          })}

          {acceptsCustom && isExclusive ? (
            <div className="question-option is-custom">
              <input
                type="radio"
                name={`${idBase}-choice`}
                aria-label="Something else"
                checked={draft.customChosen}
                disabled={disabled}
                onChange={() => {
                  chooseCustom(draft.customText);
                  customRef.current?.focus();
                }}
              />
              {customField}
            </div>
          ) : null}
        </div>
      ) : null}

      {acceptsCustom && !isExclusive ? customField : null}
    </div>
  );
}

function PromptOutcome({
  prompt,
  answer,
}: {
  prompt: AgentQuestionPrompt;
  answer?: AgentQuestionAnswer;
}) {
  const options = promptOptions(prompt);
  const chosen = (answer?.selected_option_ids ?? []).map((id) => ({
    id,
    label: options.find((option) => option.id === id)?.label ?? id,
  }));
  return (
    <div className="question-outcome">
      <PromptHeading prompt={prompt} />
      {chosen.length > 0 ? (
        <ul className="question-outcome-choices" aria-label="Selected answers">
          {chosen.map(({ id, label }) => (
            <li key={id}>
              <ActionIcon name="check" size={14} />
              <span>{label}</span>
            </li>
          ))}
        </ul>
      ) : null}
      {answer?.custom_text ? (
        <p className="question-outcome-text">{answer.custom_text}</p>
      ) : null}
    </div>
  );
}

export interface InlineQuestionCardProps {
  question: AgentQuestionItem;
  /** Chat cards name the room a bridged question came from; room cards need not. */
  surface: "chat" | "comms";
  /** Set when a link (`?question=<id>`) points at this card. */
  highlighted?: boolean;
  className?: string;
  onAnswer: (
    question: AgentQuestionItem,
    body: AnswerAgentQuestionRequest,
  ) => Promise<unknown>;
  onDismiss: (question: AgentQuestionItem) => Promise<unknown>;
  onOpenCommsRoom?: (roomId: string, questionId?: string) => void;
}

/** A question an agent asked the owner, answered in place inside a chat or room. */
export function InlineQuestionCard({
  question,
  surface,
  highlighted = false,
  className = "",
  onAnswer,
  onDismiss,
  onOpenCommsRoom,
}: InlineQuestionCardProps) {
  const idBase = useId();
  const cardRef = useRef<HTMLElement | null>(null);
  const [drafts, setDrafts] = useState<Record<string, PromptDraft>>({});
  const [note, setNote] = useState("");
  const [noteOpen, setNoteOpen] = useState(false);
  const [busy, setBusy] = useState<"answer" | "dismiss" | null>(null);
  const [error, setError] = useState<string | null>(null);
  const busyRef = useRef(false);
  const actedHereRef = useRef(false);

  const isPending = question.status === "pending";
  const prompts = question.questions;
  const answers = prompts.map((prompt) =>
    toAnswer(prompt, drafts[prompt.id] ?? EMPTY_DRAFT),
  );
  const answeredCount = answers.filter((answer) => answer !== null).length;
  const isComplete = answeredCount === prompts.length;
  const progress = isComplete
    ? null
    : prompts.length === 1
      ? "Choose or write an answer to submit."
      : `${answeredCount} of ${prompts.length} answered`;

  // The form is gone once answered, so keep keyboard focus on the card itself.
  useEffect(() => {
    if (isPending || !actedHereRef.current) return;
    actedHereRef.current = false;
    cardRef.current?.focus({ preventScroll: true });
  }, [isPending]);

  // The scroll itself belongs to the transcript, which tracks its own position.
  useEffect(() => {
    if (highlighted) cardRef.current?.focus({ preventScroll: true });
  }, [highlighted]);

  async function run(
    action: "answer" | "dismiss",
    request: () => Promise<unknown>,
    fallbackError: string,
  ) {
    if (busyRef.current) return;
    busyRef.current = true;
    actedHereRef.current = true;
    setBusy(action);
    setError(null);
    try {
      await request();
    } catch (err) {
      actedHereRef.current = false;
      setError(errorMessage(err, fallbackError));
    } finally {
      busyRef.current = false;
      setBusy(null);
    }
  }

  function handleSubmit(event: FormEvent) {
    event.preventDefault();
    const complete = answers.filter((answer) => answer !== null);
    if (complete.length !== prompts.length) return;
    const trimmedNote = note.trim();
    void run(
      "answer",
      () =>
        onAnswer(question, {
          answers: complete,
          ...(trimmedNote ? { note: trimmedNote } : {}),
        }),
      "Your answer wasn't sent. Check your connection and submit it again.",
    );
  }

  const settledAt = question.answered_at ?? question.updated_at;
  const bridgedRoomId =
    surface === "chat" && question.source_kind === "comms"
      ? question.comms_room_id
      : undefined;

  return (
    <section
      ref={cardRef}
      id={questionElementId(question.id)}
      className={`question-card is-${question.status}${
        highlighted ? " is-highlighted" : ""
      }${className ? ` ${className}` : ""}`}
      aria-labelledby={`${idBase}-title`}
      tabIndex={-1}
    >
      <header className="question-card-head">
        <div className="question-card-title-row">
          <h3 id={`${idBase}-title`} className="question-card-title">
            {question.title}
          </h3>
          <span className={STATUS_PILL_CLASSES[question.status]}>
            {STATUS_LABELS[question.status]}
          </span>
        </div>
        <p className="question-card-byline">
          <strong>{question.asked_by_agent_name}</strong> asked{" "}
          <time dateTime={question.created_at}>
            {formatRelativeTime(question.created_at)}
          </time>
        </p>
        {bridgedRoomId ? (
          <div className="question-room">
            <ActionIcon name="room" size={14} />
            <span className="question-room-name">
              From room: {question.comms_room_title ?? "Agent Comms"}
            </span>
            <CommsRoomJump
              roomId={bridgedRoomId}
              questionId={question.id}
              onOpenCommsRoom={onOpenCommsRoom}
            />
          </div>
        ) : null}
      </header>

      {isPending && question.context ? (
        <SafeMarkdown className="question-context" content={question.context} />
      ) : null}

      {isPending ? (
        <form
          className="question-form"
          aria-label={`Answer: ${question.title}`}
          onSubmit={handleSubmit}
        >
          {prompts.map((prompt) => (
            <PromptFields
              key={prompt.id}
              prompt={prompt}
              draft={drafts[prompt.id] ?? EMPTY_DRAFT}
              disabled={busy !== null}
              onChange={(next) =>
                setDrafts((prev) => ({ ...prev, [prompt.id]: next }))
              }
            />
          ))}

          {noteOpen ? (
            <div className="question-note">
              <label htmlFor={`${idBase}-note`}>Note (optional)</label>
              <textarea
                id={`${idBase}-note`}
                className="field-textarea question-text-input"
                rows={2}
                autoFocus
                maxLength={MAX_ANSWER_TEXT_LENGTH}
                value={note}
                disabled={busy !== null}
                onChange={(event) => setNote(event.target.value)}
              />
            </div>
          ) : null}

          {error ? (
            <div className="form-error" role="alert">
              {error}
            </div>
          ) : null}

          <div className="question-actions">
            <button
              type="submit"
              className="decision-btn is-primary"
              disabled={!isComplete || busy !== null}
              aria-describedby={progress ? `${idBase}-progress` : undefined}
            >
              {busy === "answer" ? "Submitting..." : "Submit answer"}
            </button>
            {progress ? (
              <span id={`${idBase}-progress`} className="question-progress">
                {progress}
              </span>
            ) : null}
            <span className="question-actions-quiet">
              <button
                type="button"
                className="question-quiet-btn"
                aria-expanded={noteOpen}
                disabled={busy !== null}
                onClick={() => {
                  setNote("");
                  setNoteOpen((open) => !open);
                }}
              >
                {noteOpen ? "Remove note" : "Add a note"}
              </button>
              <button
                type="button"
                className="question-quiet-btn"
                disabled={busy !== null}
                onClick={() =>
                  void run(
                    "dismiss",
                    () => onDismiss(question),
                    "The question wasn't dismissed. Check your connection and try again.",
                  )
                }
              >
                {busy === "dismiss" ? "Dismissing..." : "Dismiss"}
              </button>
            </span>
          </div>
        </form>
      ) : (
        <div className="question-outcomes">
          {prompts.map((prompt) => (
            <PromptOutcome
              key={prompt.id}
              prompt={prompt}
              answer={question.answers?.find(
                (answer) => answer.question_id === prompt.id,
              )}
            />
          ))}
          {question.answer_note ? (
            <p className="question-outcome-note">
              <strong>Note</strong> {question.answer_note}
            </p>
          ) : null}
          <p className="question-settled">
            {question.status === "dismissed"
              ? "Dismissed without an answer "
              : "Answered "}
            <time
              dateTime={settledAt}
              title={new Date(settledAt).toLocaleString()}
            >
              {formatRelativeTime(settledAt)}
            </time>
          </p>
        </div>
      )}
    </section>
  );
}
