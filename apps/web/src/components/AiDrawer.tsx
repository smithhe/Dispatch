import {
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent as ReactPointerEvent,
  useEffect,
  useRef,
  useState,
} from "react";
import { useMutation } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  AI_OVERLAY_BREAKPOINT,
  AI_RESIZE_KEY_FAST_STEP,
  AI_RESIZE_KEY_STEP,
  DEFAULT_AI_WIDTH,
  MIN_AI_WIDTH,
  clampAiWidth,
  computeMaxAiWidth,
} from "../lib/layout";
import { formatGuardrailDuration } from "../lib/meta";
import type {
  DashboardResponse,
  ServerMeta,
  WorkspaceAiChatStatus,
  WorkspaceAiContextHint,
} from "../types";

export interface AiDrawerProps {
  open: boolean;
  onClose: () => void;
  serverMeta: ServerMeta | null;
  dashboard?: DashboardResponse;
  workspaceContext?: WorkspaceAiContextHint;
}

interface ChatMessage {
  id: string;
  role: "user" | "assistant";
  content: string;
  status?: WorkspaceAiChatStatus;
  groundedEntities?: string[];
  model?: string;
}

export function AiDrawer({
  open,
  onClose,
  serverMeta,
  dashboard,
  workspaceContext,
}: AiDrawerProps) {
  const api = useWorkspaceApi();
  const [viewportWidth, setViewportWidth] = useState(() =>
    typeof window === "undefined" ? 1280 : window.innerWidth,
  );
  const [aiWidth, setAiWidth] = useState(() =>
    clampAiWidth(
      DEFAULT_AI_WIDTH,
      typeof window === "undefined" ? 1280 : window.innerWidth,
    ),
  );
  const [messages, setMessages] = useState<ChatMessage[]>([]);
  const [draft, setDraft] = useState("");
  const [chatError, setChatError] = useState<string | null>(null);

  const dragStateRef = useRef<{
    pointerId: number;
    startX: number;
    startWidth: number;
  } | null>(null);
  const seqRef = useRef(0);
  const chatSessionRef = useRef(0);

  useEffect(() => {
    return () => {
      chatSessionRef.current += 1;
    };
  }, []);

  const chatMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      messageId: string;
      message: string;
      history: { role: "user" | "assistant"; content: string }[];
    }) =>
      api.sendAiChat({
        org_id: dashboard?.org_id,
        message: payload.message,
        context: workspaceContext,
        history: payload.history,
      }),
    onSuccess: (res, variables) => {
      if (chatSessionRef.current !== variables.sessionId) {
        return;
      }
      setChatError(null);
      seqRef.current += 1;
      setMessages((prev) => [
        ...prev,
        {
          id: `msg-${seqRef.current}`,
          role: "assistant",
          content: res.reply,
          status: res.status,
          groundedEntities: res.grounded_entities,
          model: res.model,
        },
      ]);
    },
    onError: (err, variables) => {
      if (chatSessionRef.current !== variables.sessionId) {
        return;
      }
      setMessages((prev) => prev.filter((m) => m.id !== variables.messageId));
      setDraft((prev) => (prev.trim().length === 0 ? variables.message : prev));
      setChatError(
        err instanceof ApiError
          ? err.status === 401
            ? "Owner sign-in is required to use the workspace AI assistant."
            : err.message
          : "Unable to reach dispatch-server for AI chat.",
      );
    },
  });

  useEffect(() => {
    function onResize() {
      const nextViewport = window.innerWidth;
      setViewportWidth(nextViewport);
      setAiWidth((prev) => clampAiWidth(prev, nextViewport));
    }
    window.addEventListener("resize", onResize);
    return () => window.removeEventListener("resize", onResize);
  }, []);

  useEffect(() => {
    if (!open) return;
    function onKeyDown(event: KeyboardEvent) {
      if (
        event.key !== "Escape" ||
        event.defaultPrevented ||
        window.innerWidth > AI_OVERLAY_BREAKPOINT
      ) {
        return;
      }
      if (
        document.querySelector('[role="dialog"][aria-modal="true"]') ||
        document.getElementById("global-search-results") ||
        document.activeElement?.classList.contains("search-input") ||
        document.querySelector(".detail-pane")
      ) {
        return;
      }
      event.preventDefault();
      onClose();
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, onClose]);

  if (!open) {
    return null;
  }

  const maxAllowedWidth = computeMaxAiWidth(viewportWidth);
  const effectiveWidth = clampAiWidth(aiWidth, viewportWidth);

  function handleResizePointerDown(event: ReactPointerEvent<HTMLDivElement>) {
    if (event.button !== 0) {
      return;
    }
    event.preventDefault();
    event.currentTarget.setPointerCapture(event.pointerId);
    dragStateRef.current = {
      pointerId: event.pointerId,
      startX: event.clientX,
      startWidth: effectiveWidth,
    };
  }

  function handleResizePointerMove(event: ReactPointerEvent<HTMLDivElement>) {
    const drag = dragStateRef.current;
    if (!drag || drag.pointerId !== event.pointerId) {
      return;
    }
    const delta = drag.startX - event.clientX;
    setAiWidth(clampAiWidth(drag.startWidth + delta, window.innerWidth));
  }

  function handleResizePointerEnd(event: ReactPointerEvent<HTMLDivElement>) {
    const drag = dragStateRef.current;
    if (!drag || drag.pointerId !== event.pointerId) {
      return;
    }
    dragStateRef.current = null;
    if (event.currentTarget.hasPointerCapture(event.pointerId)) {
      event.currentTarget.releasePointerCapture(event.pointerId);
    }
  }

  function handleResizeKeyDown(event: ReactKeyboardEvent<HTMLDivElement>) {
    const step = event.shiftKey ? AI_RESIZE_KEY_FAST_STEP : AI_RESIZE_KEY_STEP;
    if (event.key === "ArrowLeft") {
      event.preventDefault();
      setAiWidth((width) => clampAiWidth(width + step, viewportWidth));
    } else if (event.key === "ArrowRight") {
      event.preventDefault();
      setAiWidth((width) => clampAiWidth(width - step, viewportWidth));
    } else if (event.key === "Home") {
      event.preventDefault();
      setAiWidth(MIN_AI_WIDTH);
    } else if (event.key === "End") {
      event.preventDefault();
      setAiWidth(maxAllowedWidth);
    }
  }

  function handleSend(event: FormEvent) {
    event.preventDefault();
    const trimmed = draft.trim();
    if (!trimmed || chatMutation.isPending) {
      return;
    }
    setChatError(null);
    const priorHistory = messages.slice(-8).map((m) => ({
      role: m.role,
      content: m.content,
    }));
    seqRef.current += 1;
    const messageId = `msg-${seqRef.current}`;
    const sessionId = chatSessionRef.current;
    setMessages((prev) => [
      ...prev,
      { id: messageId, role: "user", content: trimmed },
    ]);
    setDraft("");
    chatMutation.mutate({
      sessionId,
      messageId,
      message: trimmed,
      history: priorHistory,
    });
  }

  const contextTags: string[] = [];
  if (workspaceContext?.route) contextTags.push(workspaceContext.route);
  if (workspaceContext?.ticket_id) {
    contextTags.push(`ticket:${workspaceContext.ticket_id}`);
  }
  if (workspaceContext?.project_id) {
    contextTags.push(`project:${workspaceContext.project_id}`);
  }
  if (workspaceContext?.product_id) {
    contextTags.push(`product:${workspaceContext.product_id}`);
  }

  return (
    <>
      <div
        className="ai-scrim"
        data-testid="ai-overlay-scrim"
        aria-hidden="true"
        onClick={onClose}
      />
      <div
        className="ai-resizer"
        role="separator"
        tabIndex={0}
        aria-orientation="vertical"
        aria-label="Resize AI panel"
        aria-controls="ai-assistant-drawer"
        aria-valuemin={MIN_AI_WIDTH}
        aria-valuemax={maxAllowedWidth}
        aria-valuenow={effectiveWidth}
        aria-valuetext={`${effectiveWidth} pixels`}
        onPointerDown={handleResizePointerDown}
        onPointerMove={handleResizePointerMove}
        onPointerUp={handleResizePointerEnd}
        onPointerCancel={handleResizePointerEnd}
        onLostPointerCapture={handleResizePointerEnd}
        onKeyDown={handleResizeKeyDown}
      />
      <aside
        id="ai-assistant-drawer"
        className="ai-drawer"
        style={{ width: `${effectiveWidth}px` }}
        aria-label="AI Assistant panel"
      >
        <div className="ai-drawer-head">
          <span>AI Assistant</span>
          <div className="pill-group">
            {messages.length > 0 ? (
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => {
                  chatSessionRef.current += 1;
                  chatMutation.reset();
                  setMessages([]);
                  setChatError(null);
                }}
              >
                Clear
              </button>
            ) : null}
            <button type="button" className="btn btn-sm" onClick={onClose}>
              Close
            </button>
          </div>
        </div>

        <div className="ai-note">
          <strong>Workspace Pulse</strong>
          {dashboard ? (
            <span>
              {dashboard.attention.blocked_tickets} blocked ·{" "}
              {dashboard.agent_pulse.busy} busy agents ·{" "}
              {dashboard.active_projects.length} active projects ·{" "}
              {dashboard.attention.total_attention_count} attention items.
            </span>
          ) : (
            <span>
              Connect to dispatch-server for live blocker triage, project drafting,
              and guardrail summaries.
            </span>
          )}
        </div>

        {serverMeta ? (
          <div className="ai-note">
            <strong>Server Guardrails</strong>
            <span>
              Execution:{" "}
              {formatGuardrailDuration(
                serverMeta.execution_guardrails.stall_timeout_secs,
              )}{" "}
              stall ·{" "}
              {formatGuardrailDuration(
                serverMeta.execution_guardrails.soft_checkpoint_secs,
              )}{" "}
              soft ·{" "}
              {formatGuardrailDuration(
                serverMeta.execution_guardrails.hard_ceiling_secs,
              )}{" "}
              hard.
            </span>
            <span>
              Project ceiling:{" "}
              {formatGuardrailDuration(
                serverMeta.project_guardrails.max_active_secs,
              )}{" "}
              active · {serverMeta.project_guardrails.max_attempts} attempts ·{" "}
              {serverMeta.project_guardrails.max_review_rounds} review rounds.
            </span>
          </div>
        ) : null}

        <div
          className="ai-chat-thread"
          role="log"
          aria-label="AI Assistant conversation"
        >
          {contextTags.length > 0 ? (
            <div className="pill-group">
              {contextTags.map((tag) => (
                <span key={tag} className="pill">
                  {tag}
                </span>
              ))}
            </div>
          ) : null}

          {messages.length === 0 ? (
            <div className="ai-note">
              <strong>Ask Workspace AI</strong>
              <span>
                Ask about blocked tickets, project guardrail usage, pending
                decisions, or press <kbd>⌘K</kbd> / <kbd>Ctrl+K</kbd> to jump
                directly to any entity.
              </span>
            </div>
          ) : (
            messages.map((msg) => (
              <div
                key={msg.id}
                className={`ai-chat-msg ${msg.role === "user" ? "ai-chat-user" : "ai-chat-assistant"}`}
              >
                <div className="ai-chat-msg-head">
                  <strong>{msg.role === "user" ? "You" : "Dispatch AI"}</strong>
                  {msg.status && msg.status !== "answered" ? (
                    <span className="pill pill-blocked">{msg.status}</span>
                  ) : null}
                  {msg.model ? (
                    <span className="ticket-id">{msg.model}</span>
                  ) : null}
                </div>
                <p className="ai-chat-msg-body">{msg.content}</p>
                {msg.groundedEntities && msg.groundedEntities.length > 0 ? (
                  <div className="pill-group">
                    {msg.groundedEntities.map((entity) => (
                      <span key={entity} className="pill">
                        {entity}
                      </span>
                    ))}
                  </div>
                ) : null}
              </div>
            ))
          )}

          {chatMutation.isPending ? (
            <div className="ai-note" role="status">
              <span>Thinking with workspace context...</span>
            </div>
          ) : null}

          {chatError ? (
            <div className="form-error" role="alert">
              {chatError}
            </div>
          ) : null}
        </div>

        <form className="ai-chat-composer" onSubmit={handleSend}>
          <textarea
            className="field-textarea"
            aria-label="Ask Workspace AI"
            rows={2}
            placeholder="Ask about this view, ticket, or project..."
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && !e.shiftKey) {
                e.preventDefault();
                handleSend(e);
              }
            }}
          />
          <button
            type="submit"
            className="btn btn-primary btn-sm"
            disabled={chatMutation.isPending || draft.trim().length === 0}
          >
            {chatMutation.isPending ? "Sending..." : "Send"}
          </button>
        </form>
      </aside>
    </>
  );
}
