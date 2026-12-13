import {
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent as ReactPointerEvent,
  useEffect,
  useRef,
  useState,
} from "react";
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
import type { DashboardResponse, ServerMeta } from "../types";

export interface AiDrawerProps {
  open: boolean;
  onClose: () => void;
  serverMeta: ServerMeta | null;
  dashboard?: DashboardResponse;
}

export function AiDrawer({
  open,
  onClose,
  serverMeta,
  dashboard,
}: AiDrawerProps) {
  const [viewportWidth, setViewportWidth] = useState(() =>
    typeof window === "undefined" ? 1280 : window.innerWidth,
  );
  const [aiWidth, setAiWidth] = useState(() =>
    clampAiWidth(
      DEFAULT_AI_WIDTH,
      typeof window === "undefined" ? 1280 : window.innerWidth,
    ),
  );

  const dragStateRef = useRef<{
    pointerId: number;
    startX: number;
    startWidth: number;
  } | null>(null);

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
          <button type="button" className="btn btn-sm" onClick={onClose}>
            Close
          </button>
        </div>

        <div className="ai-note">
          <strong>Workspace Pulse</strong>
          {dashboard ? (
            <span>
              {dashboard.attention.blocked_tickets} blocked ·{" "}
              {dashboard.agent_pulse.busy} busy agents ·{" "}
              {dashboard.active_goals.length} active goals ·{" "}
              {dashboard.attention.total_attention_count} attention items.
            </span>
          ) : (
            <span>
              Connect to dispatch-server for live blocker triage, goal drafting,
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
              Goal ceiling:{" "}
              {formatGuardrailDuration(
                serverMeta.goal_guardrails.max_active_secs,
              )}{" "}
              active · {serverMeta.goal_guardrails.max_attempts} attempts ·{" "}
              {serverMeta.goal_guardrails.max_review_rounds} review rounds.
            </span>
          </div>
        ) : null}

        <div className="ai-note">
          <strong>Triage Tips</strong>
          <span>
            Press <kbd>⌘K</kbd> / <kbd>Ctrl+K</kbd> to jump to any ticket, goal,
            project, or agent. Move stalled cards to Blocked with explicit
            reason, owner, and next action to preserve prior-stage memory.
          </span>
        </div>
      </aside>
    </>
  );
}
