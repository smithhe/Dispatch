import {
  useEffect,
  useLayoutEffect,
  useRef,
  type KeyboardEvent,
} from "react";
import { questionElementId } from "../../lib/agentQuestions";
import type { AgentQuestionItem, CommsRoomDetailResponse } from "../../types";
import type { LiveCommsTurnOverlay } from "./liveTurnOverlay";
import type { CommsApprovalCardState } from "./roomApprovals";
import type { NoticeJumpKind } from "./turnStatus";

/** Distance from the bottom that still counts as reading the latest message. */
const TRANSCRIPT_PIN_THRESHOLD_PX = 64;

/** How long a notice jump may take to start scrolling, and to go quiet once it has. */
const NOTICE_JUMP_START_MS = 1000;
const NOTICE_JUMP_IDLE_MS = 200;

/** Keys that scroll the transcript, and so end a notice jump. */
const SCROLL_KEYS: ReadonlySet<string> = new Set([
  "ArrowUp",
  "ArrowDown",
  "PageUp",
  "PageDown",
  "Home",
  "End",
  " ",
]);

export function useTranscriptScrollRefs() {
  // Sticky-bottom transcript scroll, as in personal /chat
  const transcriptRef = useRef<HTMLDivElement | null>(null);
  const transcriptContentRef = useRef<HTMLDivElement | null>(null);
  const isPinnedToBottomRef = useRef(true);
  const lastScrollTopRef = useRef(0);
  const lastScrolledRoomRef = useRef<string | null>(null);
  /** `performance.now()` until which scroll events belong to a notice jump, not the reader. */
  const noticeJumpUntilRef = useRef(0);
  /**
   * Element each header pill last jumped to, so repeat clicks step back from it,
   * and the newest one at that time, so a newer one restarts the cycle.
   */
  const lastJumpedNoticeRef = useRef<
    Partial<
      Record<NoticeJumpKind, { elementId: string; newestId: string }>
    >
  >({});

  return {
    transcriptRef,
    transcriptContentRef,
    isPinnedToBottomRef,
    lastScrollTopRef,
    lastScrolledRoomRef,
    noticeJumpUntilRef,
    lastJumpedNoticeRef,
  };
}

export type TranscriptScrollRefs = ReturnType<typeof useTranscriptScrollRefs>;

/** Follows new content while the reader is at the bottom, and jumps to cards on request. */
export function useTranscriptScroll({
  scrollRefs,
  loadedRoomId,
  detail,
  activeLiveTurns,
  approvalCards,
  questions,
  linkedQuestionId,
}: {
  scrollRefs: TranscriptScrollRefs;
  loadedRoomId: string | null;
  detail: CommsRoomDetailResponse | null;
  activeLiveTurns: LiveCommsTurnOverlay[];
  approvalCards: CommsApprovalCardState[];
  questions: AgentQuestionItem[];
  linkedQuestionId: string | undefined;
}) {
  const {
    transcriptRef,
    transcriptContentRef,
    isPinnedToBottomRef,
    lastScrollTopRef,
    lastScrolledRoomRef,
    noticeJumpUntilRef,
    lastJumpedNoticeRef,
  } = scrollRefs;

  function scrollTranscriptToBottom() {
    const el = transcriptRef.current;
    if (!el) return;
    noticeJumpUntilRef.current = 0;
    isPinnedToBottomRef.current = true;
    el.scrollTop = el.scrollHeight;
    lastScrollTopRef.current = el.scrollTop;
  }

  function handleTranscriptScroll() {
    const el = transcriptRef.current;
    if (!el) return;
    const now = performance.now();
    if (now < noticeJumpUntilRef.current) {
      noticeJumpUntilRef.current = Math.max(
        noticeJumpUntilRef.current,
        now + NOTICE_JUMP_IDLE_MS,
      );
      lastScrollTopRef.current = el.scrollTop;
      return;
    }
    // A late event from a scroll already accounted for says nothing about the reader.
    if (el.scrollTop === lastScrollTopRef.current) return;
    const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    if (el.scrollTop < lastScrollTopRef.current && distanceFromBottom > 2) {
      // Only moving up unpins (including small trackpad ticks inside the pin zone):
      // content can also grow before our own scroll event lands.
      isPinnedToBottomRef.current = false;
    } else if (
      distanceFromBottom <= 2 ||
      (el.scrollTop > lastScrollTopRef.current &&
        distanceFromBottom <= TRANSCRIPT_PIN_THRESHOLD_PX)
    ) {
      isPinnedToBottomRef.current = true;
    }
    lastScrollTopRef.current = el.scrollTop;
  }

  /** The reader took over, so scroll events are theirs again. */
  function endNoticeJump() {
    if (performance.now() < noticeJumpUntilRef.current && transcriptRef.current) {
      // The jump recorded its destination; judge the reader from where it actually got.
      lastScrollTopRef.current = transcriptRef.current.scrollTop;
    }
    noticeJumpUntilRef.current = 0;
  }

  function handleTranscriptKeyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (!SCROLL_KEYS.has(event.key)) return;
    const isTyping = (event.target as Element).closest(
      'input, textarea, [contenteditable]:not([contenteditable="false"])',
    );
    if (!isTyping) endNoticeJump();
  }

  /** Jumps to the most recent card of a kind, then one older per click, wrapping around. */
  function jumpToNotice(
    kind: NoticeJumpKind,
    elementIds: string[],
  ) {
    const container = transcriptRef.current;
    const newestId = elementIds[elementIds.length - 1];
    if (!container || !newestId) return;
    const last = lastJumpedNoticeRef.current[kind];
    const lastIndex =
      last?.newestId === newestId ? elementIds.indexOf(last.elementId) : -1;
    const elementId = lastIndex > 0 ? elementIds[lastIndex - 1]! : newestId;
    const el = document.getElementById(elementId);
    if (!el) return;
    lastJumpedNoticeRef.current[kind] = { elementId, newestId };

    // Scroll only the transcript: scrollIntoView would move its ancestors too.
    const elRect = el.getBoundingClientRect();
    // Centered, or at its top when it is taller than the transcript.
    const centered =
      container.scrollTop +
      (elRect.top - container.getBoundingClientRect().top) -
      Math.max(12, (container.clientHeight - elRect.height) / 2);
    const top = Math.min(
      Math.max(0, centered),
      Math.max(0, container.scrollHeight - container.clientHeight),
    );
    // Otherwise new content would pull the reader straight back to the bottom.
    isPinnedToBottomRef.current = false;
    noticeJumpUntilRef.current = performance.now() + NOTICE_JUMP_START_MS;
    lastScrollTopRef.current = top;
    if (typeof container.scrollTo === "function") {
      const reduceMotion = window.matchMedia?.(
        "(prefers-reduced-motion: reduce)",
      ).matches;
      container.scrollTo({ top, behavior: reduceMotion ? "auto" : "smooth" });
    } else {
      container.scrollTop = top;
    }
    if (kind === "question") el.focus({ preventScroll: true });
  }

  // Snap to the bottom when a room's detail first shows, then follow new content while pinned.
  useLayoutEffect(() => {
    const roomChanged = lastScrolledRoomRef.current !== loadedRoomId;
    lastScrolledRoomRef.current = loadedRoomId;
    if (loadedRoomId && (roomChanged || isPinnedToBottomRef.current)) {
      scrollTranscriptToBottom();
    }
  }, [loadedRoomId, detail, activeLiveTurns, approvalCards]);

  // Bring a linked question into view once per link, overriding the snap to the bottom.
  const scrolledQuestionRef = useRef<string | null>(null);
  useEffect(() => {
    if (!linkedQuestionId) {
      scrolledQuestionRef.current = null;
      return;
    }
    const linkKey = `${loadedRoomId ?? ""}:${linkedQuestionId}`;
    if (
      scrolledQuestionRef.current === linkKey ||
      !questions.some((q) => q.id === linkedQuestionId)
    ) {
      return;
    }
    scrolledQuestionRef.current = linkKey;
    jumpToNotice("question", [questionElementId(linkedQuestionId)]);
  }, [linkedQuestionId, loadedRoomId, questions]);

  // Stay pinned when the transcript is resized (composer growth, banners) or content grows late.
  useEffect(() => {
    const container = transcriptRef.current;
    if (!loadedRoomId || !container || typeof ResizeObserver !== "function") {
      return;
    }
    const observer = new ResizeObserver(() => {
      if (isPinnedToBottomRef.current) scrollTranscriptToBottom();
    });
    observer.observe(container);
    if (transcriptContentRef.current) {
      observer.observe(transcriptContentRef.current);
    }
    return () => observer.disconnect();
  }, [loadedRoomId]);

  return {
    transcriptRef,
    transcriptContentRef,
    scrollTranscriptToBottom,
    handleTranscriptScroll,
    endNoticeJump,
    handleTranscriptKeyDown,
    jumpToNotice,
  };
}

export type TranscriptScroll = ReturnType<typeof useTranscriptScroll>;
