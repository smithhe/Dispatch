import { useMemo } from "react";
import { questionElementId } from "../../lib/agentQuestions";
import type { CommsRoomDetailResponse, CommsStreamEvent } from "../../types";
import type { LiveCommsTurnOverlay } from "./liveTurnOverlay";
import { deriveApprovalCards, type CommsApprovalOutcome } from "./roomApprovals";
import {
  collectFailedToolCalls,
  mapMessageTurns,
  parsePersistedTools,
  withoutReportedTools,
  type RecoveredToolFailures,
} from "./toolFailures";
import { buildTranscriptTimeline } from "./transcriptTimeline";
import { TURN_NOTICES, type NoticeTurnStatus } from "./turnStatus";

/** The open room's transcript, and the cards in it that the room header links to. */
export function useRoomTranscript({
  detail,
  effectiveRoomId,
  endedTurnIds,
  activeLiveTurns,
  liveApprovalEventsByRoom,
  localApprovalOutcomes,
}: {
  detail: CommsRoomDetailResponse | null;
  effectiveRoomId: string | null;
  endedTurnIds: ReadonlySet<string>;
  activeLiveTurns: LiveCommsTurnOverlay[];
  liveApprovalEventsByRoom: Record<string, CommsStreamEvent[]>;
  localApprovalOutcomes: Record<string, CommsApprovalOutcome>;
}) {
  const roomTurnsById = useMemo(
    () =>
      new Map(
        (detail?.room.id === effectiveRoomId ? detail.turns : []).map((t) => [
          t.id,
          t,
        ]),
      ),
    [detail, effectiveRoomId],
  );

  const approvalCards = useMemo(
    () =>
      effectiveRoomId
        ? deriveApprovalCards(
            detail?.room.id === effectiveRoomId ? detail.events : [],
            liveApprovalEventsByRoom[effectiveRoomId] ?? [],
            endedTurnIds,
            localApprovalOutcomes,
          )
        : [],
    [
      detail,
      effectiveRoomId,
      endedTurnIds,
      liveApprovalEventsByRoom,
      localApprovalOutcomes,
    ],
  );
  const pendingApprovalCards = approvalCards.filter(
    (card) => card.status === "pending",
  );

  const terminalNoticeTurns = useMemo(
    () =>
      (detail?.room.id === effectiveRoomId ? (detail.turns ?? []) : []).filter(
        (t) => t.status in TURN_NOTICES,
      ),
    [detail, effectiveRoomId],
  );
  const { failedToolsByTurnId, turnIdByMessageId, recoveredFailures } =
    useMemo(() => {
      const loaded = detail?.room.id === effectiveRoomId ? detail : null;
      const failedToolsByTurnId = collectFailedToolCalls(loaded?.events ?? []);
      const turnIdByMessageId = mapMessageTurns(loaded?.events ?? []);
      const recoveredFailures = (loaded?.turns ?? []).flatMap(
        (turn): RecoveredToolFailures[] => {
          if (turn.status !== "completed") return [];
          // A message shows the failed tools it lists, but its list is capped.
          const reported = (loaded?.messages ?? [])
            .filter((message) => turnIdByMessageId.get(message.id) === turn.id)
            .flatMap((message) => parsePersistedTools(message.tool_summary_json))
            .filter((tool) => !tool.succeeded);
          const tools = withoutReportedTools(
            failedToolsByTurnId.get(turn.id) ?? [],
            reported,
          );
          const last = tools[tools.length - 1];
          return last ? [{ turn, tools, failedAt: last.failedAt }] : [];
        },
      );
      return { failedToolsByTurnId, turnIdByMessageId, recoveredFailures };
    }, [detail, effectiveRoomId]);

  const questions = useMemo(
    () => (detail?.room.id === effectiveRoomId ? (detail.questions ?? []) : []),
    [detail, effectiveRoomId],
  );
  // Cards of a turn still running in a live overlay are shown inside it instead.
  const transcriptTimeline = useMemo(() => {
    const liveTurnIds = new Set(
      activeLiveTurns.filter((t) => !t.endedAs).map((t) => t.turnId),
    );
    return buildTranscriptTimeline(
      detail?.messages ?? [],
      terminalNoticeTurns,
      recoveredFailures,
      approvalCards.filter(
        (card) => !card.turnId || !liveTurnIds.has(card.turnId),
      ),
      questions,
      roomTurnsById,
    );
  }, [
    activeLiveTurns,
    approvalCards,
    detail,
    questions,
    recoveredFailures,
    roomTurnsById,
    terminalNoticeTurns,
  ]);

  const pendingQuestionIds = transcriptTimeline.flatMap((entry) =>
    entry.kind === "question" && entry.question.status === "pending"
      ? [questionElementId(entry.question.id)]
      : [],
  );

  // Taken from the timeline so the header pills step through notices in transcript order.
  const noticeTurnIds = useMemo(() => {
    const ids: Record<NoticeTurnStatus, string[]> = {
      failed: [],
      interrupted: [],
      cancelled: [],
    };
    for (const entry of transcriptTimeline) {
      if (entry.kind !== "notice") continue;
      ids[entry.turn.status as NoticeTurnStatus].push(`turn-${entry.turn.id}`);
    }
    return ids;
  }, [transcriptTimeline]);

  const queuedTurns = useMemo(
    () =>
      (detail?.room.id === effectiveRoomId ? (detail.turns ?? []) : []).filter(
        (t) => t.status === "queued",
      ),
    [detail, effectiveRoomId],
  );

  const loadedRoomId =
    detail && detail.room.id === effectiveRoomId ? detail.room.id : null;

  return {
    roomTurnsById,
    approvalCards,
    pendingApprovalCards,
    failedToolsByTurnId,
    turnIdByMessageId,
    questions,
    transcriptTimeline,
    pendingQuestionIds,
    noticeTurnIds,
    queuedTurns,
    loadedRoomId,
  };
}

export type RoomTranscript = ReturnType<typeof useRoomTranscript>;
