import type {
  AgentChatTurnItem,
  AgentQuestionStatus,
  ChatContextUsage,
  ChatSubAgentItem,
} from "../../types";
import type { ChatToolCallKind } from "./toolCalls";
import type { DerivedTurnStatus } from "./turnStatus";

export interface ChatToolCallCardState {
  key: string;
  callId: string;
  turnId?: string;
  seq: number;
  toolName: string;
  kind: ChatToolCallKind;
  displayName: string;
  status: "running" | "succeeded" | "failed";
  startedSummary?: string;
  completedSummary?: string;
  createdAt: string;
  completedAt?: string;
}

export interface ChatApprovalCardState {
  key: string;
  decisionCardId?: string;
  turnId?: string;
  seq: number;
  action: string;
  summary: string;
  repository?: string;
  status: "pending" | "approved" | "rejected";
  resolution?: string;
  reason?: string;
  createdAt: string;
}

export interface ChatCheckpointInfo {
  turnId: string;
  checkpointRef: string;
  commitSha?: string;
  summary?: string;
}

export interface CommsRoomOpenedCardState {
  roomId: string;
  title: string;
  topic?: string;
  participantAgentIds: string[];
  seq: number;
  turnId?: string;
  createdAt: string;
}

/** An agent room opened from this thread that has since reported back. */
export interface CommsRoomClosedCardState {
  roomId: string;
  title: string;
  summary?: string;
  closedByAgentName?: string;
  seq: number;
  createdAt: string;
}

export interface DerivedChatRuntimeState {
  turnStatuses: Map<string, DerivedTurnStatus>;
  streamingTextByTurn: Map<string, string>;
  finalTextByTurn: Map<string, string>;
  errorByTurn: Map<string, string>;
  toolCalls: ChatToolCallCardState[];
  approvals: ChatApprovalCardState[];
  checkpointsByTurn: Map<string, ChatCheckpointInfo>;
  /** Rooms still open; a closed room is only listed in `commsRoomsClosed`. */
  commsRoomsOpened: CommsRoomOpenedCardState[];
  commsRoomsClosed: CommsRoomClosedCardState[];
  /** Latest status the event stream reported for each inline question. */
  questionStatuses: Map<string, AgentQuestionStatus>;
  activeTurn: {
    id: string;
    turnSeq: number;
    status: DerivedTurnStatus;
  } | null;
  queuedTurns: AgentChatTurnItem[];
  latestEventSeq: number;
  contextUsage: ChatContextUsage | null;
  subAgents: ChatSubAgentItem[];
}
