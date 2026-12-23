import { createContext, useContext } from "react";
import type { OrgChatStreamEvent } from "../types";

export interface SessionEventClearWatermark {
  latestEventSeq: number;
  lastReadSeq: number;
  updatedAt?: string;
}

export interface GlobalChatStreamContextValue {
  eventsBySession: Record<string, OrgChatStreamEvent>;
  runningSessionIds: Record<string, boolean>;
  clearSessionEvent: (
    sessionId: string,
    watermark?: SessionEventClearWatermark,
  ) => void;
  setSessionRunning: (sessionId: string, running: boolean) => void;
}

const DEFAULT_VALUE: GlobalChatStreamContextValue = {
  eventsBySession: {},
  runningSessionIds: {},
  clearSessionEvent: () => {},
  setSessionRunning: () => {},
};

export const GlobalChatStreamContext =
  createContext<GlobalChatStreamContextValue>(DEFAULT_VALUE);

export function useGlobalChatStream(): GlobalChatStreamContextValue {
  return useContext(GlobalChatStreamContext);
}
