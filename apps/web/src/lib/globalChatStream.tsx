import { createContext, useContext } from "react";
import type { OrgChatStreamEvent } from "../types";

export interface SessionEventClearWatermark {
  latestEventSeq: number;
  lastReadSeq: number;
  updatedAt?: string;
}

export interface GlobalChatStreamContextValue {
  eventsBySession: Record<string, OrgChatStreamEvent>;
  clearSessionEvent: (
    sessionId: string,
    watermark?: SessionEventClearWatermark,
  ) => void;
}

const DEFAULT_VALUE: GlobalChatStreamContextValue = {
  eventsBySession: {},
  clearSessionEvent: () => {},
};

export const GlobalChatStreamContext =
  createContext<GlobalChatStreamContextValue>(DEFAULT_VALUE);

export function useGlobalChatStream(): GlobalChatStreamContextValue {
  return useContext(GlobalChatStreamContext);
}
