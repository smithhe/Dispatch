import { createContext, useContext } from "react";
import type { OrgChatStreamEvent } from "../types";

export interface GlobalChatStreamContextValue {
  eventsBySession: Record<string, OrgChatStreamEvent>;
  clearSessionEvent: (sessionId: string) => void;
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
