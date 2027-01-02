import { useCallback, useEffect, useMemo, useRef } from "react";
import { useQueryClient } from "@tanstack/react-query";
import type { ScheduleRoomsRefresh } from "../../lib/globalCommsStream";
import { createQueryRefresher, wasRefused } from "../../lib/queryRefresher";

/** Coalesced refetches of what the event streams report as changed. */
export function useShellRefreshes() {
  const queryClient = useQueryClient();

  const queryRefresher = useMemo(
    () => createQueryRefresher(queryClient),
    [queryClient],
  );

  // The Dashboard shows both Inbox counts and who is busy. One timer serves both, so that
  // refreshing them together fetches it once.
  const dashboardRefreshTimerRef = useRef<number | null>(null);
  const inboxRefreshDueRef = useRef(false);
  const agentsRefreshDueRef = useRef(false);
  const scheduleDashboardRefresh = useCallback(() => {
    if (dashboardRefreshTimerRef.current !== null) return;
    dashboardRefreshTimerRef.current = window.setTimeout(() => {
      dashboardRefreshTimerRef.current = null;
      queryRefresher.refresh(["dashboard"]);
      if (inboxRefreshDueRef.current) {
        inboxRefreshDueRef.current = false;
        queryRefresher.refresh(["inbox"]);
      }
      if (agentsRefreshDueRef.current) {
        agentsRefreshDueRef.current = false;
        queryRefresher.refresh(["agents-teams"]);
      }
    }, 300);
  }, [queryRefresher]);

  // Turns starting and ending change who is busy, on the Dashboard and in Agents & Teams.
  const schedulePresenceRefresh = useCallback(() => {
    agentsRefreshDueRef.current = true;
    scheduleDashboardRefresh();
  }, [scheduleDashboardRefresh]);

  const refreshInboxCounts = useCallback(() => {
    // Makes up for a refresh of the Inbox that is still scheduled, too.
    inboxRefreshDueRef.current = false;
    queryRefresher.refresh(["inbox"]);
    scheduleDashboardRefresh();
  }, [queryRefresher, scheduleDashboardRefresh]);

  // For when the Inbox may have changed unseen, which a burst of snapshots can report.
  const scheduleInboxRefresh = useCallback(() => {
    inboxRefreshDueRef.current = true;
    scheduleDashboardRefresh();
  }, [scheduleDashboardRefresh]);

  const commsRefreshTimerRef = useRef<number | null>(null);
  const refusedRoomsRefreshDueRef = useRef(false);
  const scheduleCommsRoomsRefresh = useCallback<ScheduleRoomsRefresh>(
    ({ skipRefused = false } = {}) => {
      if (!skipRefused) refusedRoomsRefreshDueRef.current = true;
      if (commsRefreshTimerRef.current !== null) return;
      commsRefreshTimerRef.current = window.setTimeout(() => {
        commsRefreshTimerRef.current = null;
        const includesRefused = refusedRoomsRefreshDueRef.current;
        refusedRoomsRefreshDueRef.current = false;
        void queryClient.invalidateQueries({
          queryKey: ["comms-rooms"],
          predicate: (query) => includesRefused || !wasRefused(query),
        });
      }, 250);
    },
    [queryClient],
  );

  const cancelScheduledRefreshes = useCallback(() => {
    for (const timerRef of [commsRefreshTimerRef, dashboardRefreshTimerRef]) {
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
        timerRef.current = null;
      }
    }
    inboxRefreshDueRef.current = false;
    agentsRefreshDueRef.current = false;
    refusedRoomsRefreshDueRef.current = false;
    queryRefresher.cancel();
  }, [queryRefresher]);
  useEffect(() => cancelScheduledRefreshes, [cancelScheduledRefreshes]);

  return {
    queryRefresher,
    schedulePresenceRefresh,
    refreshInboxCounts,
    scheduleInboxRefresh,
    scheduleCommsRoomsRefresh,
    cancelScheduledRefreshes,
  };
}

export type ShellRefreshes = ReturnType<typeof useShellRefreshes>;
