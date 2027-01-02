import type { Query, QueryClient, QueryKey } from "@tanstack/react-query";
import { isTransientError } from "../api/client";

const FAILED_READ_RETRY_MS = 20_000;

/**
 * A `refetchInterval` for data that events keep fresh, when nothing else would repeat a read
 * that failed. One that was refused for good is left alone.
 */
export function refetchAfterTransientError(query: {
  state: { status: string; error: Error | null };
}): number | false {
  const { status, error } = query.state;
  return status === "error" && isTransientError(error)
    ? FAILED_READ_RETRY_MS
    : false;
}

export interface QueryRefresher {
  /** Invalidates every query under the key, including ones still loading for the first time. */
  refresh: (queryKey: QueryKey) => void;
  /** Drops the refetches still waiting for a first load to settle. */
  cancel: () => void;
}

/**
 * `invalidateQueries` restarts a refetch that is under way, but joins a first load, whose
 * answer may predate the change and still marks the query fresh. Those queries are
 * invalidated once more when that load settles.
 */
export function createQueryRefresher(queryClient: QueryClient): QueryRefresher {
  const cache = queryClient.getQueryCache();
  const waiting = new Set<Query>();
  let unsubscribe: (() => void) | null = null;

  const stopIfDone = () => {
    if (waiting.size > 0) return;
    unsubscribe?.();
    unsubscribe = null;
  };

  return {
    refresh(queryKey) {
      for (const query of cache.findAll({ queryKey })) {
        if (
          query.state.data === undefined &&
          query.state.fetchStatus !== "idle"
        ) {
          waiting.add(query);
        }
      }
      if (waiting.size > 0) {
        unsubscribe ??= cache.subscribe(({ type, query }) => {
          if (!waiting.has(query)) return;
          const isRemoved = type === "removed";
          if (!isRemoved && query.state.fetchStatus !== "idle") return;
          waiting.delete(query);
          stopIfDone();
          if (!isRemoved) {
            void queryClient.invalidateQueries({
              queryKey: query.queryKey,
              exact: true,
            });
          }
        });
      }
      void queryClient.invalidateQueries({ queryKey });
    },
    cancel() {
      waiting.clear();
      stopIfDone();
    },
  };
}
