import {
  notifyManager,
  replaceEqualDeep,
  type Query,
  type QueryCache,
  type QueryClient,
  type QueryFilters,
  type QueryKey,
} from "@tanstack/react-query";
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

/** Whether the last read of a query was refused for good, so that repeating it is no use. */
export function wasRefused(query: {
  state: { status: string; error: Error | null };
}): boolean {
  const { status, error } = query.state;
  return status === "error" && !isTransientError(error);
}

/** The queries whose data `keepDataWhenCancelled` looks after until their fetch ends. */
const keptQueries = new WeakSet<Query>();

/**
 * A fetch that is cancelled, such as by leaving the page, puts back the state from before it
 * began. That also undoes a later `setState`, so this puts the latest data back once more. A
 * fetch that ends in any other way has the last word.
 */
function keepDataWhenCancelled(cache: QueryCache, query: Query): void {
  if (query.state.fetchStatus === "idle" || keptQueries.has(query)) return;
  keptQueries.add(query);
  let { data } = query.state;
  const unsubscribe = cache.subscribe((event) => {
    if (event.query !== query) return;
    // Observers report their results before the query reports what happened to it.
    if (event.type !== "updated" && event.type !== "removed") return;
    if (event.type === "updated" && query.state.fetchStatus !== "idle") {
      ({ data } = query.state);
      return;
    }
    unsubscribe();
    keptQueries.delete(query);
    const isRolledBack =
      event.type === "updated" &&
      event.action.type === "setState" &&
      // `reset` also sets the state, to that of a query which was never fetched.
      query.isFetched();
    if (isRolledBack && !Object.is(query.state.data, data)) {
      query.setState({ data });
    }
  });
}

/**
 * `setQueriesData` for a change to part of the data, such as a read receipt, a stream event, or
 * the answer to a rename. `setQueriesData` also marks a query as loaded, which would hide that
 * its last refresh failed, end the retries of `refetchAfterTransientError`, and skip a refresh
 * that is still due. This leaves all of that to a refresh. What is not loaded stays so.
 */
export function patchQueriesData<Data>(
  queryClient: QueryClient,
  filters: QueryFilters,
  update: (data: Data | undefined) => Data | undefined,
): void {
  const cache = queryClient.getQueryCache();
  notifyManager.batch(() => {
    for (const query of cache.findAll(filters)) {
      const prev = query.state.data as Data | undefined;
      if (prev === undefined) continue;
      const next = update(prev);
      if (next === undefined) continue;
      const data = replaceEqualDeep(prev, next);
      if (Object.is(data, prev)) continue;
      keepDataWhenCancelled(cache, query);
      query.setState({ data });
    }
  });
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
