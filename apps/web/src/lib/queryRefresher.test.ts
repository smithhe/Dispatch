import {
  defaultScheduler,
  notifyManager,
  QueryClient,
  QueryObserver,
} from "@tanstack/react-query";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { createQueryRefresher, patchQueriesData } from "./queryRefresher";

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

/** `cancellable` reads use their signal, so leaving the page cancels them. */
function setup({ cancellable = false } = {}) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  const loads: {
    resolve: (value: string) => void;
    reject: (error: Error) => void;
  }[] = [];
  const queryFn = vi.fn(
    (context: { signal: AbortSignal }) =>
      new Promise<string>((resolve, reject) => {
        if (cancellable) void context.signal;
        loads.push({ resolve, reject });
      }),
  );
  const observer = new QueryObserver(queryClient, {
    queryKey: ["agents"],
    queryFn,
    staleTime: Infinity,
  });
  const unsubscribe = observer.subscribe(() => {});
  return {
    queryClient,
    refresher: createQueryRefresher(queryClient),
    loads,
    queryFn,
    observer,
    unsubscribe,
  };
}

describe("createQueryRefresher", () => {
  it("fetches once more after a first load, however often it was refreshed", async () => {
    const { refresher, loads, queryFn, observer } = setup();
    refresher.refresh(["agents"]);
    refresher.refresh(["agents"]);
    expect(queryFn).toHaveBeenCalledTimes(1);

    loads[0]!.resolve("stale");
    await flush();
    expect(queryFn).toHaveBeenCalledTimes(2);

    loads[1]!.resolve("current");
    await flush();
    expect(queryFn).toHaveBeenCalledTimes(2);
    expect(observer.getCurrentResult().data).toBe("current");
  });

  it("fetches once more after a first load that failed", async () => {
    const { refresher, loads, queryFn } = setup();
    refresher.refresh(["agents"]);
    loads[0]!.reject(new Error("offline"));
    await flush();
    expect(queryFn).toHaveBeenCalledTimes(2);

    loads[1]!.reject(new Error("offline"));
    await flush();
    expect(queryFn).toHaveBeenCalledTimes(2);
  });

  it("only restarts a refetch that is under way", async () => {
    const { refresher, loads, queryFn } = setup();
    loads[0]!.resolve("first");
    await flush();
    refresher.refresh(["agents"]);
    refresher.refresh(["agents"]);
    expect(queryFn).toHaveBeenCalledTimes(3);

    loads[2]!.resolve("current");
    await flush();
    expect(queryFn).toHaveBeenCalledTimes(3);
  });

  it("stops waiting when cancelled or when the query is removed", async () => {
    const { queryClient, refresher, loads, queryFn, unsubscribe } = setup();
    const cache = queryClient.getQueryCache();
    refresher.refresh(["agents"]);
    expect(cache.hasListeners()).toBe(true);
    refresher.cancel();
    expect(cache.hasListeners()).toBe(false);

    refresher.refresh(["agents"]);
    unsubscribe();
    queryClient.removeQueries({ queryKey: ["agents"] });
    expect(cache.hasListeners()).toBe(false);

    loads[0]!.resolve("stale");
    await flush();
    expect(queryFn).toHaveBeenCalledTimes(1);
  });
});

describe("patchQueriesData", () => {
  const shout = (data: string | undefined) => data && `${data}!`;

  it("keeps the error of a failed refresh until a refresh succeeds", async () => {
    const { queryClient, loads, observer } = setup();
    loads[0]!.resolve("first");
    await flush();
    void observer.refetch();
    loads[1]!.reject(new Error("offline"));
    await flush();
    const failed = observer.getCurrentResult();
    expect(failed).toMatchObject({ status: "error", data: "first" });

    // Also while the next attempt is under way.
    patchQueriesData(queryClient, { queryKey: ["agents"] }, shout);
    void observer.refetch();
    patchQueriesData(queryClient, { queryKey: ["agents"] }, shout);
    await flush();
    expect(observer.getCurrentResult()).toMatchObject({
      status: "error",
      error: failed.error,
      errorUpdatedAt: failed.errorUpdatedAt,
      dataUpdatedAt: failed.dataUpdatedAt,
      isStale: true,
      data: "first!!",
    });

    loads[2]!.resolve("current");
    await flush();
    expect(observer.getCurrentResult()).toMatchObject({
      status: "success",
      error: null,
      data: "current",
    });
  });

  it("patches what is loaded, and adds nothing to what is not", async () => {
    const { queryClient, loads, observer } = setup();
    patchQueriesData(queryClient, { queryKey: ["agents"] }, shout);
    patchQueriesData(queryClient, { queryKey: ["teams"] }, () => "new");
    expect(observer.getCurrentResult().status).toBe("pending");
    expect(queryClient.getQueryState(["teams"])).toBeUndefined();

    loads[0]!.resolve("first");
    await flush();
    patchQueriesData(queryClient, { queryKey: ["agents"] }, shout);
    await flush();
    expect(observer.getCurrentResult()).toMatchObject({
      status: "success",
      data: "first!",
    });
  });

  it("adds nothing to what has not loaded, whatever the update returns", () => {
    const { queryClient, observer } = setup();
    const update = vi.fn(() => "new");
    patchQueriesData(queryClient, { queryKey: ["agents"] }, update);
    expect(update).not.toHaveBeenCalled();
    expect(observer.getCurrentResult()).toMatchObject({
      status: "pending",
      data: undefined,
    });
  });

  it("leaves a refresh that is still due to be made", async () => {
    const { queryClient, loads, observer } = setup();
    loads[0]!.resolve("first");
    await flush();
    const { dataUpdatedAt } = observer.getCurrentResult();
    await queryClient.invalidateQueries({
      queryKey: ["agents"],
      refetchType: "none",
    });
    patchQueriesData(queryClient, { queryKey: ["agents"] }, shout);
    expect(observer.getCurrentResult()).toMatchObject({
      status: "success",
      data: "first!",
      dataUpdatedAt,
      isStale: true,
    });
  });

  it("reports only what changed, all at once", () => {
    const queryClient = new QueryClient();
    const room = { id: "room_1", tags: ["release"] };
    queryClient.setQueryData(["rooms", "open"], { count: 1, room });
    queryClient.setQueryData(["rooms", "closed"], { count: 2, room });
    const updated = vi.fn();
    onTestFinished(queryClient.getQueryCache().subscribe(updated));
    const schedule = vi.fn(defaultScheduler);
    notifyManager.setScheduler(schedule);
    onTestFinished(() => notifyManager.setScheduler(defaultScheduler));
    const render = notifyManager.batchCalls(() => {});
    for (const name of ["open", "closed"]) {
      const observer = new QueryObserver(queryClient, {
        queryKey: ["rooms", name],
        enabled: false,
      });
      onTestFinished(observer.subscribe(render));
    }
    updated.mockClear();
    schedule.mockClear();
    const patch = (count?: number) =>
      patchQueriesData<{ count: number; room: typeof room }>(
        queryClient,
        { queryKey: ["rooms"] },
        (prev) =>
          prev && {
            count: count ?? prev.count,
            room: { ...prev.room, tags: [...prev.room.tags] },
          },
      );

    patch();
    expect(updated).not.toHaveBeenCalled();
    expect(schedule).not.toHaveBeenCalled();

    patch(3);
    expect(schedule).toHaveBeenCalledOnce();
    const open = queryClient.getQueryData<{ count: number; room: object }>([
      "rooms",
      "open",
    ]);
    expect(open).toEqual({ count: 3, room });
    expect(open!.room).toBe(room);
  });

  describe("while a refresh is under way", () => {
    /** A query whose last refresh failed, with the next one on its way. */
    async function setupRetry() {
      const context = setup({ cancellable: true });
      const { queryClient, loads, observer } = context;
      loads[0]!.resolve("first");
      await flush();
      void observer.refetch();
      loads[1]!.reject(new Error("offline"));
      await flush();
      const { error, errorUpdatedAt } = observer.getCurrentResult();
      expect(error).toEqual(new Error("offline"));
      void observer.refetch();
      const cache = queryClient.getQueryCache();
      return {
        ...context,
        cache,
        failure: { status: "error", error, errorUpdatedAt },
        patch: () =>
          patchQueriesData(queryClient, { queryKey: ["agents"] }, shout),
        state: () => queryClient.getQueryState(["agents"]),
      };
    }

    it("outlives the page being left, like the error does", async () => {
      const { cache, failure, patch, state, unsubscribe } = await setupRetry();
      patch();
      patch();
      expect(state()).toMatchObject({ ...failure, fetchStatus: "fetching" });

      unsubscribe();
      const patched = { ...failure, fetchStatus: "idle", data: "first!!" };
      expect(state()).toMatchObject(patched);
      expect(cache.hasListeners()).toBe(false);
      await flush();
      expect(state()).toMatchObject(patched);
    });

    it("outlives a cancelled refresh that replaced another", async () => {
      const { queryClient, cache, failure, observer, patch, state } =
        await setupRetry();
      patch();
      void observer.refetch();
      patch();
      await queryClient.cancelQueries({ queryKey: ["agents"] });
      const patched = { ...failure, fetchStatus: "idle", data: "first!!" };
      expect(state()).toMatchObject(patched);
      expect(observer.getCurrentResult()).toMatchObject(patched);
      expect(cache.hasListeners()).toBe(false);

      // The next refresh is looked after as well.
      void observer.refetch();
      patch();
      await queryClient.cancelQueries({ queryKey: ["agents"] });
      expect(state()).toMatchObject({ ...failure, data: "first!!!" });
      expect(cache.hasListeners()).toBe(false);
    });

    it("gives way to what the refresh brings", async () => {
      const { queryClient, cache, loads, observer, patch, state, unsubscribe } =
        await setupRetry();
      patch();
      expect(cache.hasListeners()).toBe(true);
      loads[2]!.resolve("current");
      await flush();
      const current = { status: "success", error: null, data: "current" };
      expect(state()).toMatchObject(current);
      expect(cache.hasListeners()).toBe(false);

      // Nor does cancelling a later refresh bring the patch back.
      void observer.refetch();
      await queryClient.cancelQueries({ queryKey: ["agents"] });
      expect(state()).toMatchObject(current);
      unsubscribe();
      expect(state()).toMatchObject(current);
    });

    it("gives way to data that was set after it", async () => {
      const { queryClient, cache, patch, state, unsubscribe } =
        await setupRetry();
      patch();
      queryClient.setQueryData(["agents"], "created");
      unsubscribe();
      expect(state()).toMatchObject({ status: "success", data: "created" });
      expect(cache.hasListeners()).toBe(false);
    });

    it("stays when the refresh fails", async () => {
      const { cache, loads, patch, state } = await setupRetry();
      patch();
      loads[2]!.reject(new Error("still offline"));
      await flush();
      expect(state()).toMatchObject({
        status: "error",
        error: new Error("still offline"),
        data: "first!",
      });
      expect(cache.hasListeners()).toBe(false);
    });

    it("does not come back into a query that was reset or removed", async () => {
      const first = await setupRetry();
      first.patch();
      first.cache.find({ queryKey: ["agents"] })!.reset();
      expect(first.state()).toMatchObject({
        status: "pending",
        data: undefined,
      });
      expect(first.cache.hasListeners()).toBe(false);

      const second = await setupRetry();
      second.patch();
      second.queryClient.removeQueries({ queryKey: ["agents"] });
      expect(second.state()).toBeUndefined();
      expect(second.cache.hasListeners()).toBe(false);
    });

    it("also outlives the page being left after a refresh that worked", async () => {
      const { queryClient, loads, unsubscribe } = setup({ cancellable: true });
      loads[0]!.resolve("first");
      await flush();
      void queryClient.invalidateQueries({ queryKey: ["agents"] });
      patchQueriesData(queryClient, { queryKey: ["agents"] }, shout);
      unsubscribe();
      expect(queryClient.getQueryState(["agents"])).toMatchObject({
        status: "success",
        fetchStatus: "idle",
        data: "first!",
        isInvalidated: true,
      });
      expect(queryClient.getQueryCache().hasListeners()).toBe(false);
    });
  });
});
