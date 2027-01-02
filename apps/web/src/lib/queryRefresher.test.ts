import { QueryClient, QueryObserver } from "@tanstack/react-query";
import { describe, expect, it, vi } from "vitest";
import { createQueryRefresher, patchQueriesData } from "./queryRefresher";

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

function setup() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  const loads: {
    resolve: (value: string) => void;
    reject: (error: Error) => void;
  }[] = [];
  const queryFn = vi.fn(
    () =>
      new Promise<string>((resolve, reject) => {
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
});
