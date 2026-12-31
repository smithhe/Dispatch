import { QueryClient, QueryObserver } from "@tanstack/react-query";
import { describe, expect, it, vi } from "vitest";
import { createQueryRefresher } from "./queryRefresher";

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
