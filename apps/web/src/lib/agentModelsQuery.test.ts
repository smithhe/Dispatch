import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { QueryClient } from "@tanstack/react-query";
import { makeAgent } from "../test/fakeClient";
import {
  agentModelsPrefixKey,
  agentModelsQueryKey,
  isRuntimeAgentModelsQuery,
} from "./agentModelsQuery";

describe("agentModelsQueryKey", () => {
  it("changes with whatever decides which models an agent has", () => {
    const keys = [
      makeAgent(),
      makeAgent({ id: "agent_bo" }),
      makeAgent({ runtime: "antigravity" }),
      makeAgent({ host_id: "host_remote" }),
      makeAgent({ harness_auth_status: "auth_required" }),
    ].map((agent) => JSON.stringify(agentModelsQueryKey(agent)));
    expect(new Set(keys).size).toBe(keys.length);
  });

  it("ignores everything else about the agent", () => {
    expect(
      agentModelsQueryKey(makeAgent({ name: "Renamed", presence: "busy" })),
    ).toEqual(agentModelsQueryKey(makeAgent()));
  });

  it("reads a missing host as the local one", () => {
    expect(agentModelsQueryKey(makeAgent({ host_id: undefined }))).toEqual(
      agentModelsQueryKey(makeAgent({ host_id: "host_local" })),
    );
  });

  it("stays usable while no agent is chosen", () => {
    expect(agentModelsQueryKey(null)).not.toContain(undefined);
  });
});

describe("finding cached model lists", () => {
  const ada = agentModelsQueryKey(makeAgent());
  const bo = agentModelsQueryKey(
    makeAgent({ id: "agent_bo", runtime: "antigravity" }),
  );
  // Each cached query would otherwise keep a timer of five minutes running.
  const client = new QueryClient({
    defaultOptions: { queries: { gcTime: Infinity } },
  });
  beforeAll(() => {
    client.setQueryData(ada, []);
    client.setQueryData(bo, []);
    client.setQueryData(["agents", "agent_ada", "codex"], []);
  });
  afterAll(() => client.clear());

  const found = (filters: Parameters<QueryClient["getQueriesData"]>[0]) =>
    client.getQueriesData(filters).map(([key]) => key);

  it("finds those of one agent, or of all", () => {
    expect(found({ queryKey: agentModelsPrefixKey("agent_ada") })).toEqual([ada]);
    expect(found({ queryKey: agentModelsPrefixKey() })).toEqual([ada, bo]);
  });

  it("finds those of one runtime", () => {
    const ofRuntime = (runtime: "codex" | "antigravity" | "cursor_cloud") =>
      found({ predicate: (query) => isRuntimeAgentModelsQuery(query, runtime) });
    expect(ofRuntime("codex")).toEqual([ada]);
    expect(ofRuntime("antigravity")).toEqual([bo]);
    expect(ofRuntime("cursor_cloud")).toEqual([]);
  });
});
