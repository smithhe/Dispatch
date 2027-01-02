import { describe, expect, it } from "vitest";
import { makeAgent, NOW } from "../test/fakeClient";
import type {
  ActiveExecutionSummary,
  AgentPulseSummary,
  LiveActivitySummary,
} from "../types";
import {
  agentActivity,
  describeLiveActivityStatus,
  liveActivityTarget,
  pulseActivities,
} from "./liveActivity";

const execution = (
  overrides: Partial<ActiveExecutionSummary> = {},
): ActiveExecutionSummary => ({
  execution_id: "exec_1",
  ticket_id: "tkt_export",
  ticket_title: "Build the export job",
  project_id: "proj_web",
  agent_id: "agent_ada",
  agent_name: "Ada Builder",
  runtime: "codex",
  outcome: "running",
  started_at: NOW,
  ...overrides,
});

const activity = (
  overrides: Partial<LiveActivitySummary> = {},
): LiveActivitySummary => ({
  id: "act_1",
  kind: "chat",
  title: "Plan the rollout",
  agent_id: "agent_ada",
  agent_name: "Ada Builder",
  runtime: "codex",
  status: "running",
  started_at: NOW,
  ...overrides,
});

const pulse = (
  overrides: Partial<AgentPulseSummary> = {},
): AgentPulseSummary => ({
  active_executions: [],
  busy: 0,
  by_runtime: [],
  idle: 0,
  offline: 0,
  online: 0,
  total_agents: 0,
  ...overrides,
});

describe("describeLiveActivityStatus", () => {
  it.each([
    ["running", "Running", "running"],
    ["queued", "Queued", "queued"],
    ["stopping", "Stopping", "warning"],
    ["held", "Held", "danger"],
    ["some_new_status", "Running", "running"],
  ])("describes %s as %s", (status, label, tone) => {
    expect(describeLiveActivityStatus(status)).toEqual({ label, tone });
  });
});

describe("pulseActivities", () => {
  it("prefers the activities from the server, even when there are none", () => {
    const activities = [activity()];
    expect(
      pulseActivities(
        pulse({
          active_activities: activities,
          active_executions: [execution()],
        }),
      ),
    ).toBe(activities);
    expect(
      pulseActivities(
        pulse({ active_activities: [], active_executions: [execution()] }),
      ),
    ).toEqual([]);
  });

  it("describes ticket executions when the server sends only those", () => {
    expect(
      pulseActivities(pulse({ active_executions: [execution()] })),
    ).toEqual([
      {
        id: "exec_1",
        kind: "ticket",
        title: "Build the export job",
        agent_id: "agent_ada",
        agent_name: "Ada Builder",
        runtime: "codex",
        status: "running",
        started_at: NOW,
        ticket_id: "tkt_export",
        project_id: "proj_web",
        hold_reason: undefined,
      },
    ]);
  });

  it.each<[string, Partial<ActiveExecutionSummary>]>([
    ["held", { outcome: "unknown_hold" }],
    ["held", { hold_reason: "Lost contact" }],
    ["held", { hold_reason: "Lost contact", stop_requested: "ticket" }],
    ["stopping", { outcome: "cancelling" }],
    ["stopping", { stop_requested: "ticket" }],
  ])("reports an execution as %s for %j", (status, overrides) => {
    expect(
      pulseActivities(pulse({ active_executions: [execution(overrides)] })),
    ).toMatchObject([{ status }]);
  });
});

describe("agentActivity", () => {
  it("prefers the agent's activity over its ticket execution", () => {
    const current = activity();
    expect(
      agentActivity(
        makeAgent({ active_activity: current, active_execution: execution() }),
      ),
    ).toBe(current);
    expect(
      agentActivity(makeAgent({ active_execution: execution() })),
    ).toMatchObject({ id: "exec_1", kind: "ticket" });
    expect(agentActivity(makeAgent())).toBeUndefined();
  });
});

describe("liveActivityTarget", () => {
  const ids = {
    ticket_id: "tkt_export",
    chat_session_id: "chat_rollout",
    comms_room_id: "room_sync",
  };

  it("opens each kind of work where it happens", () => {
    expect(liveActivityTarget(activity({ kind: "ticket", ...ids }))).toEqual({
      to: "/board",
      search: { ticket: "tkt_export" },
    });
    expect(liveActivityTarget(activity({ kind: "chat", ...ids }))).toEqual({
      to: "/chat",
      search: { session: "chat_rollout" },
    });
    expect(liveActivityTarget(activity({ kind: "comms", ...ids }))).toEqual({
      to: "/comms",
      search: { room: "room_sync" },
    });
  });

  it("leads nowhere without the ID it needs", () => {
    for (const [kind, needed] of [
      ["ticket", "ticket_id"],
      ["chat", "chat_session_id"],
      ["comms", "comms_room_id"],
    ] as const) {
      expect(
        liveActivityTarget(activity({ kind, ...ids, [needed]: undefined })),
      ).toBeNull();
    }
  });
});
