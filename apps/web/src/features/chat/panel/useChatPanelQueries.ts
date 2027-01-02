import { useCallback, useMemo, useState, type RefObject } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../../api/workspace";
import {
  formatAgentAuthStatusLabel,
  formatProviderStatusLabel,
} from "../../../lib/agentAuth";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatContextUsage,
  ChatScopeKind,
} from "../../../types";
import {
  FALLBACK_CHAT_SKILLS_CATALOG,
  INITIAL_CHAT_HISTORY_PAGE_SIZE,
  formatSessionMeta,
  type TelemetrySnapshot,
} from "./chatPanelModel";

export interface UseChatPanelQueriesOptions {
  orgId?: string;
  scopeKind?: ChatScopeKind;
  productId?: string;
  projectId?: string;
  ticketId?: string;
  listFilterAgentId?: string;
  includeArchived: boolean;
  hideSessionRail: boolean;
  activeSessionId: string | null;
  isMountedRef: RefObject<boolean>;
}

export function useChatPanelQueries({
  orgId,
  scopeKind,
  productId,
  projectId,
  ticketId,
  listFilterAgentId,
  includeArchived,
  hideSessionRail,
  activeSessionId,
  isMountedRef,
}: UseChatPanelQueriesOptions) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Per-session monotonic telemetry snapshots stamped ONLY by full `getChatSession` fetches
  // (and independent context-usage updates on `compactSessionMutation`), preserved across
  // session switches so cached revisits within `staleTime` retain their fold watermark.
  const [telemetrySnapshots, setTelemetrySnapshots] = useState<
    Record<string, TelemetrySnapshot>
  >({});

  const sessionsQueryKey = useMemo(
    () =>
      [
        "chat-sessions",
        {
          orgId: orgId ?? null,
          agentId: listFilterAgentId ?? null,
          scopeKind: scopeKind ?? null,
          productId: productId ?? null,
          projectId: projectId ?? null,
          ticketId: ticketId ?? null,
          includeArchived,
        },
      ] as const,
    [
      orgId,
      listFilterAgentId,
      scopeKind,
      productId,
      projectId,
      ticketId,
      includeArchived,
    ],
  );

  const sessionsQuery = useQuery({
    queryKey: sessionsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatSessions(
        {
          org_id: orgId,
          agent_id: listFilterAgentId,
          scope_kind: scopeKind,
          product_id: productId,
          project_id: projectId,
          ticket_id: ticketId,
          include_archived: includeArchived,
        },
        signal,
      ),
    enabled: !hideSessionRail,
    staleTime: 10_000,
    retry: false,
  });

  const agentsQueryKey = useMemo(
    () =>
      orgId ? (["agents-teams", orgId] as const) : (["agents-teams"] as const),
    [orgId],
  );

  const agentsQuery = useQuery({
    queryKey: agentsQueryKey,
    queryFn: ({ signal }) => api.listAgentsAndTeams(orgId, signal),
    staleTime: 15_000,
    retry: false,
  });

  const needsLegacyProviderFallback =
    agentsQuery.isSuccess &&
    (agentsQuery.data?.agents ?? []).some(
      (a) => a.harness_auth_status === undefined,
    );

  const providersQuery = useQuery({
    queryKey: orgId ? ["providers", orgId] : ["providers"],
    queryFn: ({ signal }) => api.listProviders(orgId, signal),
    enabled: needsLegacyProviderFallback,
    staleTime: 10_000,
    retry: false,
  });

  const chatProvidersQuery = useQuery({
    queryKey: orgId ? ["chat-providers", orgId] : ["chat-providers"],
    queryFn: ({ signal }) => api.listChatProviders(orgId, signal),
    staleTime: 10_000,
    retry: false,
  });

  const skillsQuery = useQuery({
    queryKey: ["chat-skills", orgId ?? null, activeSessionId ?? null] as const,
    queryFn: ({ signal }) =>
      typeof api.listChatSkills === "function"
        ? api.listChatSkills({
            orgId,
            sessionId: activeSessionId ?? undefined,
            signal,
          })
        : Promise.resolve(FALLBACK_CHAT_SKILLS_CATALOG),
    staleTime: 60_000,
    retry: false,
  });

  const sessions = useMemo(
    () => sessionsQuery.data?.sessions ?? [],
    [sessionsQuery.data?.sessions],
  );
  const agents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const scopedAgents = useMemo(
    () =>
      listFilterAgentId
        ? agents.filter((a) => a.id === listFilterAgentId)
        : agents,
    [agents, listFilterAgentId],
  );
  const selectableAgents = useMemo(
    () => scopedAgents.filter((a) => a.status !== "disabled"),
    [scopedAgents],
  );

  const providersByRuntime = useMemo(
    () =>
      new Map(
        (providersQuery.data?.providers ?? []).map((p) => [p.runtime_kind, p]),
      ),
    [providersQuery.data?.providers],
  );
  const chatProvidersByRuntime = useMemo(
    () =>
      new Map(
        (chatProvidersQuery.data?.providers ?? []).map((p) => [
          p.runtime_kind,
          p,
        ]),
      ),
    [chatProvidersQuery.data?.providers],
  );

  const detailQueryKey = useMemo(
    () => ["chat-session-detail", activeSessionId, orgId ?? null] as const,
    [activeSessionId, orgId],
  );

  const detailQuery = useQuery({
    queryKey: detailQueryKey,
    queryFn: async ({ signal }) => {
      const targetSessionId = activeSessionId!;
      const targetOrgKey = orgId ?? null;
      const res = await api.getChatSession(targetSessionId, {
        orgId,
        limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
        signal,
      });
      if (!signal?.aborted && isMountedRef.current) {
        const fetchedSeq = res.session.latest_event_seq ?? 0;
        const key = `${targetOrgKey ?? ""}:${res.session.id}`;
        setTelemetrySnapshots((prevMap) => {
          const prev = prevMap[key];
          const updateMain = !prev || fetchedSeq >= prev.asOfSeq;
          const updateContext = !prev || fetchedSeq >= prev.contextUsageAsOfSeq;
          return {
            ...prevMap,
            [key]: {
              asOfSeq: updateMain ? fetchedSeq : prev.asOfSeq,
              subAgents: updateMain ? (res.sub_agents ?? []) : prev.subAgents,
              contextUsageAsOfSeq: updateContext
                ? fetchedSeq
                : prev.contextUsageAsOfSeq,
              contextUsage: updateContext
                ? (res.context_usage ?? null)
                : prev.contextUsage,
            },
          };
        });
      }
      return res;
    },
    enabled: Boolean(activeSessionId),
    staleTime: 5_000,
    retry: false,
  });

  const turnsQueryKey = useMemo(
    () => ["chat-turns", activeSessionId, orgId ?? null] as const,
    [activeSessionId, orgId],
  );

  const turnsQuery = useQuery({
    queryKey: turnsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatTurns(activeSessionId!, {
        orgId,
        limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
        signal,
      }),
    enabled: Boolean(activeSessionId),
    staleTime: 5_000,
    retry: false,
  });

  const eventsQueryKey = useMemo(
    () => ["chat-events", activeSessionId, orgId ?? null] as const,
    [activeSessionId, orgId],
  );

  const eventsQuery = useQuery({
    queryKey: eventsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatEvents(
        activeSessionId!,
        { orgId, excludeDeltas: true },
        signal,
      ),
    enabled: Boolean(activeSessionId),
    staleTime: 5_000,
    retry: false,
  });

  const updateCompactTelemetry = useCallback(
    (
      requestOrgId: string | null,
      sessionId: string,
      compactSeq: number,
      contextUsage: ChatContextUsage,
    ) => {
      const key = `${requestOrgId ?? ""}:${sessionId}`;
      const cachedDetail =
        queryClient.getQueryData<AgentChatSessionDetailResponse>([
          "chat-session-detail",
          sessionId,
          requestOrgId,
        ]);
      setTelemetrySnapshots((prevMap) => {
        const prev = prevMap[key];
        const updateContext = !prev || compactSeq >= prev.contextUsageAsOfSeq;
        return {
          ...prevMap,
          [key]: {
            asOfSeq: prev?.asOfSeq ?? 0,
            subAgents: prev?.subAgents ?? cachedDetail?.sub_agents ?? [],
            contextUsageAsOfSeq: updateContext
              ? compactSeq
              : prev.contextUsageAsOfSeq,
            contextUsage: updateContext ? contextUsage : prev.contextUsage,
          },
        };
      });
    },
    [queryClient],
  );

  const activeSession: AgentChatSessionSummary | null =
    detailQuery.data?.session.id === activeSessionId
      ? detailQuery.data.session
      : (sessions.find((s) => s.id === activeSessionId) ?? null);

  const initialTelemetry = useMemo(() => {
    if (!activeSessionId) {
      return undefined;
    }
    const key = `${orgId ?? ""}:${activeSessionId}`;
    const snap = telemetrySnapshots[key];
    if (snap) {
      return {
        asOfSeq: snap.asOfSeq,
        contextUsageAsOfSeq: snap.contextUsageAsOfSeq,
        contextUsage: snap.contextUsage,
        subAgents: snap.subAgents,
      };
    }
    if (detailQuery.data?.session.id !== activeSessionId) {
      return undefined;
    }
    return {
      asOfSeq: 0,
      contextUsageAsOfSeq: 0,
      contextUsage: detailQuery.data.context_usage,
      subAgents: detailQuery.data.sub_agents,
    };
  }, [activeSessionId, detailQuery.data, orgId, telemetrySnapshots]);

  const isTranscriptReady = Boolean(
    activeSession &&
      !detailQuery.isLoading &&
      detailQuery.data?.session.id === activeSession.id,
  );
  const detailSessionId = detailQuery.data?.session.id ?? null;

  // Per-agent host & single-harness auth readiness for the active session.
  const activeSessionAgent = useMemo(
    () =>
      activeSession
        ? agents.find((a) => a.id === activeSession.agent_id)
        : undefined,
    [activeSession, agents],
  );
  const activeRuntimeProvider = activeSession
    ? providersByRuntime.get(activeSession.agent_runtime_kind)
    : undefined;
  const activeChatProvider = activeSession
    ? chatProvidersByRuntime.get(activeSession.agent_runtime_kind)
    : undefined;
  const activeAgentAuthStatus = activeSessionAgent?.harness_auth_status;
  const isActiveHostOffline = Boolean(
    activeSession &&
      (activeAgentAuthStatus === "host_offline" ||
        activeSessionAgent?.host_status === "offline"),
  );
  const useLegacyGlobalProviderFallback =
    agentsQuery.isSuccess &&
    activeSessionAgent !== undefined &&
    activeAgentAuthStatus === undefined;
  const isProviderDisconnected = Boolean(
    activeSession &&
      !isActiveHostOffline &&
      (activeAgentAuthStatus !== undefined
        ? activeAgentAuthStatus !== "connected"
        : useLegacyGlobalProviderFallback &&
          ((activeRuntimeProvider &&
            activeRuntimeProvider.status !== "connected") ||
            (activeChatProvider && !activeChatProvider.configured))),
  );
  const disconnectedProviderStatusText = useMemo(() => {
    if (activeAgentAuthStatus && activeAgentAuthStatus !== "connected") {
      return formatAgentAuthStatusLabel(activeAgentAuthStatus).toLowerCase();
    }
    if (
      activeRuntimeProvider &&
      activeRuntimeProvider.status !== "connected"
    ) {
      return formatProviderStatusLabel(
        activeRuntimeProvider.status,
      ).toLowerCase();
    }
    if (activeChatProvider && !activeChatProvider.configured) {
      return "not configured for chat";
    }
    return "not configured";
  }, [activeAgentAuthStatus, activeChatProvider, activeRuntimeProvider]);

  const supportsSteer = Boolean(
    activeChatProvider?.capabilities.supports_steer ??
      activeRuntimeProvider?.capabilities.supports_steer ??
      false,
  );
  const sessionMeta = formatSessionMeta(activeSession);

  return {
    sessionsQueryKey,
    sessionsQuery,
    agentsQuery,
    skillsQuery,
    detailQuery,
    turnsQuery,
    eventsQuery,
    sessions,
    agents,
    scopedAgents,
    selectableAgents,
    providersByRuntime,
    activeSession,
    initialTelemetry,
    updateCompactTelemetry,
    isTranscriptReady,
    detailSessionId,
    activeSessionAgent,
    activeAgentAuthStatus,
    isActiveHostOffline,
    isProviderDisconnected,
    disconnectedProviderStatusText,
    supportsSteer,
    sessionMeta,
  };
}
