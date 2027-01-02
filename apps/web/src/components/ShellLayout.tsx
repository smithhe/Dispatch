import { useEffect, useMemo, useRef, useState } from "react";
import { Outlet } from "@tanstack/react-router";
import { useWorkspaceApi } from "../api/workspace";
import { ShellSidebar } from "../features/shell/ShellSidebar";
import { ShellTopbar } from "../features/shell/ShellTopbar";
import { useChatAttentionCount } from "../features/shell/useChatAttentionCount";
import { useGlobalChatConnection } from "../features/shell/useGlobalChatConnection";
import { useGlobalCommsConnection } from "../features/shell/useGlobalCommsConnection";
import { useLiveChatSessions } from "../features/shell/useLiveChatSessions";
import { useServerMetaQuery } from "../features/shell/useServerMetaQuery";
import { useShellQueries } from "../features/shell/useShellQueries";
import { useShellRefreshes } from "../features/shell/useShellRefreshes";
import { useShellRoute } from "../features/shell/useShellRoute";
import { ShellWorkspaceContext } from "../lib/chatWorkspace";
import { GlobalChatStreamContext } from "../lib/globalChatStream";
import { GlobalCommsStreamContext } from "../lib/globalCommsStream";
import { initialAiDrawerOpen } from "../lib/layout";
import { liveUpdatesHealth } from "../lib/liveUpdates";
import { isServerMeta } from "../lib/meta";
import { AiDrawer } from "./AiDrawer";
import { ChatWorkspaceHeader } from "./ChatWorkspace";
import { QuickAddModal } from "./QuickAddModal";

export function ShellLayout() {
  const api = useWorkspaceApi();
  const { pathname, locationSearch, chatSection, backTarget } = useShellRoute();

  const [aiOpen, setAiOpen] = useState(() =>
    initialAiDrawerOpen(
      typeof window === "undefined" ? undefined : window.innerWidth,
    ),
  );
  const [quickAddOpen, setQuickAddOpen] = useState(false);

  // The order of these hooks is the order in which their effects run and subscribe.
  const metaQuery = useServerMetaQuery();
  const queries = useShellQueries();
  const {
    dashboardQuery,
    chatSessionsBadgeQuery,
    commsRoomsBadgeQuery,
    resolvedOrgId,
  } = queries;
  const dashboard = dashboardQuery.data;
  const commsAttentionCount = commsRoomsBadgeQuery.data?.attentionCount ?? 0;

  const liveChatSessions = useLiveChatSessions({ chatSessionsBadgeQuery });
  const {
    liveChatBadgeEvents,
    setLiveChatBadgeEvents,
    setRunningSessionIds,
    latestRunningSeqRef,
    activeTurnIdsBySessionRef,
    globalChatStreamValue,
  } = liveChatSessions;
  const refreshes = useShellRefreshes();
  const { cancelScheduledRefreshes } = refreshes;

  const prevScopeRef = useRef<{ api: typeof api; orgId: string | undefined }>({
    api,
    orgId: resolvedOrgId,
  });
  // Clear live SSE overlays, scheduled refreshes & active turn running state only on genuine
  // API/org switches (NOT on the initial boot transition `undefined -> orgId`).
  useEffect(() => {
    const prev = prevScopeRef.current;
    const apiChanged = prev.api !== api;
    const orgSwitched =
      prev.orgId !== undefined &&
      resolvedOrgId !== undefined &&
      prev.orgId !== resolvedOrgId;
    prevScopeRef.current = { api, orgId: resolvedOrgId };
    if (apiChanged || orgSwitched) {
      cancelScheduledRefreshes();
      latestRunningSeqRef.current = {};
      activeTurnIdsBySessionRef.current = {};
      setLiveChatBadgeEvents({});
      setRunningSessionIds({});
    }
  }, [api, cancelScheduledRefreshes, resolvedOrgId]);

  const chatStreamState = useGlobalChatConnection({
    queries,
    liveChatSessions,
    refreshes,
  });
  const { commsStreamState, globalCommsStreamValue } = useGlobalCommsConnection({
    queries,
    refreshes,
  });

  const chatAttentionCount = useChatAttentionCount({
    chatSessionsBadgeQuery,
    liveChatBadgeEvents,
  });

  const serverMeta =
    metaQuery.data && isServerMeta(metaQuery.data) ? metaQuery.data : null;
  const attentionCount = dashboard?.attention.total_attention_count ?? 0;
  const orgName = dashboard?.org_name;

  const liveUpdates = liveUpdatesHealth(chatStreamState, commsStreamState);

  const shellWorkspaceValue = useMemo(
    () => ({
      chatAttentionCount,
      commsAttentionCount,
      inboxAttentionCount: attentionCount,
      orgName,
      backTarget,
      liveUpdates,
    }),
    [
      attentionCount,
      backTarget,
      chatAttentionCount,
      commsAttentionCount,
      liveUpdates,
      orgName,
    ],
  );

  return (
    <div className={`app-shell${chatSection ? " is-chat-workspace" : ""}`}>
      {chatSection ? null : (
        <ShellTopbar
          dashboard={dashboard}
          aiOpen={aiOpen}
          onQuickAdd={() => setQuickAddOpen(true)}
          onToggleAi={() => setAiOpen((open) => !open)}
        />
      )}

      <div className="workspace-body">
        {chatSection ? null : (
          <ShellSidebar
            pathname={pathname}
            chatAttentionCount={chatAttentionCount}
            commsAttentionCount={commsAttentionCount}
            attentionCount={attentionCount}
            liveUpdates={liveUpdates}
            serverMeta={serverMeta}
          />
        )}

        {/* Keeps its place in the tree on every route, so views and streams never remount. */}
        <main
          className={`main-pane${
            chatSection ? ` chat-workspace is-${chatSection}` : ""
          }`}
        >
          <ShellWorkspaceContext.Provider value={shellWorkspaceValue}>
            {chatSection ? <ChatWorkspaceHeader section={chatSection} /> : null}
            <GlobalChatStreamContext.Provider value={globalChatStreamValue}>
              <GlobalCommsStreamContext.Provider value={globalCommsStreamValue}>
                <Outlet />
              </GlobalCommsStreamContext.Provider>
            </GlobalChatStreamContext.Provider>
          </ShellWorkspaceContext.Provider>
        </main>

        <AiDrawer
          open={aiOpen && !chatSection}
          onClose={() => setAiOpen(false)}
          serverMeta={serverMeta}
          dashboard={dashboard}
          workspaceContext={{
            route: pathname,
            ticket_id:
              typeof locationSearch?.ticket === "string"
                ? locationSearch.ticket
                : undefined,
            project_id:
              typeof locationSearch?.projectId === "string"
                ? locationSearch.projectId
                : undefined,
            product_id:
              typeof locationSearch?.productId === "string"
                ? locationSearch.productId
                : undefined,
          }}
        />
      </div>

      <QuickAddModal
        open={quickAddOpen}
        onClose={() => setQuickAddOpen(false)}
        orgId={dashboard?.org_id}
        products={dashboard?.products ?? []}
        projects={dashboard?.active_projects ?? []}
        agents={dashboard?.agents ?? []}
      />
    </div>
  );
}
