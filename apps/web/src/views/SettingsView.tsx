import { useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { ModelPolicyPanel } from "../components/ModelPolicyPanel";
import { HostsPanel } from "../components/HostsPanel";
import { LinearMappingsCard } from "../features/settings/LinearMappingsCard";
import { SettingsTabs, type SettingsTab } from "../features/settings/SettingsTabs";
import { SystemStatusGrid } from "../features/settings/SystemStatusGrid";
import { WorkspacePreferencesCard } from "../features/settings/WorkspacePreferencesCard";
import { useWorkspacePreferences } from "../lib/preferences";

export type { SettingsTab };

export function SettingsView({ initialTab }: { initialTab?: SettingsTab }) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const [prefs, updatePrefs] = useWorkspacePreferences();
  const [activeTab, setActiveTab] = useState<SettingsTab>(
    initialTab ?? "general",
  );
  const [newRoleDraft, setNewRoleDraft] = useState("");
  const [roleError, setRoleError] = useState<string | null>(null);

  useEffect(() => {
    setActiveTab(initialTab ?? "general");
  }, [initialTab]);

  function selectTab(tab: SettingsTab) {
    setActiveTab(tab);
    void navigate({
      to: "/settings",
      search: { tab },
      replace: true,
    });
  }

  const settingsQuery = useQuery({
    queryKey: ["settings"],
    queryFn: ({ signal }) => api.getSettings(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const hostsSummaryQuery = useQuery({
    queryKey: ["hosts"],
    queryFn: ({ signal }) => api.listHosts(undefined, signal),
    staleTime: 10_000,
    retry: false,
  });

  const onlineHostsCount =
    hostsSummaryQuery.data?.hosts.filter((h) => h.connection_status === "online")
      .length ?? 0;
  const totalHostsCount = hostsSummaryQuery.data?.hosts.length ?? 0;

  const data = settingsQuery.data;

  return (
    <div className="settings-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Settings</h1>
            {data?.org_name ? (
              <span className="agents-count-meta">{data.org_name}</span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className={`dash-action-icon${settingsQuery.isFetching || hostsSummaryQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh workspace settings"
            onClick={() => {
              void settingsQuery.refetch();
              void hostsSummaryQuery.refetch();
              if (activeTab === "models") {
                void queryClient.invalidateQueries({
                  queryKey: ["model-policy"],
                });
              }
            }}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
        </div>
      </header>

      <SettingsTabs
        activeTab={activeTab}
        selectTab={selectTab}
        onlineHostsCount={onlineHostsCount}
        totalHostsCount={totalHostsCount}
        data={data}
      />

      {settingsQuery.isError && data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh workspace settings from dispatch-server. Showing
            last loaded data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void settingsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {activeTab === "hosts" ? (
        <HostsPanel />
      ) : activeTab === "models" ? (
        settingsQuery.isPending ? (
          <p role="status">Loading settings…</p>
        ) : (
          <ModelPolicyPanel key={data?.org_id} orgId={data?.org_id} />
        )
      ) : activeTab === "general" ? (
        <div className="settings-stack" role="tabpanel" aria-label="General">
          <WorkspacePreferencesCard
            prefs={prefs}
            updatePrefs={updatePrefs}
            newRoleDraft={newRoleDraft}
            setNewRoleDraft={setNewRoleDraft}
            roleError={roleError}
            setRoleError={setRoleError}
          />
        </div>
      ) : settingsQuery.isLoading && !data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading workspace settings...</p>
        </section>
      ) : settingsQuery.isError && !data ? (
        <div className="offline-banner" role="status">
          <span>
            {settingsQuery.error instanceof ApiError &&
            settingsQuery.error.status === 401
              ? "Owner sign-in is required to view workspace settings."
              : "Unable to load settings from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void settingsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : data && activeTab === "linear" ? (
        <div
          className="settings-stack"
          role="tabpanel"
          aria-label="Linear Sync"
        >
          <LinearMappingsCard data={data} />
        </div>
      ) : data && activeTab === "system" ? (
        <div
          className="settings-stack"
          role="tabpanel"
          aria-label="System & Auth"
        >
          <SystemStatusGrid data={data} />
        </div>
      ) : null}
    </div>
  );
}
