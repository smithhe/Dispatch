import type { FormEvent } from "react";
import {
  formatAgentAuthStatusLabel,
  formatProviderStatusLabel,
} from "../../../lib/agentAuth";
import { formatAutonomyModeLabel } from "../../../lib/chatRuntime";
import { formatRuntimeLabel } from "../../../lib/format";
import type {
  ChatAutonomyMode,
  OwnerAgentDetail,
  RuntimeProviderItem,
} from "../../../types";
import { formatAgentOptionLabel } from "./chatPanelModel";

export interface ChatNewSessionFormProps {
  headingId: string;
  isScopeArchived: boolean;
  listFilterAgentId?: string;
  panelCanAttachWorktree: boolean;
  scopedAgents: OwnerAgentDetail[];
  selectableAgentsCount: number;
  selectedNewAgent: OwnerAgentDetail | null;
  selectedAgentIsEligible: boolean;
  allowedStepDownOptions: ReadonlyArray<{
    value: ChatAutonomyMode;
    label: string;
  }>;
  providersByRuntime: Map<string, RuntimeProviderItem>;
  newAgentId: string;
  newTitle: string;
  newRepo: string;
  newBaseRef: string;
  newAutonomyOverride: ChatAutonomyMode | "";
  newPinned: boolean;
  createError: string | null;
  isCreatePending: boolean;
  onAgentChange: (agentId: string) => void;
  onTitleChange: (title: string) => void;
  onRepoChange: (repo: string) => void;
  onBaseRefChange: (baseRef: string) => void;
  onAutonomyOverrideChange: (mode: ChatAutonomyMode | "") => void;
  onPinnedChange: (pinned: boolean) => void;
  onCancel: () => void;
  onSubmit: (event: FormEvent) => void;
  onNavigateHosts?: () => void;
  onNavigateAgentSettings?: (agentId: string) => void;
  onNavigateProviders?: () => void;
}

export function ChatNewSessionForm({
  headingId,
  isScopeArchived,
  listFilterAgentId,
  panelCanAttachWorktree,
  scopedAgents,
  selectableAgentsCount,
  selectedNewAgent,
  selectedAgentIsEligible,
  allowedStepDownOptions,
  providersByRuntime,
  newAgentId,
  newTitle,
  newRepo,
  newBaseRef,
  newAutonomyOverride,
  newPinned,
  createError,
  isCreatePending,
  onAgentChange,
  onTitleChange,
  onRepoChange,
  onBaseRefChange,
  onAutonomyOverrideChange,
  onPinnedChange,
  onCancel,
  onSubmit,
  onNavigateHosts,
  onNavigateAgentSettings,
  onNavigateProviders,
}: ChatNewSessionFormProps) {
  return (
    <form
      className="agent-chat-new-form"
      onSubmit={onSubmit}
      aria-label="New agent chat session"
    >
      <div className="agent-chat-new-head">
        <h3 className="agent-chat-new-title">Start a New Agent Chat</h3>
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          onClick={onCancel}
        >
          Cancel
        </button>
      </div>

      <div className="form-field">
        <label htmlFor={`${headingId}-agent-select`}>Agent</label>
        <select
          id={`${headingId}-agent-select`}
          className="field-select inbox-field-control"
          value={newAgentId}
          disabled={
            Boolean(listFilterAgentId) ||
            isScopeArchived ||
            selectableAgentsCount === 0
          }
          onChange={(e) => {
            onAgentChange(e.target.value);
          }}
        >
          {scopedAgents.length === 0 ? (
            <option value="">No agents available</option>
          ) : (
            scopedAgents.map((agent) => (
              <option
                key={agent.id}
                value={agent.id}
                disabled={agent.status === "disabled"}
              >
                {formatAgentOptionLabel(agent)}
              </option>
            ))
          )}
        </select>
      </div>

      {selectedNewAgent
        ? (() => {
            const hostOffline =
              selectedNewAgent.harness_auth_status === "host_offline" ||
              selectedNewAgent.host_status === "offline";
            if (hostOffline) {
              return (
                <div className="provider-readiness-callout" role="status">
                  <span>
                    Host{" "}
                    <strong>
                      {selectedNewAgent.host_name ??
                        selectedNewAgent.host_id ??
                        "Assigned host"}
                    </strong>{" "}
                    is offline.
                  </span>
                  {onNavigateHosts ? (
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={onNavigateHosts}
                    >
                      Settings → Hosts
                    </button>
                  ) : (
                    <a
                      href="/settings?tab=hosts"
                      className="roster-inline-link"
                    >
                      Settings → Hosts
                    </a>
                  )}
                </div>
              );
            }
            const agentAuth = selectedNewAgent.harness_auth_status;
            if (agentAuth && agentAuth !== "connected") {
              return (
                <div className="provider-readiness-callout" role="status">
                  <span>
                    <strong>{selectedNewAgent.name}</strong> (
                    {formatRuntimeLabel(selectedNewAgent.runtime)} on{" "}
                    {selectedNewAgent.host_name ??
                      selectedNewAgent.host_id ??
                      "Local Host"}
                    ) · {formatAgentAuthStatusLabel(agentAuth)}
                  </span>
                  {onNavigateAgentSettings ? (
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={() =>
                        onNavigateAgentSettings(selectedNewAgent.id)
                      }
                    >
                      Open Agent Settings
                    </button>
                  ) : (
                    <a
                      href={`/agents?configure=${encodeURIComponent(selectedNewAgent.id)}`}
                      className="roster-inline-link"
                    >
                      Open Agent Settings
                    </a>
                  )}
                </div>
              );
            }
            const prov =
              agentAuth === undefined
                ? providersByRuntime.get(selectedNewAgent.runtime)
                : undefined;
            if (!prov || prov.status === "connected") return null;
            return (
              <div className="provider-readiness-callout" role="status">
                <span>
                  <strong>{prov.display_name}</strong> is{" "}
                  {formatProviderStatusLabel(prov.status).toLowerCase()}.
                </span>
                {onNavigateAgentSettings ? (
                  <button
                    type="button"
                    className="roster-inline-link"
                    onClick={() =>
                      onNavigateAgentSettings(selectedNewAgent.id)
                    }
                  >
                    Open Agent Settings
                  </button>
                ) : onNavigateProviders ? (
                  <button
                    type="button"
                    className="roster-inline-link"
                    onClick={onNavigateProviders}
                  >
                    Agent Settings
                  </button>
                ) : (
                  <a
                    href={`/agents?configure=${encodeURIComponent(selectedNewAgent.id)}`}
                    className="roster-inline-link"
                  >
                    Open Agent Settings
                  </a>
                )}
              </div>
            );
          })()
        : null}

      <div className="form-field">
        <label htmlFor={`${headingId}-chat-title`}>Title (optional)</label>
        <input
          id={`${headingId}-chat-title`}
          className="field-input inbox-field-control"
          value={newTitle}
          maxLength={160}
          disabled={isScopeArchived}
          onChange={(e) => onTitleChange(e.target.value)}
          placeholder="Auto-generated from agent and scope if omitted"
        />
      </div>

      {panelCanAttachWorktree ? (
        <div className="form-row-2">
          <div className="form-field">
            <label htmlFor={`${headingId}-chat-repo`}>
              Repository worktree (optional)
            </label>
            <input
              id={`${headingId}-chat-repo`}
              className="field-input inbox-field-control mono-ref"
              value={newRepo}
              disabled={isScopeArchived}
              onChange={(e) => onRepoChange(e.target.value)}
              placeholder="owner/repository"
            />
          </div>
          <div className="form-field">
            <label htmlFor={`${headingId}-chat-base-ref`}>
              Base branch (optional)
            </label>
            <input
              id={`${headingId}-chat-base-ref`}
              className="field-input inbox-field-control mono-ref"
              value={newBaseRef}
              disabled={isScopeArchived || newRepo.trim().length === 0}
              onChange={(e) => onBaseRefChange(e.target.value)}
              placeholder="main"
            />
          </div>
        </div>
      ) : (
        <p className="chat-hub-field-hint">
          Isolated Git worktrees require a Product, Project, or Ticket scope.
        </p>
      )}

      {selectedNewAgent ? (
        <div className="form-field">
          <label htmlFor={`${headingId}-chat-autonomy`}>
            Session Autonomy Override (step-down only)
          </label>
          <select
            id={`${headingId}-chat-autonomy`}
            className="field-select inbox-field-control"
            value={newAutonomyOverride}
            disabled={isScopeArchived}
            onChange={(e) =>
              onAutonomyOverrideChange(e.target.value as ChatAutonomyMode | "")
            }
          >
            <option value="">
              Inherit agent default (
              {formatAutonomyModeLabel(selectedNewAgent.chat_autonomy_mode)})
            </option>
            {allowedStepDownOptions.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </div>
      ) : null}

      <label className="agent-chat-pin-check">
        <input
          type="checkbox"
          checked={newPinned}
          disabled={isScopeArchived}
          onChange={(e) => onPinnedChange(e.target.checked)}
        />
        <span>Pin this chat to the top of the list</span>
      </label>

      {createError ? (
        <div className="form-error" role="alert">
          {createError}
        </div>
      ) : null}

      <div className="agent-chat-new-actions">
        <button
          type="submit"
          className="inbox-btn inbox-btn-primary roster-btn-sm"
          disabled={
            isScopeArchived || !selectedAgentIsEligible || isCreatePending
          }
        >
          {isCreatePending ? "Starting..." : "Start Chat"}
        </button>
      </div>
    </form>
  );
}
