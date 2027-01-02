import { ModalLayer } from "../../../components/ModalLayer";
import {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
  formatProviderStatusLabel,
  providerStatusPillClass,
} from "../../../lib/agentAuth";
import { formatAutonomyModeLabel } from "../../../lib/chatRuntime";
import { formatRuntimeLabel } from "../../../lib/format";
import { formatAgentRoleLabel } from "../../../lib/formatRole";
import type {
  ChatAutonomyMode,
  ChatScopeKind,
  OwnerAgentDetail,
  OwnerProductDetail,
  OwnerProjectDetail,
  OwnerTicketSummary,
  RuntimeKind,
  RuntimeProviderItem,
} from "../../../types";
import type { NewChatModalState } from "./useNewChatModal";

function NewChatAgentStatusRow({
  agent,
  provider,
  onNavigateHosts,
  onNavigateAgentSettings,
}: {
  agent: OwnerAgentDetail;
  provider: RuntimeProviderItem | undefined;
  onNavigateHosts: () => void;
  onNavigateAgentSettings: (agentId: string) => void;
}) {
  const hostOffline =
    agent.harness_auth_status === "host_offline" ||
    agent.host_status === "offline";
  const authStatus = agent.harness_auth_status;

  if (hostOffline) {
    return (
      <div className="chat-hub-provider-row">
        <span className="chat-hub-provider-label">
          Host: {agent.host_name ?? agent.host_id ?? "Remote Host"}
        </span>
        <span className="pill pill-stopped">Host Offline</span>
        <button
          type="button"
          className="roster-inline-link"
          onClick={onNavigateHosts}
        >
          Open Settings → Hosts
        </button>
      </div>
    );
  }

  if (authStatus !== undefined) {
    return (
      <div className="chat-hub-provider-row">
        <span className="chat-hub-provider-label">
          {formatRuntimeLabel(agent.runtime)} on{" "}
          {agent.host_name ?? "Local Host"}
        </span>
        <span className={agentAuthStatusPillClass(authStatus)}>
          {formatAgentAuthStatusLabel(authStatus)}
        </span>
        {authStatus !== "connected" ? (
          <button
            type="button"
            className="roster-inline-link"
            onClick={() => onNavigateAgentSettings(agent.id)}
          >
            Open Agent Settings
          </button>
        ) : null}
      </div>
    );
  }

  if (!provider) return null;

  return (
    <div className="chat-hub-provider-row">
      <span className="chat-hub-provider-label">
        Harness: {provider.display_name}
      </span>
      <span className={providerStatusPillClass(provider.status)}>
        {formatProviderStatusLabel(provider.status)}
      </span>
      {provider.status !== "connected" ? (
        <button
          type="button"
          className="roster-inline-link"
          onClick={() => onNavigateAgentSettings(agent.id)}
        >
          Open Agent Settings
        </button>
      ) : null}
    </div>
  );
}

export interface NewChatModalProps {
  modal: NewChatModalState;
  selectableAgents: readonly OwnerAgentDetail[];
  providersByRuntime: ReadonlyMap<RuntimeKind, RuntimeProviderItem>;
  products: readonly OwnerProductDetail[];
  projects: readonly OwnerProjectDetail[];
  tickets: readonly OwnerTicketSummary[];
  onNavigateHosts: () => void;
  onNavigateAgentSettings: (agentId: string) => void;
}

export function NewChatModal({
  modal,
  selectableAgents,
  providersByRuntime,
  products,
  projects,
  tickets,
  onNavigateHosts,
  onNavigateAgentSettings,
}: NewChatModalProps) {
  return (
    <ModalLayer
      labelledBy="hub-new-chat-title"
      onDismiss={modal.closeNewChatModal}
    >
      <form className="modal-dialog" onSubmit={modal.handleCreateChatSubmit}>
        <div className="modal-head">
          <h2 id="hub-new-chat-title" className="modal-title">
            New Agent Chat Thread
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={modal.closeNewChatModal}
          >
            Close
          </button>
        </div>

        <div className="modal-body">
          <div className="form-field">
            <label htmlFor="hub-new-agent">Agent</label>
            <select
              ref={modal.modalAgentSelectRef}
              id="hub-new-agent"
              className="field-select inbox-field-control"
              value={modal.newAgentId}
              onChange={(e) => {
                modal.setNewAgentId(e.target.value);
                modal.setNewAutonomyOverride("");
              }}
            >
              {selectableAgents.length === 0 ? (
                <option value="">No active agents available</option>
              ) : (
                selectableAgents.map((agent) => {
                  const authStatus = agent.harness_auth_status;
                  const prov =
                    authStatus === undefined
                      ? providersByRuntime.get(agent.runtime)
                      : undefined;
                  const statusText = authStatus
                    ? ` · ${formatAgentAuthStatusLabel(authStatus)}`
                    : prov
                      ? ` · ${formatProviderStatusLabel(prov.status)}`
                      : "";
                  return (
                    <option key={agent.id} value={agent.id}>
                      {agent.name} · {formatAgentRoleLabel(agent.role)} (
                      {formatRuntimeLabel(agent.runtime)} ·{" "}
                      {agent.host_name ?? "Local Host"}
                      {statusText})
                    </option>
                  );
                })
              )}
            </select>
          </div>

          {modal.selectedModalAgent ? (
            <NewChatAgentStatusRow
              agent={modal.selectedModalAgent}
              provider={modal.selectedModalProvider}
              onNavigateHosts={() => {
                modal.dismissNewChatModal();
                onNavigateHosts();
              }}
              onNavigateAgentSettings={(agentId) => {
                modal.dismissNewChatModal();
                onNavigateAgentSettings(agentId);
              }}
            />
          ) : null}

          <div className="form-row-2">
            <div className="form-field">
              <label htmlFor="hub-new-scope">Scope</label>
              <select
                id="hub-new-scope"
                className="field-select inbox-field-control"
                value={modal.newScopeKind}
                onChange={(e) => {
                  const nextScope = e.target.value as ChatScopeKind;
                  modal.setNewScopeKind(nextScope);
                  if (nextScope === "workspace") {
                    modal.setNewAttachWorktree(false);
                    modal.setNewRepo("");
                    modal.setNewBaseRef("");
                  }
                }}
              >
                <option value="workspace">Workspace</option>
                <option value="product">Product</option>
                <option value="project">Project</option>
                <option value="ticket">Ticket</option>
              </select>
            </div>

            {modal.newScopeKind === "product" ? (
              <div className="form-field">
                <label htmlFor="hub-new-product">Product</label>
                <select
                  id="hub-new-product"
                  className="field-select inbox-field-control"
                  value={modal.newProductId}
                  onChange={(e) => modal.setNewProductId(e.target.value)}
                >
                  <option value="">Select Product...</option>
                  {products.map((p) => (
                    <option key={p.product_id} value={p.product_id}>
                      {p.name}
                    </option>
                  ))}
                </select>
              </div>
            ) : modal.newScopeKind === "project" ? (
              <div className="form-field">
                <label htmlFor="hub-new-project">Project</label>
                <select
                  id="hub-new-project"
                  className="field-select inbox-field-control"
                  value={modal.newProjectId}
                  onChange={(e) => modal.setNewProjectId(e.target.value)}
                >
                  <option value="">Select Project...</option>
                  {projects.map((p) => (
                    <option key={p.id} value={p.id}>
                      {p.title}
                    </option>
                  ))}
                </select>
              </div>
            ) : modal.newScopeKind === "ticket" ? (
              <div className="form-field">
                <label htmlFor="hub-new-ticket">Ticket</label>
                <select
                  id="hub-new-ticket"
                  className="field-select inbox-field-control"
                  value={modal.newTicketId}
                  onChange={(e) => modal.setNewTicketId(e.target.value)}
                >
                  <option value="">Select Ticket...</option>
                  {tickets.map((t) => (
                    <option key={t.id} value={t.id}>
                      {t.title}
                    </option>
                  ))}
                </select>
              </div>
            ) : null}
          </div>

          <div className="form-field">
            <label htmlFor="hub-new-title">Title (optional)</label>
            <input
              id="hub-new-title"
              className="field-input inbox-field-control"
              value={modal.newTitle}
              maxLength={160}
              onChange={(e) => modal.setNewTitle(e.target.value)}
              placeholder="Auto-generated if omitted"
            />
          </div>

          <label className="agent-chat-pin-check">
            <input
              type="checkbox"
              checked={
                modal.newScopeKind !== "workspace" && modal.newAttachWorktree
              }
              disabled={modal.newScopeKind === "workspace"}
              onChange={(e) => modal.setNewAttachWorktree(e.target.checked)}
            />
            <span>Attach isolated Git worktree &amp; per-turn checkpoints</span>
          </label>
          {modal.newScopeKind === "workspace" ? (
            <span className="chat-hub-field-hint">
              Select a Product, Project, or Ticket scope to attach an isolated
              Git worktree.
            </span>
          ) : null}

          {modal.newScopeKind !== "workspace" && modal.newAttachWorktree ? (
            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor="hub-new-repo">Repository</label>
                <input
                  id="hub-new-repo"
                  className="field-input inbox-field-control mono-ref"
                  list="hub-repo-suggestions"
                  value={modal.newRepo}
                  onChange={(e) => modal.setNewRepo(e.target.value)}
                  placeholder="owner/repository"
                />
                {modal.selectedModalProduct &&
                modal.selectedModalProduct.allowed_repositories.length > 0 ? (
                  <datalist id="hub-repo-suggestions">
                    {modal.selectedModalProduct.allowed_repositories.map(
                      (r) => (
                        <option key={r} value={r} />
                      ),
                    )}
                  </datalist>
                ) : null}
              </div>
              <div className="form-field">
                <label htmlFor="hub-new-base-ref">Base Branch (optional)</label>
                <input
                  id="hub-new-base-ref"
                  className="field-input inbox-field-control mono-ref"
                  value={modal.newBaseRef}
                  onChange={(e) => modal.setNewBaseRef(e.target.value)}
                  placeholder="main"
                />
              </div>
            </div>
          ) : null}

          {modal.selectedModalAgent ? (
            <div className="form-field">
              <label htmlFor="hub-new-autonomy">
                Session Autonomy Step-Down (optional)
              </label>
              <select
                id="hub-new-autonomy"
                className="field-select inbox-field-control"
                value={modal.newAutonomyOverride}
                onChange={(e) =>
                  modal.setNewAutonomyOverride(
                    e.target.value as ChatAutonomyMode | "",
                  )
                }
              >
                <option value="">
                  Inherit agent ceiling (
                  {formatAutonomyModeLabel(
                    modal.selectedModalAgent.chat_autonomy_mode,
                  )}
                  )
                </option>
                {modal.modalAllowedAutonomyOptions.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
              <span className="chat-hub-field-hint">
                Sessions can narrow autonomy below the hired agent ceiling,
                never escalate above it, Product safety policies, or
                Review-vs-Trust settings.
              </span>
            </div>
          ) : null}

          <label className="agent-chat-pin-check">
            <input
              type="checkbox"
              checked={modal.newPinned}
              onChange={(e) => modal.setNewPinned(e.target.checked)}
            />
            <span>Pin this thread</span>
          </label>

          {modal.newChatError ? (
            <div className="form-error" role="alert">
              {modal.newChatError}
            </div>
          ) : null}
        </div>

        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn"
            onClick={modal.closeNewChatModal}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary"
            disabled={modal.isCreating || !modal.newAgentId}
          >
            {modal.isCreating ? "Creating..." : "Start Chat"}
          </button>
        </div>
      </form>
    </ModalLayer>
  );
}
