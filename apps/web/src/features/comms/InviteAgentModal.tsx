import { ModalLayer } from "../../components/ModalLayer";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import { mentionNameKey } from "../../lib/mentions";
import type { OwnerAgentDetail } from "../../types";
import type { InviteAgentState, useInviteAgentMutation } from "./useInviteAgent";

/** + Invite Agent Modal */
export function InviteAgentModal({
  roomId,
  inviteState,
  inviteMutation,
  invitableAgents,
  sharedAgentNames,
}: {
  roomId: string;
  inviteState: InviteAgentState;
  inviteMutation: ReturnType<typeof useInviteAgentMutation>;
  invitableAgents: readonly OwnerAgentDetail[];
  /** Names more than one agent goes by, so their ids are shown as well. */
  sharedAgentNames: ReadonlySet<string>;
}) {
  const { setInviteOpen, inviteAgentId, setInviteAgentId, inviteError } =
    inviteState;
  return (
    <ModalLayer
      labelledBy="invite-comms-participant-title"
      onDismiss={() => setInviteOpen(false)}
    >
      <form
        className="modal-dialog"
        onSubmit={(e) => {
          e.preventDefault();
          if (!inviteAgentId || inviteMutation.isPending) return;
          inviteMutation.mutate({
            roomId,
            agentId: inviteAgentId,
          });
        }}
      >
        <div className="modal-head">
          <h2
            id="invite-comms-participant-title"
            className="modal-title"
          >
            Invite Agent to Room
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={() => setInviteOpen(false)}
          >
            Close
          </button>
        </div>
        <div className="modal-body">
          <div className="form-field">
            <label htmlFor="comms-invite-select">Active Agent</label>
            <select
              id="comms-invite-select"
              className="field-select inbox-field-control"
              value={inviteAgentId}
              onChange={(e) => setInviteAgentId(e.target.value)}
            >
              {invitableAgents.map((a) => (
                <option key={a.id} value={a.id}>
                  {a.name} — {formatAgentRoleLabel(a.role)} ({a.team_name})
                  {sharedAgentNames.has(mentionNameKey(a.name))
                    ? ` · ${a.id}`
                    : ""}
                </option>
              ))}
            </select>
          </div>
          {inviteError ? (
            <div className="form-error" role="alert">
              {inviteError}
            </div>
          ) : null}
        </div>
        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn"
            onClick={() => setInviteOpen(false)}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary"
            disabled={!inviteAgentId || inviteMutation.isPending}
          >
            {inviteMutation.isPending ? "Inviting…" : "Invite Agent"}
          </button>
        </div>
      </form>
    </ModalLayer>
  );
}
