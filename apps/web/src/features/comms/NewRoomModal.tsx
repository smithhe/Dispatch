import {
  messageLengthAria,
  MessageLengthNotice,
} from "../../components/ErrorBanner";
import { ModalLayer } from "../../components/ModalLayer";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import { mentionNameKey } from "../../lib/mentions";
import type { OwnerAgentDetail } from "../../types";
import type { NewRoomModalState } from "./useNewRoomModal";

/** + New Room Modal */
export function NewRoomModal({
  newRoom,
  activeOrgAgents,
  sharedAgentNames,
}: {
  newRoom: NewRoomModalState;
  activeOrgAgents: readonly OwnerAgentDetail[];
  /** Names more than one agent goes by, so their ids are shown as well. */
  sharedAgentNames: ReadonlySet<string>;
}) {
  const {
    setNewRoomOpen,
    newTitle,
    setNewTitle,
    newTopic,
    setNewTopic,
    newParticipantIds,
    newInitialMessage,
    setNewInitialMessage,
    newRoomError,
    newMentionProblem,
    newInitialMessageBytes,
    isNewInitialMessageTooLong,
    newRoomTeamCount,
    createRoomMutation,
    toggleNewParticipant,
    handleCreateRoomSubmit,
  } = newRoom;
  return (
    <ModalLayer
      labelledBy="new-comms-room-title"
      onDismiss={() => setNewRoomOpen(false)}
    >
      <form
        className="modal-dialog modal-dialog-wide"
        onSubmit={handleCreateRoomSubmit}
      >
        <div className="modal-head">
          <h2 id="new-comms-room-title" className="modal-title">
            New Agent Room
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={() => setNewRoomOpen(false)}
          >
            Close
          </button>
        </div>

        <div className="modal-body">
          <div className="form-field">
            <label htmlFor="comms-new-title">Room Title</label>
            <input
              id="comms-new-title"
              className="field-input inbox-field-control"
              placeholder="e.g. API Schema Rollout Sync"
              value={newTitle}
              onChange={(e) => setNewTitle(e.target.value)}
              required
            />
          </div>

          <div className="form-field">
            <label htmlFor="comms-new-topic">Topic / Goal (optional)</label>
            <input
              id="comms-new-topic"
              className="field-input inbox-field-control"
              placeholder="What should the agents align on?"
              value={newTopic}
              onChange={(e) => setNewTopic(e.target.value)}
            />
          </div>

          <div className="form-field">
            <div className="roster-label-row">
              <label>Participants ({newParticipantIds.length} selected)</label>
              {newParticipantIds.length > 0 ? (
                <span className="pill">
                  {newRoomTeamCount > 1 ? "Cross-Team" : "Intra-Team"}
                </span>
              ) : null}
            </div>
            <div
              className="comms-picker-grid"
              role="group"
              aria-label="Select room participants"
            >
              {activeOrgAgents.map((agent) => {
                const checked = newParticipantIds.includes(agent.id);
                return (
                  <label
                    key={agent.id}
                    className={`comms-picker-option${
                      checked ? " is-selected" : ""
                    }`}
                  >
                    <input
                      type="checkbox"
                      checked={checked}
                      onChange={() => toggleNewParticipant(agent.id)}
                    />
                    <span className="comms-picker-copy">
                      <span className="comms-picker-name">
                        {agent.name}
                      </span>
                      <span className="comms-picker-meta">
                        {formatAgentRoleLabel(agent.role)} ·{" "}
                        {agent.team_name}
                      </span>
                      {sharedAgentNames.has(mentionNameKey(agent.name)) ? (
                        <span className="comms-picker-id">{agent.id}</span>
                      ) : null}
                    </span>
                  </label>
                );
              })}
            </div>
          </div>

          <div className="form-field">
            <label htmlFor="comms-new-initial-msg">
              Opening Message (optional)
            </label>
            <textarea
              id="comms-new-initial-msg"
              className="field-input inbox-field-control"
              rows={2}
              placeholder="Kick off the discussion — @name mentions a participant"
              value={newInitialMessage}
              onChange={(e) => setNewInitialMessage(e.target.value)}
              {...messageLengthAria(
                newInitialMessageBytes,
                "comms-new-initial-msg-length",
              )}
            />
          </div>

          <MessageLengthNotice
            id="comms-new-initial-msg-length"
            bytes={newInitialMessageBytes}
          />

          {newMentionProblem ? (
            <div className="form-error" role="alert">
              {newMentionProblem}
            </div>
          ) : null}

          {newRoomError ? (
            <div className="form-error" role="alert">
              {newRoomError}
            </div>
          ) : null}
        </div>

        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn"
            onClick={() => setNewRoomOpen(false)}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary"
            disabled={
              createRoomMutation.isPending ||
              newMentionProblem !== null ||
              isNewInitialMessageTooLong
            }
          >
            {createRoomMutation.isPending ? "Creating…" : "Create Room"}
          </button>
        </div>
      </form>
    </ModalLayer>
  );
}
