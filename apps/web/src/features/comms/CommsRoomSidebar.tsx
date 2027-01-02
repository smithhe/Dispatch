import type { UseQueryResult } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { ActionIcon } from "../../components/ActionIcon";
import { StaleDataBanner } from "../../components/ErrorBanner";
import type { CommsRoomListResponse, CommsRoomSummary } from "../../types";
import { ClosedRoomsFooter } from "./ClosedRoomsFooter";
import { CommsRoomRow } from "./CommsRoomRow";
import type { CommsRoomList } from "./useCommsRoomList";
import type { LiveRoomState } from "./useLiveRoomState";
import type { RoomSelection } from "./useRoomSelection";

/** Left rail: searches, filters, and lists the rooms. */
export function CommsRoomSidebar({
  selection,
  roomsQuery,
  roomList,
  live,
  endedTurnIds,
  canCreateRoom,
  onNewRoom,
}: {
  selection: RoomSelection;
  roomsQuery: UseQueryResult<CommsRoomListResponse>;
  roomList: CommsRoomList;
  live: LiveRoomState;
  endedTurnIds: ReadonlySet<string>;
  canCreateRoom: boolean;
  onNewRoom: () => void;
}) {
  const {
    setClosedSearchDismissed,
    bucket,
    searchQuery,
    setSearchQuery,
    handleSelectRoom,
    handleBucketChange,
  } = selection;
  const {
    hasActiveSearch,
    needsInputRooms,
    activeRooms,
    closedRooms,
    visibleMainRooms,
    effectiveRoomId,
  } = roomList;

  function renderRoomRow(room: CommsRoomSummary) {
    return (
      <CommsRoomRow
        key={room.id}
        room={room}
        effectiveRoomId={effectiveRoomId}
        endedTurnIds={endedTurnIds}
        terminalTurnIdsByRoom={live.terminalTurnIdsByRoom}
        liveTurnEventsByRoom={live.liveTurnEventsByRoom}
        hasActiveSearch={hasActiveSearch}
        searchQuery={searchQuery}
        onSelectRoom={handleSelectRoom}
      />
    );
  }

  return (
    <aside className="chat-hub-sidebar" aria-label="Agent rooms">
      <div className="chat-hub-toolbar-wrap">
        <div className="chat-hub-toolbar">
          <input
            type="search"
            className="field-input inbox-field-control chat-hub-search-input"
            aria-label="Search rooms"
            placeholder="Search rooms..."
            value={searchQuery}
            onChange={(e) => {
              setSearchQuery(e.target.value);
              setClosedSearchDismissed(false);
            }}
          />
          <button
            type="button"
            className="header-action is-primary"
            aria-label="New Room"
            title="New Room"
            disabled={!canCreateRoom}
            onClick={onNewRoom}
          >
            <ActionIcon name="plus" />
            <span>New Room</span>
          </button>
        </div>
      </div>

      <div className="chat-hub-list" aria-label="Agent rooms list">
        <StaleDataBanner
          query={roomsQuery}
          message="Unable to refresh rooms"
        />
        {roomsQuery.isLoading ? (
          <div className="agent-chat-rail-empty">Loading rooms...</div>
        ) : roomsQuery.isError && !roomsQuery.data ? (
          <div className="agent-chat-rail-empty" role="alert">
            {roomsQuery.error instanceof ApiError
              ? roomsQuery.error.message
              : "Unable to load Agent Rooms."}
          </div>
        ) : bucket === "all" ? (
          needsInputRooms.length === 0 && activeRooms.length === 0 ? (
            <div className="agent-chat-rail-empty">
              {closedRooms.length > 0
                ? "No open rooms. Expand Closed below to view past rooms."
                : hasActiveSearch
                  ? "No rooms match this search."
                  : "No agent rooms yet. Click + New Room to start one."}
            </div>
          ) : (
            <>
              {needsInputRooms.length > 0 ? (
                <section
                  className="chat-hub-group"
                  aria-label="Needs Input / Paused"
                >
                  <div className="chat-hub-group-head">
                    <h2 className="chat-hub-group-label">
                      <span>Needs Input / Paused</span>
                      <span className="chat-hub-group-count">
                        {needsInputRooms.length}
                      </span>
                    </h2>
                    <button
                      type="button"
                      className="chat-hub-focus-btn"
                      aria-label="Focus Needs Input / Paused rooms"
                      onClick={() => handleBucketChange("needs_input")}
                    >
                      Focus
                    </button>
                  </div>
                  {needsInputRooms.map(renderRoomRow)}
                </section>
              ) : null}

              {activeRooms.length > 0 ? (
                <section className="chat-hub-group" aria-label="Active">
                  <div className="chat-hub-group-head">
                    <h2 className="chat-hub-group-label">
                      <span>Active</span>
                      <span className="chat-hub-group-count">
                        {activeRooms.length}
                      </span>
                    </h2>
                    <button
                      type="button"
                      className="chat-hub-focus-btn"
                      aria-label="Focus Active rooms"
                      onClick={() => handleBucketChange("active")}
                    >
                      Focus
                    </button>
                  </div>
                  {activeRooms.map(renderRoomRow)}
                </section>
              ) : null}
            </>
          )
        ) : (
          <section
            className="chat-hub-group"
            aria-label={
              bucket === "needs_input"
                ? "Needs Input / Paused"
                : bucket === "active"
                  ? "Active"
                  : "Closed"
            }
          >
            <div className="chat-hub-group-head is-focused">
              <h2 className="chat-hub-group-label">
                <span>
                  {bucket === "needs_input"
                    ? "Needs Input / Paused"
                    : bucket === "active"
                      ? "Active"
                      : "Closed"}
                </span>
                <span className="chat-hub-group-count">
                  {visibleMainRooms.length}
                </span>
              </h2>
              <button
                type="button"
                className="chat-hub-focus-btn is-active"
                aria-label="Show all rooms"
                onClick={() => handleBucketChange("all")}
              >
                Show all
              </button>
            </div>
            {visibleMainRooms.length === 0 ? (
              <div className="agent-chat-rail-empty">
                No rooms match this filter.
              </div>
            ) : (
              visibleMainRooms.map(renderRoomRow)
            )}
          </section>
        )}
      </div>

      {/* Collapsible Closed footer at bottom */}
      {bucket !== "closed" && closedRooms.length > 0 ? (
        <ClosedRoomsFooter
          selection={selection}
          closedRooms={closedRooms}
          hasActiveSearch={hasActiveSearch}
          renderRoomRow={renderRoomRow}
        />
      ) : null}
    </aside>
  );
}
