import type { ReactNode } from "react";
import type { CommsRoomSummary } from "../../types";
import type { RoomSelection } from "./useRoomSelection";

/** The closed rooms, folded away at the bottom of the list until opened or searched. */
export function ClosedRoomsFooter({
  selection,
  closedRooms,
  hasActiveSearch,
  renderRoomRow,
}: {
  selection: RoomSelection;
  closedRooms: CommsRoomSummary[];
  hasActiveSearch: boolean;
  renderRoomRow: (room: CommsRoomSummary) => ReactNode;
}) {
  const {
    closedFooterListId,
    closedFooterOpen,
    setClosedFooterOpen,
    closedSearchDismissed,
    setClosedSearchDismissed,
    handleBucketChange,
  } = selection;
  const isClosedDrawerOpen =
    closedFooterOpen || (hasActiveSearch && !closedSearchDismissed);

  return (
    <div
      className={`chat-hub-snoozed-footer chat-hub-archived-footer${
        isClosedDrawerOpen ? " is-open" : ""
      }${hasActiveSearch ? " is-search-active" : ""}`}
      aria-label="Closed rooms"
    >
      <div className="chat-hub-snoozed-head">
        <button
          type="button"
          className="chat-hub-snoozed-toggle"
          aria-expanded={isClosedDrawerOpen}
          aria-controls={closedFooterListId}
          onClick={() => {
            if (hasActiveSearch) {
              if (isClosedDrawerOpen) {
                setClosedFooterOpen(false);
                setClosedSearchDismissed(true);
              } else {
                setClosedSearchDismissed(false);
              }
            } else {
              setClosedFooterOpen((open) => !open);
            }
          }}
        >
          <span className="chat-hub-snoozed-toggle-left">
            <svg
              className={`chat-hub-snoozed-chevron${
                isClosedDrawerOpen ? " is-open" : ""
              }`}
              width="12"
              height="12"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M6 4.25 10.25 8 6 11.75"
                stroke="currentColor"
                strokeWidth="1.5"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
            <span>Closed</span>
            <span className="chat-hub-snoozed-count">
              {closedRooms.length}
            </span>
          </span>
        </button>
        <button
          type="button"
          className="chat-hub-focus-btn"
          aria-label="Focus Closed rooms"
          onClick={() => handleBucketChange("closed")}
        >
          Focus
        </button>
      </div>
      {isClosedDrawerOpen ? (
        <div
          id={closedFooterListId}
          className="chat-hub-snoozed-list"
        >
          {closedRooms.map(renderRoomRow)}
        </div>
      ) : null}
    </div>
  );
}
