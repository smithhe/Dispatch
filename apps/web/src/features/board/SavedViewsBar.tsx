import type { BoardSavedViewsState } from "./useBoardSavedViews";

export function SavedViewsBar({
  savedViewsState,
  hasActiveFilters,
  onClearFilters,
}: {
  savedViewsState: BoardSavedViewsState;
  hasActiveFilters: boolean;
  onClearFilters: () => void;
}) {
  const {
    savedViews,
    effectiveActiveViewId,
    savingViewOpen,
    setSavingViewOpen,
    newViewName,
    setNewViewName,
    isSavingView,
    handleApplySavedView,
    handleSaveViewSubmit,
    deleteView,
  } = savedViewsState;

  return (
    <div className="saved-views-row">
      <span className="saved-views-label">Views</span>
      <button
        type="button"
        className={`saved-view-pill${effectiveActiveViewId === null && !hasActiveFilters ? " active" : ""}`}
        onClick={onClearFilters}
      >
        All Org Tickets
      </button>

      {savedViews.map((view) => (
        <span
          key={view.id}
          className={`saved-view-pill${effectiveActiveViewId === view.id ? " active" : ""}`}
        >
          <button
            type="button"
            className="saved-view-btn"
            onClick={() => handleApplySavedView(view)}
          >
            {view.name}
          </button>
          <button
            type="button"
            className="saved-view-del"
            aria-label={`Delete saved view ${view.name}`}
            onClick={() => deleteView(view.id)}
          >
            ×
          </button>
        </span>
      ))}

      {savingViewOpen ? (
        <form
          className="status-row"
          onSubmit={handleSaveViewSubmit}
          style={{ gap: "4px" }}
        >
          <input
            type="text"
            className="field-input"
            style={{ height: "24px", width: "160px" }}
            placeholder="View name..."
            aria-label="Saved view name"
            value={newViewName}
            onChange={(e) => setNewViewName(e.target.value)}
            autoFocus
          />
          <button
            type="submit"
            className="btn btn-sm btn-primary"
            disabled={isSavingView || !newViewName.trim()}
          >
            Save
          </button>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => setSavingViewOpen(false)}
          >
            Cancel
          </button>
        </form>
      ) : (
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          onClick={() => setSavingViewOpen(true)}
        >
          + Save View
        </button>
      )}
    </div>
  );
}
