import type { RuntimePolicyEditor } from "./useRuntimePolicy";

export function PolicyModelList({ editor }: { editor: RuntimePolicyEditor }) {
  const {
    label,
    search,
    setSearch,
    models,
    setDraft,
    selectedSet,
    catalogQuery,
    discoveredModels,
    extraSelectedIds,
    filteredDiscovered,
    update,
    toggleItem,
  } = editor;

  return (
    <>
      <div className="policy-toolbar">
        <input
          type="search"
          className="field-input inbox-field-control policy-search"
          aria-label={`Filter ${label} models`}
          placeholder={`Filter ${discoveredModels.length} ${label} models…`}
          value={search}
          disabled={update.isPending}
          onChange={(event) => setSearch(event.target.value)}
        />
        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={update.isPending}
          onClick={() => {
            update.reset();
            setDraft([
              ...new Set([
                ...extraSelectedIds,
                ...discoveredModels.flatMap((m) => m.policyIds),
              ]),
            ]);
          }}
        >
          Select All
        </button>
        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={update.isPending || models.length === 0}
          onClick={() => {
            update.reset();
            setDraft([]);
          }}
        >
          Clear
        </button>
        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={catalogQuery.isFetching || update.isPending}
          onClick={() => void catalogQuery.refetch()}
        >
          {catalogQuery.isFetching ? "Refreshing…" : "Refresh"}
        </button>
      </div>
      <div
        className="policy-model-list"
        role="group"
        aria-label={`Allowed ${label} models`}
      >
        {filteredDiscovered.length > 0 ? (
          filteredDiscovered.map((item) => {
            const selectedCount = item.policyIds.filter((id) =>
              selectedSet.has(id),
            ).length;
            const checked = selectedCount === item.policyIds.length;
            const partial =
              selectedCount > 0 && selectedCount < item.policyIds.length;
            return (
              <label
                key={item.key}
                className={`policy-model-item${checked || partial ? " is-selected" : ""}`}
              >
                <input
                  type="checkbox"
                  checked={checked}
                  ref={(el) => {
                    if (el) el.indeterminate = partial;
                  }}
                  disabled={update.isPending}
                  onChange={() => toggleItem(item)}
                />
                <span className="policy-model-item-text">
                  <span className="policy-model-item-name">
                    {item.displayName}
                    {item.isDefault ? " (default)" : ""}
                  </span>
                  {item.subtitle ? (
                    <span className="policy-model-item-id">
                      {item.subtitle}
                    </span>
                  ) : null}
                </span>
              </label>
            );
          })
        ) : (
          <span className="pref-toggle-hint">
            No models match &ldquo;{search}&rdquo;.
          </span>
        )}
      </div>
    </>
  );
}
