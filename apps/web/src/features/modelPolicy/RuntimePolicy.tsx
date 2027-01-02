import { CustomModelRules } from "./CustomModelRules";
import { PolicyModelList } from "./PolicyModelList";
import { policyError } from "./policyHelpers";
import { useRuntimePolicy, type RuntimePolicyOptions } from "./useRuntimePolicy";

interface RuntimePolicyProps extends RuntimePolicyOptions {
  agentsLoading: boolean;
  agentsError: unknown;
}

export function RuntimePolicy(props: RuntimePolicyProps) {
  const { saved, sourceAgent, agentsLoading, agentsError } = props;
  const editor = useRuntimePolicy(props);
  const { label, catalogQuery, discoveredModels, draft, additions, next, update } =
    editor;
  const catalogStatus = catalogQuery.data?.status;
  const hasLiveCatalog = discoveredModels.length > 0;

  return (
    <section className="settings-card" aria-label={`${label} model policy`}>
      <div className="settings-card-head">
        <h3 className="settings-card-title">{label}</h3>
        <span className={saved.length ? "pill pill-running" : "pill"}>
          {saved.length
            ? `Restricted · ${saved.length} allowed`
            : "Unrestricted — all models allowed"}
        </span>
      </div>

      {hasLiveCatalog ? (
        <PolicyModelList editor={editor} />
      ) : agentsLoading || (sourceAgent && catalogQuery.isPending) ? (
        <p className="pref-toggle-hint" role="status">
          {sourceAgent
            ? `Discovering live ${label} models from ${sourceAgent.name}…`
            : `Loading ${label} agents…`}
        </p>
      ) : agentsError ? (
        <p className="form-error" role="alert">
          {policyError(agentsError)}
        </p>
      ) : (
        <div className="provider-card-actions">
          <span className="pref-toggle-hint">
            {!sourceAgent
              ? `Hire and authenticate a ${label} agent to load a selectable model list.`
              : catalogQuery.isError
                ? policyError(catalogQuery.error)
                : catalogStatus === "auth_required"
                  ? `Authenticate ${sourceAgent.name} in Agents to load the selectable ${label} model list.`
                  : catalogStatus === "host_offline"
                    ? `${sourceAgent.host_name ?? "Assigned host"} is offline — bring it online to load ${label} models.`
                    : (catalogQuery.data?.error ??
                      `No live ${label} models were returned yet.`)}
          </span>
          {sourceAgent ? (
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              disabled={catalogQuery.isFetching}
              onClick={() => void catalogQuery.refetch()}
            >
              {catalogQuery.isFetching ? "Refreshing…" : "Refresh"}
            </button>
          ) : null}
        </div>
      )}

      <CustomModelRules editor={editor} />

      {saved.length > 0 && next.length === 0 && (
        <span className="pref-toggle-hint">
          Saving an empty selection allows all models.
        </span>
      )}
      <div className="provider-card-actions">
        <button
          type="button"
          className="inbox-btn inbox-btn-primary"
          disabled={update.isPending || (!draft && !additions.length)}
          onClick={() => update.mutate(next)}
        >
          {update.isPending ? "Saving…" : "Save Policy"}
        </button>
        <button
          type="button"
          className="inbox-btn"
          disabled={update.isPending || (!saved.length && !next.length)}
          onClick={() => update.mutate([])}
        >
          Reset to Unrestricted
        </button>
        {update.isSuccess && <span role="status">Policy saved.</span>}
      </div>
      {update.isError && (
        <div className="form-error" role="alert">
          {policyError(update.error)}
        </div>
      )}
    </section>
  );
}
