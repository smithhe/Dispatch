import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRuntimeLabel } from "../lib/format";
import { ALL_RUNTIMES, type RuntimeKind } from "../types";

function policyError(error: unknown) {
  if (error instanceof ApiError) {
    return error.status === 401
      ? "Sign in again to manage model policy."
      : error.message;
  }
  return "Could not reach the server. Check your connection and try again.";
}

function RuntimePolicy({
  orgId,
  queryOrgId,
  runtime,
  saved,
}: {
  orgId: string;
  queryOrgId?: string;
  runtime: RuntimeKind;
  saved: string[];
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [draft, setDraft] = useState<string[] | null>(null);
  const [input, setInput] = useState("");
  const models = draft ?? saved;
  const additions = input.split(/[,\s]+/).filter(Boolean);
  const next = [...new Set([...models, ...additions])];
  const label =
    runtime === "cursor_cloud" ? "Cursor" : formatRuntimeLabel(runtime);

  const update = useMutation({
    mutationFn: (allowed_models: string[]) =>
      api.updateModelPolicy(
        { runtime_kind: runtime, allowed_models },
        { orgId },
      ),
    onSuccess: async (policy) => {
      queryClient.setQueryData(["model-policy", queryOrgId], policy);
      if (policy.org_id !== queryOrgId) {
        queryClient.setQueryData(["model-policy", policy.org_id], policy);
      }
      setDraft(null);
      setInput("");
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ["model-policy"] }),
        queryClient.invalidateQueries({ queryKey: ["agent-models"] }),
      ]);
    },
  });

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
      {models.length > 0 && (
        <div className="provider-cap-chips">
          {models.map((id) => (
            <button
              type="button"
              className="provider-cap-chip is-supported policy-chip"
              key={id}
              disabled={update.isPending}
              aria-label={`Remove ${id}`}
              onClick={() => {
                update.reset();
                setDraft(models.filter((model) => model !== id));
              }}
            >
              {id} <span aria-hidden="true">×</span>
            </button>
          ))}
        </div>
      )}
      <form
        className="provider-card-actions"
        onSubmit={(event) => {
          event.preventDefault();
          if (!additions.length || update.isPending) return;
          setDraft(next);
          setInput("");
          update.reset();
        }}
      >
        <input
          className="field-input inbox-field-control policy-input"
          aria-label={`${label} model IDs`}
          placeholder="Model IDs separated by commas or spaces"
          value={input}
          disabled={update.isPending}
          onChange={(event) => {
            setInput(event.target.value);
            update.reset();
          }}
        />
        <button
          className="inbox-btn"
          disabled={!additions.length || update.isPending}
        >
          Add
        </button>
      </form>
      {saved.length > 0 && next.length === 0 && (
        <span className="pref-toggle-hint">
          Saving an empty list allows all models.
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

export function ModelPolicyPanel({ orgId }: { orgId?: string }) {
  const api = useWorkspaceApi();
  const query = useQuery({
    queryKey: ["model-policy", orgId],
    queryFn: ({ signal }) => api.getModelPolicy(orgId, signal),
    retry: false,
  });

  return (
    <div className="settings-stack" role="tabpanel" aria-label="Models">
      <div>
        <h2 className="settings-card-title">Model Policy</h2>
        <p className="pref-toggle-hint">
          Restrict which models agents (and spawned sub-agents) can select per
          harness across all hosts. Leave a harness unrestricted to allow any
          model reported by that host.
        </p>
      </div>
      {query.isPending && <p role="status">Loading model policy…</p>}
      {query.isError && (
        <div className="offline-banner" role="alert">
          {policyError(query.error)}
          <button className="inbox-btn" onClick={() => void query.refetch()}>
            Retry
          </button>
        </div>
      )}
      {query.data &&
        ALL_RUNTIMES.map((runtime) => (
          <RuntimePolicy
            key={runtime}
            orgId={query.data.org_id}
            queryOrgId={orgId}
            runtime={runtime}
            saved={
              query.data.policies.find((item) => item.runtime_kind === runtime)
                ?.allowed_models ?? []
            }
          />
        ))}
    </div>
  );
}
