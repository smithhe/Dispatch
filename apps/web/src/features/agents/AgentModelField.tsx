import { LOCAL_HOST_ID } from "../../lib/agentModelsQuery";
import {
  parseModelCatalog,
  pickDefaultVariantForBase,
  resolveSelectedModel,
} from "../../lib/modelOptions";
import type { OwnerAgentDetail } from "../../types";
import { AgentModelCapabilityFields } from "./AgentModelCapabilityFields";
import type { AgentSettingsValues } from "./agentSettings";
import type { AgentSettingsEditor } from "./useAgentSettingsEditor";

export function AgentModelField({
  agent,
  opened,
  editor,
  pendingRuntimeChange,
}: {
  agent: OwnerAgentDetail;
  opened: AgentSettingsValues;
  editor: AgentSettingsEditor;
  pendingRuntimeChange: boolean;
}) {
  const { agentModelsQuery, editHostId, editModel, setEditModel } = editor;
  const liveModels = agentModelsQuery.data?.models ?? [];
  const modelCatalog = parseModelCatalog(liveModels);
  const persistedModel = opened.model.trim();
  const trimmedCurrent = editModel.trim();
  const selectedEntry = trimmedCurrent
    ? resolveSelectedModel(modelCatalog, trimmedCurrent)
    : null;
  const selectedBase = selectedEntry?.base ?? null;
  const selectedVariant = selectedEntry?.variant ?? null;
  const hasPersistedSynthetic =
    persistedModel.length > 0 &&
    !resolveSelectedModel(modelCatalog, persistedModel);
  const hasDraftSynthetic =
    trimmedCurrent.length > 0 &&
    trimmedCurrent !== persistedModel &&
    !resolveSelectedModel(modelCatalog, trimmedCurrent);
  const hasSyntheticCurrent =
    hasPersistedSynthetic || hasDraftSynthetic;
  const syntheticValueFor = (rawId: string) =>
    modelCatalog.byBaseId.has(rawId)
      ? `__synthetic__:${rawId}`
      : rawId;
  const modelSelectValue = selectedBase
    ? selectedBase.baseId
    : trimmedCurrent
      ? syntheticValueFor(trimmedCurrent)
      : "";
  const draftHostId = editHostId.trim() || LOCAL_HOST_ID;
  const pendingHostChange =
    !agent.active_execution &&
    !pendingRuntimeChange &&
    draftHostId !== opened.hostId &&
    draftHostId !== (agent.host_id ?? LOCAL_HOST_ID);
  const allowlistActive = Boolean(
    agentModelsQuery.data?.allowlist_active,
  );
  const modelStatus = agentModelsQuery.data?.status;
  const blockedStatus =
    persistedModel.length === 0 &&
    liveModels.length === 0 &&
    !hasSyntheticCurrent &&
    (modelStatus === "auth_required" ||
      modelStatus === "host_offline" ||
      modelStatus === "binary_missing" ||
      modelStatus === "error")
      ? modelStatus
      : null;
  const blockedPlaceholder =
    blockedStatus === "auth_required"
      ? "Sign in to load available models…"
      : blockedStatus === "host_offline"
        ? "Host offline — reconnect to load models…"
        : blockedStatus === "binary_missing"
          ? "Harness CLI not found on host…"
          : blockedStatus === "error"
            ? "Unable to load models — click Refresh…"
            : null;
  const targetHostLabel =
    agentModelsQuery.data?.host_name ??
    agent.host_name ??
    "Local Host";
  const modelPickerDisabled =
    pendingRuntimeChange ||
    Boolean(blockedStatus) ||
    (agentModelsQuery.isLoading &&
      !agentModelsQuery.data &&
      !trimmedCurrent &&
      persistedModel.length === 0);
  return (
    <>
      <div
        style={{
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          gap: "8px",
        }}
      >
        <label htmlFor={`model-${agent.id}`}>Model</label>
        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={
            agentModelsQuery.isFetching || pendingRuntimeChange
          }
          onClick={() => void agentModelsQuery.refetch()}
        >
          {agentModelsQuery.isFetching
            ? "Refreshing…"
            : "Refresh"}
        </button>
      </div>
      <select
        id={`model-${agent.id}`}
        className="field-select inbox-field-control"
        value={modelSelectValue}
        onChange={(e) => {
          const nextVal = e.target.value;
          if (!nextVal) {
            setEditModel("");
            return;
          }
          if (nextVal.startsWith("__synthetic__:")) {
            setEditModel(nextVal.slice("__synthetic__:".length));
            return;
          }
          const targetBase = modelCatalog.byBaseId.get(nextVal);
          if (targetBase) {
            if (selectedBase?.baseId === targetBase.baseId) {
              return;
            }
            setEditModel(pickDefaultVariantForBase(targetBase).id);
            return;
          }
          setEditModel(nextVal);
        }}
        disabled={modelPickerDisabled}
      >
        {blockedPlaceholder ? (
          <option value="">{blockedPlaceholder}</option>
        ) : allowlistActive ? (
          !trimmedCurrent ? (
            <option value="" disabled>
              Select an allowed model…
            </option>
          ) : null
        ) : (
          <option value="">Default (harness default)</option>
        )}
        {hasPersistedSynthetic ? (
          <option value={syntheticValueFor(persistedModel)}>
            {persistedModel} (Current)
          </option>
        ) : null}
        {hasDraftSynthetic ? (
          <option value={syntheticValueFor(trimmedCurrent)}>
            {editModel} (Current)
          </option>
        ) : null}
        {modelCatalog.baseModels.map((base) => (
          <option key={base.baseId} value={base.baseId}>
            {base.displayName}
            {base.isDefault ? " (default)" : ""}
          </option>
        ))}
      </select>

      <AgentModelCapabilityFields
        agentId={agent.id}
        selectedBase={selectedBase}
        selectedVariant={selectedVariant}
        modelPickerDisabled={modelPickerDisabled}
        setEditModel={setEditModel}
      />

      {pendingRuntimeChange ? (
        <span className="chat-hub-field-hint">
          Save Harness changes first to discover models for the
          new harness.
        </span>
      ) : agentModelsQuery.isLoading ? (
        <span className="chat-hub-field-hint">
          Loading models from {targetHostLabel}…
        </span>
      ) : agentModelsQuery.isError ? (
        <span className="chat-hub-field-hint">
          Unable to load live models from {targetHostLabel}. Click
          Refresh to retry.
        </span>
      ) : agentModelsQuery.data?.status === "auth_required" ? (
        <span className="chat-hub-field-hint">
          Sign in to this agent&apos;s harness above to load
          available models.
        </span>
      ) : agentModelsQuery.data?.status === "host_offline" ? (
        <span className="chat-hub-field-hint">
          Host {targetHostLabel} is offline. Reconnect
          dispatch-host to load live models.
        </span>
      ) : agentModelsQuery.data?.status === "binary_missing" ? (
        <span className="chat-hub-field-hint">
          Install the harness CLI on {targetHostLabel} to discover
          available models.
        </span>
      ) : agentModelsQuery.data?.status === "error" ? (
        <span className="chat-hub-field-hint">
          {agentModelsQuery.data.error ??
            `Unable to discover models on ${targetHostLabel}.`}
        </span>
      ) : agentModelsQuery.data?.allowlist_active ? (
        <span className="chat-hub-field-hint">
          Filtered by organization model policy (
          {liveModels.length} allowed).
        </span>
      ) : null}
      {pendingHostChange ? (
        <span className="chat-hub-field-hint">
          Listed models reflect {targetHostLabel} until you save
          the host change.
        </span>
      ) : null}
    </>
  );
}
