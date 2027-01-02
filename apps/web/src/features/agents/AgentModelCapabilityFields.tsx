import {
  resolveVariantForCapabilityChange,
  type BaseModelGroup,
  type ParsedModelVariant,
} from "../../lib/modelOptions";

export function AgentModelCapabilityFields({
  agentId,
  selectedBase,
  selectedVariant,
  modelPickerDisabled,
  setEditModel,
}: {
  agentId: string;
  selectedBase: BaseModelGroup | null;
  selectedVariant: ParsedModelVariant | null;
  modelPickerDisabled: boolean;
  setEditModel: (model: string) => void;
}) {
  const supportsEffort = Boolean(
    selectedBase &&
      selectedVariant &&
      selectedBase.effortOptions.length > 0,
  );
  const supportsContext = Boolean(
    selectedBase &&
      selectedVariant &&
      selectedBase.contextOptions.length > 0,
  );
  const supportsFast = Boolean(
    selectedBase &&
      selectedVariant &&
      selectedBase.fastOptions.length > 0,
  );
  const extraDimensions =
    selectedBase && selectedVariant
      ? selectedBase.extraDimensions
      : [];
  return (
    <div
      className="model-capabilities-grid"
      aria-label="Model capabilities"
    >
      <div className="model-capability-field">
        <label htmlFor={`model-effort-${agentId}`}>
          Effort Level
        </label>
        <select
          id={`model-effort-${agentId}`}
          className="field-select inbox-field-control"
          value={
            supportsEffort
              ? (selectedVariant!.effort ?? "")
              : ""
          }
          disabled={modelPickerDisabled || !supportsEffort}
          onChange={(e) => {
            if (!selectedBase || !selectedVariant) return;
            const resolved = resolveVariantForCapabilityChange(
              selectedBase,
              selectedVariant,
              { kind: "effort", value: e.target.value },
            );
            setEditModel(resolved.id);
          }}
        >
          {supportsEffort ? (
            selectedBase!.effortOptions.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))
          ) : (
            <option value="">Not supported</option>
          )}
        </select>
      </div>

      <div className="model-capability-field">
        <label htmlFor={`model-context-${agentId}`}>
          Context Window
        </label>
        <select
          id={`model-context-${agentId}`}
          className="field-select inbox-field-control"
          value={
            supportsContext
              ? (selectedVariant!.context ?? "")
              : ""
          }
          disabled={modelPickerDisabled || !supportsContext}
          onChange={(e) => {
            if (!selectedBase || !selectedVariant) return;
            const resolved = resolveVariantForCapabilityChange(
              selectedBase,
              selectedVariant,
              { kind: "context", value: e.target.value },
            );
            setEditModel(resolved.id);
          }}
        >
          {supportsContext ? (
            selectedBase!.contextOptions.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))
          ) : (
            <option value="">Default</option>
          )}
        </select>
      </div>

      <div className="model-capability-field">
        <label htmlFor={`model-fast-${agentId}`}>
          Fast Mode
        </label>
        <select
          id={`model-fast-${agentId}`}
          className="field-select inbox-field-control"
          value={
            supportsFast
              ? String(Boolean(selectedVariant!.fast))
              : ""
          }
          disabled={modelPickerDisabled || !supportsFast}
          onChange={(e) => {
            if (!selectedBase || !selectedVariant) return;
            const resolved = resolveVariantForCapabilityChange(
              selectedBase,
              selectedVariant,
              {
                kind: "fast",
                value: e.target.value as "true" | "false",
              },
            );
            setEditModel(resolved.id);
          }}
        >
          {supportsFast ? (
            selectedBase!.fastOptions.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))
          ) : (
            <option value="">Not supported</option>
          )}
        </select>
      </div>

      {extraDimensions.map((dim) => (
        <div
          key={dim.key}
          className="model-capability-field"
        >
          <label htmlFor={`model-extra-${dim.key}-${agentId}`}>
            {dim.label}
          </label>
          <select
            id={`model-extra-${dim.key}-${agentId}`}
            className="field-select inbox-field-control"
            value={selectedVariant!.extras[dim.key] ?? ""}
            disabled={modelPickerDisabled}
            onChange={(e) => {
              if (!selectedBase || !selectedVariant) return;
              const resolved =
                resolveVariantForCapabilityChange(
                  selectedBase,
                  selectedVariant,
                  {
                    kind: "extra",
                    key: dim.key,
                    value: e.target.value,
                  },
                );
              setEditModel(resolved.id);
            }}
          >
            {dim.options.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </div>
      ))}
    </div>
  );
}
