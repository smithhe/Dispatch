import { formatGuardrailDuration } from "../../lib/meta";
import type { OwnerSettingsResponse } from "../../types";

export function SystemStatusGrid({ data }: { data: OwnerSettingsResponse }) {
  return (
    <div className="settings-status-grid">
      {/* OIDC & Auth status card */}
      <section
        className="settings-card"
        aria-label="OIDC and Auth Status"
      >
        <div className="settings-card-head">
          <h2 className="settings-card-title">OIDC &amp; Auth Status</h2>
          <span
            className={
              data.oidc.configured
                ? "pill pill-done"
                : "pill pill-blocked"
            }
          >
            {data.oidc.configured ? "Configured" : "Not Configured"}
          </span>
        </div>
        <dl className="roster-props">
          <div className="roster-prop-row">
            <dt>Issuer</dt>
            <dd
              className={`roster-prop-status ${data.oidc.issuer_configured ? "is-active" : "is-disabled"}`}
            >
              <span className="roster-prop-dot" aria-hidden="true" />
              {data.oidc.issuer_configured ? "Configured" : "Unset"}
            </dd>
          </div>
          <div className="roster-prop-row">
            <dt>Desktop Redirect</dt>
            <dd
              className={`roster-prop-status ${data.oidc.desktop_redirect_configured ? "is-active" : "is-disabled"}`}
            >
              <span className="roster-prop-dot" aria-hidden="true" />
              {data.oidc.desktop_redirect_configured
                ? "Configured"
                : "Unset"}
            </dd>
          </div>
          <div className="roster-prop-row">
            <dt>Allowed Origins</dt>
            <dd
              className="roster-spec-mono"
              title={data.oidc.allowed_web_origins.join(", ")}
            >
              {data.oidc.allowed_web_origins.join(", ") || "None"}
            </dd>
          </div>
        </dl>
      </section>

      {/* Guardrail defaults summary */}
      <section className="settings-card" aria-label="Guardrail Defaults">
        <div className="settings-card-head">
          <h2 className="settings-card-title">Guardrail Defaults</h2>
          <span className="roster-runtime-tag">
            Store: {data.guardrail_defaults.object_store_backend}
          </span>
        </div>
        <dl className="roster-props">
          <div className="roster-prop-row">
            <dt>Execution</dt>
            <dd>
              {formatGuardrailDuration(
                data.guardrail_defaults.execution_guardrails
                  .stall_timeout_secs,
              )}{" "}
              /{" "}
              {formatGuardrailDuration(
                data.guardrail_defaults.execution_guardrails
                  .soft_checkpoint_secs,
              )}{" "}
              /{" "}
              {formatGuardrailDuration(
                data.guardrail_defaults.execution_guardrails
                  .hard_ceiling_secs,
              )}
            </dd>
          </div>
          <div className="roster-prop-row">
            <dt>Project</dt>
            <dd>
              {formatGuardrailDuration(
                data.guardrail_defaults.project_guardrails.max_active_secs,
              )}{" "}
              · {data.guardrail_defaults.project_guardrails.max_attempts}{" "}
              attempts ·{" "}
              {data.guardrail_defaults.project_guardrails.max_review_rounds}{" "}
              reviews
            </dd>
          </div>
          <div className="roster-prop-row">
            <dt>Log Retention</dt>
            <dd>{data.guardrail_defaults.log_retention_days} days</dd>
          </div>
        </dl>
      </section>

      {/* Central Writing Pipeline status */}
      <section
        className="settings-card"
        aria-label="Central Writing Pipeline"
      >
        <div className="settings-card-head">
          <h2 className="settings-card-title">
            Central Writing Pipeline
          </h2>
          <span
            className={
              data.writing_pipeline.configured
                ? "pill pill-done"
                : data.writing_pipeline.enabled
                  ? "pill pill-blocked"
                  : "pill"
            }
          >
            {data.writing_pipeline.configured
              ? "Active"
              : data.writing_pipeline.enabled
                ? "Fail-Open Fallback"
                : "Disabled"}
          </span>
        </div>
        <dl className="roster-props">
          <div className="roster-prop-row">
            <dt>Stages</dt>
            <dd
              className={
                data.writing_pipeline.stages.length === 0
                  ? "is-muted"
                  : ""
              }
            >
              {data.writing_pipeline.stages.length > 0
                ? data.writing_pipeline.stages.join(" → ")
                : "None configured"}
            </dd>
          </div>
          <div className="roster-prop-row">
            <dt>Fallback Tag</dt>
            <dd className="roster-spec-mono">
              {data.writing_pipeline.fallback_tag}
            </dd>
          </div>
        </dl>
        {data.writing_pipeline.degraded_reason ? (
          <div className="form-error">
            {data.writing_pipeline.degraded_reason}
          </div>
        ) : null}
      </section>
    </div>
  );
}
