import { summarizeAgentScope } from "../../lib/format";
import type { OwnerProjectDetail } from "../../types";
import { formatEnvLabel } from "./projectFormat";

export function ProjectScopePanel({ project }: { project: OwnerProjectDetail }) {
  return (
    <div className="proj-subcard">
      <div className="proj-subcard-head">
        <span className="proj-subcard-label">Scope</span>
        <span className="proj-subcard-meta">
          {project.scope.inherited_from_product
            ? "Inherited from Product"
            : "Custom"}
        </span>
      </div>
      <p className="proj-scope-summary">
        {summarizeAgentScope({
          repositories: project.scope.allowed_repositories,
          environments: project.scope.allowed_environments,
          actions: project.scope.allowed_actions,
        })}
      </p>
      <div className="proj-scope-chips">
        {project.scope.allowed_repositories.map((repo) => (
          <span
            key={repo}
            className="proj-chip proj-chip-mono"
            title="Allowed repository"
          >
            <svg
              width="11"
              height="11"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <circle
                cx="5"
                cy="3.5"
                r="1.5"
                stroke="currentColor"
                strokeWidth="1.3"
              />
              <circle
                cx="11"
                cy="5.5"
                r="1.5"
                stroke="currentColor"
                strokeWidth="1.3"
              />
              <circle
                cx="5"
                cy="12.5"
                r="1.5"
                stroke="currentColor"
                strokeWidth="1.3"
              />
              <path
                d="M5 5v6M11 7v1.5a2 2 0 0 1-2 2H5"
                stroke="currentColor"
                strokeWidth="1.3"
                strokeLinecap="round"
              />
            </svg>
            {repo}
          </span>
        ))}
        {project.scope.allowed_environments.map((env) => (
          <span
            key={env.name}
            className={`proj-chip${
              env.tier === "production"
                ? " proj-chip-prod"
                : " proj-chip-env"
            }`}
            title={`Target environment (${env.tier})`}
          >
            {formatEnvLabel(env.name, env.tier)}
          </span>
        ))}
        <span
          className="proj-chip"
          title={project.scope.allowed_actions.join(", ")}
        >
          {project.scope.allowed_actions.length}{" "}
          {project.scope.allowed_actions.length === 1
            ? "action"
            : "actions"}
        </span>
      </div>
    </div>
  );
}
