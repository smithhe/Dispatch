import { type FormEvent, useEffect, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatProjectLabel, formatRuntimeLabel } from "../lib/format";
import type {
  DashboardGoalSummary,
  OwnerAgentSummary,
  OwnerProjectSummary,
  TicketKind,
  TicketStage,
} from "../types";

export interface QuickAddModalProps {
  open: boolean;
  onClose: () => void;
  orgId?: string;
  projects: OwnerProjectSummary[];
  goals: DashboardGoalSummary[];
  agents: OwnerAgentSummary[];
}

export function QuickAddModal({
  open,
  onClose,
  orgId,
  projects,
  goals,
  agents,
}: QuickAddModalProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const navigate = useNavigate();

  const [title, setTitle] = useState("");
  const [description, setDescription] = useState("");
  const [projectId, setProjectId] = useState("");
  const [goalId, setGoalId] = useState("");
  const [kind, setKind] = useState<TicketKind>("code");
  const [stage, setStage] = useState<TicketStage>("backlog");
  const [assignedAgentId, setAssignedAgentId] = useState("");
  const [errorMessage, setErrorMessage] = useState<string | null>(null);
  const openRef = useRef(open);
  const openSessionRef = useRef(0);
  openRef.current = open;

  useEffect(() => {
    openSessionRef.current += 1;
    setErrorMessage(null);
  }, [open]);

  useEffect(() => {
    if (!open) {
      return;
    }
    const defaultProject = projects[0]?.project_id ?? "";
    const resolvedProject = projectId || defaultProject;
    if (resolvedProject && resolvedProject !== projectId) {
      setProjectId(resolvedProject);
    }
    const matchingGoals = goals.filter((g) => g.project_id === resolvedProject);
    if (
      matchingGoals.length > 0 &&
      !matchingGoals.some((g) => g.id === goalId)
    ) {
      setGoalId(matchingGoals[0]?.id ?? "");
    }
  }, [open, projects, goals, projectId, goalId]);

  useEffect(() => {
    if (!open) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape") {
        event.preventDefault();
        onClose();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, onClose]);

  const createMutation = useMutation({
    mutationFn: (vars: { session: number }) => {
      void vars.session;
      return api.createTicket({
        org_id: orgId || undefined,
        project_id: projectId.trim(),
        goal_id: goalId.trim(),
        title: title.trim(),
        description: description.trim() || undefined,
        kind,
        stage,
        assigned_agent_id: assignedAgentId || undefined,
      });
    },
    onSuccess: (created, vars) => {
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      if (!openRef.current || openSessionRef.current !== vars.session) {
        return;
      }
      setTitle("");
      setDescription("");
      setAssignedAgentId("");
      setErrorMessage(null);
      onClose();
      void navigate({ to: "/board", search: { ticket: created.id } });
    },
    onError: (err, vars) => {
      if (!openRef.current || openSessionRef.current !== vars.session) {
        return;
      }
      setErrorMessage(
        err instanceof ApiError
          ? err.message
          : "Unable to create ticket. Verify server connection and inputs.",
      );
    },
  });

  if (!open) {
    return null;
  }

  const goalsForProject = projectId
    ? goals.filter((g) => g.project_id === projectId)
    : goals;

  function handleSubmit(event: FormEvent) {
    event.preventDefault();
    if (!title.trim()) {
      setErrorMessage("Title is required.");
      return;
    }
    if (!projectId.trim() || !goalId.trim()) {
      setErrorMessage("Product and Project are required.");
      return;
    }
    setErrorMessage(null);
    createMutation.mutate({ session: openSessionRef.current });
  }

  return (
    <div
      className="modal-backdrop"
      role="presentation"
      onClick={(event) => {
        if (event.target === event.currentTarget) {
          onClose();
        }
      }}
    >
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="quick-add-title"
      >
        <div className="modal-head">
          <h2 id="quick-add-title" className="modal-title">
            Quick Add Ticket
          </h2>
          <button type="button" className="btn btn-sm" onClick={onClose}>
            Close
          </button>
        </div>

        <form onSubmit={handleSubmit}>
          <div className="modal-body">
            {errorMessage ? (
              <div className="form-error" role="alert">
                {errorMessage}
              </div>
            ) : null}

            <div className="form-field">
              <label htmlFor="qa-title">Title</label>
              <input
                id="qa-title"
                className="field-input"
                type="text"
                value={title}
                onChange={(e) => setTitle(e.target.value)}
                placeholder="Implement bounded retry backoff for webhook sync"
                autoFocus
                required
              />
            </div>

            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor="qa-project">Product</label>
                {projects.length > 0 ? (
                  <select
                    id="qa-project"
                    className="field-select"
                    value={projectId}
                    onChange={(e) => {
                      const nextProject = e.target.value;
                      setProjectId(nextProject);
                      const firstGoal = goals.find(
                        (g) => g.project_id === nextProject,
                      );
                      setGoalId(firstGoal?.id ?? "");
                    }}
                  >
                    {projects.map((p) => (
                      <option key={p.project_id} value={p.project_id}>
                        {formatProjectLabel(p.project_id)}
                      </option>
                    ))}
                  </select>
                ) : (
                  <input
                    id="qa-project"
                    className="field-input"
                    type="text"
                    value={projectId}
                    onChange={(e) => setProjectId(e.target.value)}
                    placeholder="proj_core"
                    required
                  />
                )}
              </div>

              <div className="form-field">
                <label htmlFor="qa-goal">Project</label>
                {goalsForProject.length > 0 ? (
                  <select
                    id="qa-goal"
                    className="field-select"
                    value={goalId}
                    onChange={(e) => setGoalId(e.target.value)}
                  >
                    {goalsForProject.map((g) => (
                      <option key={g.id} value={g.id}>
                        {g.title}
                      </option>
                    ))}
                  </select>
                ) : (
                  <input
                    id="qa-goal"
                    className="field-input"
                    type="text"
                    value={goalId}
                    onChange={(e) => setGoalId(e.target.value)}
                    placeholder="goal_1"
                    required
                  />
                )}
              </div>
            </div>

            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor="qa-stage">Initial Stage</label>
                <select
                  id="qa-stage"
                  className="field-select"
                  value={stage}
                  onChange={(e) => setStage(e.target.value as TicketStage)}
                >
                  <option value="backlog">Backlog</option>
                  <option value="ready">Ready</option>
                </select>
              </div>

              <div className="form-field">
                <label htmlFor="qa-kind">Kind</label>
                <select
                  id="qa-kind"
                  className="field-select"
                  value={kind}
                  onChange={(e) => setKind(e.target.value as TicketKind)}
                >
                  <option value="code">Code (requires PR + verification)</option>
                  <option value="non_code">Non-Code (verification only)</option>
                </select>
              </div>
            </div>

            <div className="form-field">
              <label htmlFor="qa-agent">Assignee (Optional)</label>
              <select
                id="qa-agent"
                className="field-select"
                value={assignedAgentId}
                onChange={(e) => setAssignedAgentId(e.target.value)}
              >
                <option value="">Unassigned</option>
                {agents.map((agent) => (
                  <option key={agent.id} value={agent.id}>
                    {agent.name} · {formatRuntimeLabel(agent.runtime)}
                  </option>
                ))}
              </select>
            </div>

            <div className="form-field">
              <label htmlFor="qa-desc">Description</label>
              <textarea
                id="qa-desc"
                className="field-textarea"
                value={description}
                onChange={(e) => setDescription(e.target.value)}
                placeholder="Acceptance criteria, target repository, verification notes..."
              />
            </div>
          </div>

          <div className="modal-footer">
            <button type="button" className="btn" onClick={onClose}>
              Cancel
            </button>
            <button
              type="submit"
              className="btn btn-primary"
              disabled={createMutation.isPending}
            >
              {createMutation.isPending ? "Creating..." : "Create Ticket"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
