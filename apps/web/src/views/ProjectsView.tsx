import { useEffect, useMemo, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { HaltProjectModal } from "../features/projects/HaltProjectModal";
import { NewProjectModal } from "../features/projects/NewProjectModal";
import { ProjectCard } from "../features/projects/ProjectCard";
import { useHaltProjectModal } from "../features/projects/useHaltProjectModal";
import { useNewProjectModal } from "../features/projects/useNewProjectModal";
import { resolveProductName } from "../lib/format";
import type { OwnerProjectDetail } from "../types";

export function ProjectsView({
  initialProductId,
}: {
  initialProductId?: string;
} = {}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const projectsQuery = useQuery({
    queryKey: ["projects", initialProductId ?? ""],
    queryFn: ({ signal }) =>
      api.listProjects(
        initialProductId ? { product_id: initialProductId } : undefined,
        signal,
      ),
    staleTime: 15_000,
    retry: false,
  });

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const [resumeError, setResumeError] = useState<string | null>(null);
  const [statusBanner, setStatusBanner] = useState<string | null>(null);

  const products = useMemo(
    () => productsQuery.data?.products ?? [],
    [productsQuery.data?.products],
  );

  const newProjectModal = useNewProjectModal({
    products,
    initialProductId,
    orgId: projectsQuery.data?.org_id,
    setStatusBanner,
  });
  const { newProjectOpen, openNewProjectModal, closeNewProjectModal } =
    newProjectModal;
  const haltModal = useHaltProjectModal({ setStatusBanner });
  const { stopTarget, openStopProjectModal, closeStopProjectModal } = haltModal;

  // Allow Escape key to dismiss whichever Projects modal is open.
  useEffect(() => {
    if (!newProjectOpen && !stopTarget) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      if (stopTarget) {
        closeStopProjectModal();
      } else if (newProjectOpen) {
        closeNewProjectModal();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [newProjectOpen, stopTarget]);

  const resumeProjectMutation = useMutation({
    mutationFn: (project: OwnerProjectDetail) => api.resumeProject(project.id),
    onMutate: () => {
      setResumeError(null);
    },
    onSuccess: (_res, project) => {
      setResumeError(null);
      setStatusBanner(
        `Resumed project "${project.title}" — new agent runs can start again.`,
      );
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err) => {
      setStatusBanner(null);
      setResumeError(
        err instanceof ApiError ? err.message : "Failed to resume project.",
      );
    },
  });

  const projects = projectsQuery.data?.projects ?? [];
  const activeCount = projects.filter(
    (g) => g.status === "active" && !g.stopped,
  ).length;

  return (
    <div className="proj-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Projects</h1>
            {projectsQuery.data ? (
              <span className="agents-count-meta">
                {projects.length} {projects.length === 1 ? "project" : "projects"}
                {activeCount > 0 ? ` · ${activeCount} active` : ""}
              </span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewProjectModal}
          >
            + New Project
          </button>

          <button
            type="button"
            className={`dash-action-icon${projectsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh projects"
            onClick={() => void projectsQuery.refetch()}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
        </div>
      </header>

      {projectsQuery.isError && projectsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh projects from dispatch-server. Showing last loaded
            data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void projectsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {statusBanner ? (
        <div className="success-banner" role="status">
          <span>{statusBanner}</span>
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss notification"
            onClick={() => setStatusBanner(null)}
          >
            ×
          </button>
        </div>
      ) : null}

      {initialProductId ? (
        <div className="proj-filter-chip-bar" role="status">
          <span>
            Filtered to product:{" "}
            <strong>
              {resolveProductName(
                initialProductId,
                products.find((p) => p.product_id === initialProductId)?.name,
              )}
            </strong>
          </span>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={() => void navigate({ to: "/projects", search: {} })}
          >
            Show all products
          </button>
        </div>
      ) : null}

      {resumeError ? (
        <div className="error-banner" role="alert">
          <span>{resumeError}</span>
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss error"
            onClick={() => setResumeError(null)}
          >
            ×
          </button>
        </div>
      ) : null}

      {projectsQuery.isLoading && !projectsQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">
            Loading projects and scope policies...
          </p>
        </section>
      ) : projectsQuery.isError && !projectsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {projectsQuery.error instanceof ApiError &&
            projectsQuery.error.status === 401
              ? "Owner sign-in is required to view Projects."
              : "Unable to load projects from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void projectsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : projects.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Projects Created Yet</h2>
          <p className="inbox-empty-sub">
            Create a project to track active time, attempt budgets, and scope
            policies for related tickets.
          </p>
        </section>
      ) : (
        <div className="proj-grid">
          {projects.map((project) => (
            <ProjectCard
              key={project.id}
              project={project}
              isResuming={resumeProjectMutation.isPending}
              onViewTickets={(target) =>
                void navigate({
                  to: "/board",
                  search: { projectId: target.id },
                })
              }
              onResume={(target) => resumeProjectMutation.mutate(target)}
              onHalt={openStopProjectModal}
            />
          ))}
        </div>
      )}

      {/* + New Project Modal */}
      {newProjectOpen ? <NewProjectModal form={newProjectModal} /> : null}

      {/* Halt Project Confirmation Modal */}
      {stopTarget ? (
        <HaltProjectModal form={haltModal} stopTarget={stopTarget} />
      ) : null}
    </div>
  );
}
