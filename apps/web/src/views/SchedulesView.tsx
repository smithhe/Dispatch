import { useState } from "react";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { NewRoutineModal } from "../features/schedules/NewRoutineModal";
import { RoutineCard } from "../features/schedules/RoutineCard";
import { SchedulesHeader } from "../features/schedules/SchedulesHeader";
import { useNewRoutineModal } from "../features/schedules/useNewRoutineModal";
import { useRoutineToggle } from "../features/schedules/useRoutineToggle";
import { useScheduleQueries } from "../features/schedules/useScheduleQueries";

export function SchedulesView() {
  const navigate = useNavigate();
  const { routinesQuery, agentsQuery, products, projects, routines } =
    useScheduleQueries();
  const [statusBanner, setStatusBanner] = useState<string | null>(null);

  const newRoutineForm = useNewRoutineModal({
    products,
    orgId: routinesQuery.data?.org_id,
    setStatusBanner,
  });
  const { routineToggleError, isToggling, toggleRoutine } = useRoutineToggle();

  const projectsById = new Map(projects.map((p) => [p.id, p]));
  const enabledCount = routines.filter((r) => r.enabled).length;

  return (
    <div className="proj-page">
      <SchedulesHeader
        isLoaded={Boolean(routinesQuery.data)}
        isFetching={routinesQuery.isFetching}
        routineCount={routines.length}
        enabledCount={enabledCount}
        onNewRoutine={newRoutineForm.openNewRoutineModal}
        onRefresh={() => void routinesQuery.refetch()}
      />

      {routinesQuery.isError && routinesQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh recurring schedules from dispatch-server. Showing
            last loaded data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void routinesQuery.refetch()}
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

      {routinesQuery.isLoading && !routinesQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading recurring schedules...</p>
        </section>
      ) : routinesQuery.isError && !routinesQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {routinesQuery.error instanceof ApiError &&
            routinesQuery.error.status === 401
              ? "Owner sign-in is required to view Recurring Schedules."
              : "Unable to load Recurring Schedules from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void routinesQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : routines.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Routines Configured</h2>
          <p className="inbox-empty-sub">
            Create a routine with a 5-field cron expression to run recurring
            maintenance, triage, or verification prompts.
          </p>
        </section>
      ) : (
        <div className="routines-list">
          {routineToggleError ? (
            <div className="form-error" role="alert">
              {routineToggleError}
            </div>
          ) : null}
          {routines.map((routine) => (
            <RoutineCard
              key={routine.id}
              routine={routine}
              linkedProject={
                routine.project_id
                  ? projectsById.get(routine.project_id)
                  : undefined
              }
              isToggling={isToggling}
              onToggle={toggleRoutine}
              navigate={navigate}
            />
          ))}
        </div>
      )}

      {/* + New Routine Modal */}
      {newRoutineForm.newRoutineOpen ? (
        <NewRoutineModal
          form={newRoutineForm}
          products={products}
          projects={projects}
          agents={agentsQuery.data?.agents ?? []}
        />
      ) : null}
    </div>
  );
}
