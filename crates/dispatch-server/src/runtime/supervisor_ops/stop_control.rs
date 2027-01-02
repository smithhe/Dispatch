//! Durable `Stop Ticket`, `Stop Project`, and resume controls with cancellation fan-out.

use dispatch_core::{OrgId, ProjectId, StopControl, StopScope, TerminalOutcome, TicketId};

use super::super::supervisor::{
    ExecutionSupervisor, SupervisorError, SupervisorEvent, SupervisorStopOutcome,
};

impl ExecutionSupervisor {
    /// Persists `Stop Ticket`, cancels all affected active runs across all registered runtimes,
    /// and transitions runs to `Cancelled` ONLY when the runtime confirms termination. Unconfirmed
    /// stops transition to `UnknownHold` while retaining ownership locks.
    pub async fn stop_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        reason: impl Into<String>,
    ) -> Result<SupervisorStopOutcome, SupervisorError> {
        let control = StopControl::new(StopScope::Ticket, reason)?;
        self.store
            .set_ticket_stop(org_id, ticket_id, &control)
            .await?;

        let report = {
            let mut state = self.state.lock().await;
            state
                .locks
                .stop_ticket(ticket_id.clone(), control.reason())?
        };
        self.execute_stop_report(ticket_id.to_string(), control, report)
            .await
    }

    /// Persists `Stop Project`, cancels all affected active runs under `project_id` across all runtimes,
    /// and transitions runs to `Cancelled` ONLY when confirmed stopped. Unconfirmed stops enter
    /// `UnknownHold` retaining ownership locks.
    pub async fn stop_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        reason: impl Into<String>,
    ) -> Result<SupervisorStopOutcome, SupervisorError> {
        let control = StopControl::new(StopScope::Project, reason)?;
        self.store
            .set_project_stop(org_id, project_id, &control)
            .await?;

        let report = {
            let mut state = self.state.lock().await;
            state
                .locks
                .stop_project(project_id.clone(), control.reason())?
        };
        self.execute_stop_report(project_id.to_string(), control, report)
            .await
    }

    /// Clears a durable `Stop Ticket` control so future dispatches on `ticket_id` may proceed.
    /// Does not release active or held execution ownership locks.
    pub async fn resume_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, SupervisorError> {
        let cleared_store = self.store.clear_ticket_stop(org_id, ticket_id).await?;
        let cleared_lock = self.clear_ticket_stop_lock(ticket_id).await;
        Ok(cleared_store || cleared_lock)
    }

    /// Clears only the in-memory `Stop Ticket` lock without touching durable storage.
    /// Callers must ensure the durable stop has already been cleared before calling this.
    pub async fn clear_ticket_stop_lock(&self, ticket_id: &TicketId) -> bool {
        let mut state = self.state.lock().await;
        state.locks.resume_ticket(ticket_id)
    }

    /// Clears a durable `Stop Project` control so future dispatches under `project_id` may proceed.
    /// Does not release active or held execution ownership locks.
    pub async fn resume_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, SupervisorError> {
        let cleared_store = self.store.clear_project_stop(org_id, project_id).await?;
        let cleared_lock = self.clear_project_stop_lock(project_id).await;
        Ok(cleared_store || cleared_lock)
    }

    /// Clears only the in-memory `Stop Project` lock without touching durable storage.
    /// Callers must ensure the durable stop has already been cleared before calling this.
    pub async fn clear_project_stop_lock(&self, project_id: &ProjectId) -> bool {
        let mut state = self.state.lock().await;
        state.locks.resume_project(project_id)
    }

    async fn execute_stop_report(
        &self,
        target_id: String,
        control: StopControl,
        report: dispatch_core::StopReport,
    ) -> Result<SupervisorStopOutcome, SupervisorError> {
        let mut affected = report.transitioned_to_cancelling.clone();
        affected.extend(report.already_cancelling.clone());

        self.state
            .lock()
            .await
            .emit(SupervisorEvent::StopRequested {
                scope: control.scope(),
                target_id: target_id.clone(),
                affected_executions: affected.clone(),
            });

        let now = self.clock.now_utc();
        let mut confirmed_cancelled = Vec::new();
        let mut already_terminal = Vec::new();
        let mut entered_unknown_hold = Vec::new();

        // Always iterate every affected execution without short-circuiting so a single error
        // never prevents remaining runtimes from receiving emergency cancellation signals.
        for exec_id in affected {
            match self
                .finalize_cancelling_execution(&exec_id, control.reason(), now)
                .await
            {
                Ok(verification) => match verification.confirmed_terminal_outcome() {
                    Some(TerminalOutcome::Cancelled) => {
                        confirmed_cancelled.push(exec_id);
                    }
                    Some(natural @ (TerminalOutcome::Completed | TerminalOutcome::Failed)) => {
                        already_terminal.push((exec_id, natural));
                    }
                    None => {
                        entered_unknown_hold.push(exec_id);
                    }
                },
                Err(_) => {
                    entered_unknown_hold.push(exec_id);
                }
            }
        }

        Ok(SupervisorStopOutcome {
            scope: control.scope(),
            target_id,
            confirmed_cancelled,
            already_terminal,
            entered_unknown_hold,
            already_held_unknown: report.held_in_unknown,
        })
    }
}
