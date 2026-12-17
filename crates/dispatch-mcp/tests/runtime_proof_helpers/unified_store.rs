//! Unified in-memory store synchronizing [`ExecutionSupervisor`] (`ExecutionRuntimeStore`) and
//! [`dispatch_server::worker::WorkerService`] (`InMemoryWorkerBackend`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use dispatch_core::{
    ExecutionId, ExecutionLocks, ExecutionRecord, OrgId, ProjectId, ProjectUsage, StopControl,
    StopScope, TicketId,
};
use dispatch_server::runtime::{
    ExecutionRuntimeStore, InMemoryExecutionRuntimeStore, ManualClock, PersistedRuntimeSession,
    RuntimeClock, RuntimeStoreError,
};
use dispatch_server::worker::{InMemoryWorkerBackend, WorkerBackend};

/// Synchronizes durable runtime execution records and stop controls between
/// [`dispatch_server::runtime::ExecutionSupervisor`] and [`dispatch_server::worker::WorkerService`]
/// so `stop_ticket`, `stop_project`, and `UnknownHold` transitions are immediately visible on
/// `/api/v1/worker/tasks/{ticket_id}/*`.
pub struct UnifiedTestStore {
    pub runtime: Arc<InMemoryExecutionRuntimeStore>,
    pub worker: Arc<InMemoryWorkerBackend>,
    pub clock: Arc<ManualClock>,
}

impl UnifiedTestStore {
    pub fn new(
        runtime: Arc<InMemoryExecutionRuntimeStore>,
        worker: Arc<InMemoryWorkerBackend>,
        clock: Arc<ManualClock>,
    ) -> Self {
        Self {
            runtime,
            worker,
            clock,
        }
    }
}

#[allow(clippy::type_complexity)]
impl ExecutionRuntimeStore for UnifiedTestStore {
    fn insert_execution_run<'life0, 'life1, 'async_trait>(
        &'life0 self,
        record: &'life1 ExecutionRecord,
    ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.runtime.insert_execution_run(record).await?;
            let now = self.clock.now_utc();
            self.runtime
                .set_execution_started_at(record.execution_id(), now);
            self.worker.seed_execution(record.clone(), now).await;
            Ok(())
        })
    }

    fn update_execution_run<'life0, 'life1, 'async_trait>(
        &'life0 self,
        record: &'life1 ExecutionRecord,
    ) -> Pin<Box<dyn Future<Output = Result<bool, RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let updated = self.runtime.update_execution_run(record).await?;
            if updated {
                let started_at = self
                    .runtime
                    .get_execution_started_at(record.org_id(), record.execution_id())
                    .await?
                    .unwrap_or_else(|| self.clock.now_utc());
                self.worker
                    .update_execution_record(record.clone(), started_at)
                    .await;
            }
            Ok(updated)
        })
    }

    fn get_execution_run<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        execution_id: &'life2 ExecutionId,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Option<ExecutionRecord>, RuntimeStoreError>>
                + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.runtime.get_execution_run(org_id, execution_id).await })
    }

    fn get_project_usage<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        project_id: &'life2 ProjectId,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectUsage, RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.runtime.get_project_usage(org_id, project_id).await })
    }

    fn record_project_usage_delta<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        project_id: &'life2 ProjectId,
        delta: ProjectUsage,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectUsage, RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let updated = self
                .runtime
                .record_project_usage_delta(org_id, project_id, delta)
                .await?;
            if let Ok(Some(mut project)) = self.worker.get_project(org_id, project_id).await {
                project.usage.active_secs =
                    project.usage.active_secs.saturating_add(delta.active_secs);
                project.usage.attempts = project.usage.attempts.saturating_add(delta.attempts);
                project.usage.review_rounds = project
                    .usage
                    .review_rounds
                    .saturating_add(delta.review_rounds);
                project.updated_at = self.clock.now_utc();
                self.worker.seed_project(project).await;
            }
            Ok(updated)
        })
    }

    fn set_project_stop<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        project_id: &'life2 ProjectId,
        control: &'life3 StopControl,
    ) -> Pin<Box<dyn Future<Output = Result<u64, RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let count = self
                .runtime
                .set_project_stop(org_id, project_id, control)
                .await?;
            let _ = self
                .worker
                .set_project_stop(org_id.clone(), project_id.clone(), control.clone())
                .await;
            Ok(count)
        })
    }

    fn clear_project_stop<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        project_id: &'life2 ProjectId,
    ) -> Pin<Box<dyn Future<Output = Result<bool, RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let cleared = self.runtime.clear_project_stop(org_id, project_id).await?;
            let _ = self.worker.clear_project_stop(org_id, project_id).await;
            Ok(cleared)
        })
    }

    fn set_ticket_stop<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        ticket_id: &'life2 TicketId,
        control: &'life3 StopControl,
    ) -> Pin<Box<dyn Future<Output = Result<u64, RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let count = self
                .runtime
                .set_ticket_stop(org_id, ticket_id, control)
                .await?;
            let _ = self
                .worker
                .set_ticket_stop(org_id.clone(), ticket_id.clone(), control.clone())
                .await;
            Ok(count)
        })
    }

    fn clear_ticket_stop<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        ticket_id: &'life2 TicketId,
    ) -> Pin<Box<dyn Future<Output = Result<bool, RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let cleared = self.runtime.clear_ticket_stop(org_id, ticket_id).await?;
            let _ = self.worker.clear_ticket_stop(org_id, ticket_id).await;
            Ok(cleared)
        })
    }

    fn active_stop_scope<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        project_id: &'life2 ProjectId,
        ticket_id: &'life3 TicketId,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Option<StopScope>, RuntimeStoreError>> + Send + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.runtime
                .active_stop_scope(org_id, project_id, ticket_id)
                .await
        })
    }

    fn rehydrate_execution_locks<'life0, 'async_trait>(
        &'life0 self,
        include_terminal_history: bool,
    ) -> Pin<
        Box<dyn Future<Output = Result<ExecutionLocks, RuntimeStoreError>> + Send + 'async_trait>,
    >
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.runtime
                .rehydrate_execution_locks(include_terminal_history)
                .await
        })
    }

    fn save_runtime_session<'life0, 'life1, 'async_trait>(
        &'life0 self,
        session: &'life1 PersistedRuntimeSession,
    ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.runtime.save_runtime_session(session).await })
    }

    fn delete_runtime_session<'life0, 'life1, 'async_trait>(
        &'life0 self,
        execution_id: &'life1 ExecutionId,
    ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeStoreError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.runtime.delete_runtime_session(execution_id).await })
    }

    fn get_runtime_session<'life0, 'life1, 'async_trait>(
        &'life0 self,
        execution_id: &'life1 ExecutionId,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Option<PersistedRuntimeSession>, RuntimeStoreError>>
                + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.runtime.get_runtime_session(execution_id).await })
    }

    fn list_runtime_sessions<'life0, 'async_trait>(
        &'life0 self,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Vec<PersistedRuntimeSession>, RuntimeStoreError>>
                + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.runtime.list_runtime_sessions().await })
    }

    fn get_execution_started_at<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        org_id: &'life1 OrgId,
        execution_id: &'life2 ExecutionId,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Option<DateTime<Utc>>, RuntimeStoreError>>
                + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.runtime
                .get_execution_started_at(org_id, execution_id)
                .await
        })
    }
}
