//! PostgreSQL-backed [`crate::worker::WorkerBackend`] with atomic multi-table transactions.

mod backend;
mod child_tickets;
mod decisions;
mod elapsed_cache;
mod errors;
mod idempotency;
mod policy_scopes;
mod progress;
mod reads;
mod review_gates;
mod worker_backend;

pub use self::backend::PostgresWorkerBackend;

#[cfg(test)]
mod tests;
