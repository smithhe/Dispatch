//! PostgreSQL repository handle for first-class products, product policies, and narrowed scopes.

use sqlx::PgPool;

#[derive(Debug, Clone)]
pub struct PolicyRepository {
    pub(super) pool: PgPool,
}

impl PolicyRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}
