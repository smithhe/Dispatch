//! First-class product, product policy, project scope, and subtask scope repository.
//!
//! Persists explicit `org_id` foreign keys and normalized `(environment_name, environment_tier)`
//! rows (`development`, `staging`, `production`), validates narrowing chains transactionally
//! under deterministic top-down row locks (`organizations` -> `products` -> `product_policies` ->
//! `project_scopes` -> `subtask_scopes`), and prevents parent updates from stranding existing child
//! scopes.

mod codec;
mod product_policies;
mod products;
mod project_scopes;
mod repository;
mod subtask_scopes;

pub use self::products::ProductRecord;
pub use self::repository::PolicyRepository;

#[allow(unused_imports)]
pub(crate) use self::product_policies::create_product_with_policy_in_tx;
pub(crate) use self::product_policies::{
    get_product_policy_in_tx, get_product_policy_with_auto_merge_for_update_in_tx,
    upsert_product_policy_with_auto_merge_in_tx,
};
pub(crate) use self::products::{
    lock_product_for_share_in_tx, lock_product_for_update_in_tx, update_product_in_tx,
};
pub(crate) use self::project_scopes::upsert_project_scope_in_tx;
