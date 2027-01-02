//! Owner workspace API business logic: Dashboard aggregation, Kanban board queries/mutations,
//! TicketWorkflow stage transitions, Stop Ticket controls, Global Search, and Saved Views.

mod core;
mod dashboard;
mod helpers;
mod live_activities;
mod saved_views;
mod search;
mod stop_controls;
mod ticket_enrichment;
mod ticket_mutations;
mod ticket_queries;

pub use self::core::OwnerService;
pub(super) use self::helpers::{
    generate_random_hex_id, parse_optional_product_id, parse_optional_project_id,
    validate_non_empty_bounded,
};
#[allow(unused_imports)]
pub(super) use self::live_activities::CollectedLiveActivities;
