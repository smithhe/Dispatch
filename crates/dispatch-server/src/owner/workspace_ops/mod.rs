//! Extended owner workspace business logic: Decision Inbox, Agents & Teams,
//! Projects & Routines, Products & Settings, and grounded Workspace AI Chat.

mod agents;
mod ai_chat;
mod chat_enrichment;
mod chat_grounding;
mod chat_messages;
mod chat_sessions;
mod inbox;
mod inbox_enrichment;
mod products;
mod projects;
mod roster;
mod routines;
mod settings;
mod shared;

pub(crate) use self::chat_enrichment::fold_chat_session_telemetry;
#[allow(unused_imports)]
pub(crate) use self::routines::validate_cron_expression;
