//! Owner-facing runtime provider setup, credentials, browser OAuth, probes, and hot-reloading.

mod auth;
mod config;
mod policy;
mod probes;
mod reload;
mod resolution;
mod service;
mod types;
mod validation;

#[cfg(all(test, unix))]
mod tests;

pub use service::ProviderSetupService;
pub use types::{
    MODE_CLOUD_API, MODE_EXTERNAL_WS, MODE_LOCAL_ACP, MODE_MANAGED_LOCAL,
    ProviderAuthStatusResponse, RuntimeProviderCapabilities, RuntimeProviderItem,
    RuntimeProviderStatus, RuntimeProvidersListResponse, SubmitProviderAuthCodeRequest,
    UpdateRuntimeProviderRequest, available_modes_for, capabilities_for_mode, default_binary_for,
    default_mode_for, display_name_for,
};
pub(crate) use validation::{
    validate_codex_ws_url_for_policy, validate_cursor_api_base_url_for_policy,
};
pub use validation::{validate_official_binary_path, validate_remote_binary_path};
