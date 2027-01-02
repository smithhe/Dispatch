//! Pluggable writing stage harnesses: [`AcpWritingHarness`] (local ACP v1 stdio subprocess),
//! [`NoopWritingHarness`], and [`MockWritingHarness`].

mod acp;
mod process;
mod prompt;
mod protocol;
mod sandbox;
mod stubs;
#[cfg(test)]
mod tests;
mod types;

pub use self::acp::AcpWritingHarness;
pub(crate) use self::acp::run_acp_prompt_blocking;
#[allow(unused_imports)]
pub(crate) use self::prompt::build_stage_prompt;
pub use self::stubs::{MockWritingHarness, NoopWritingHarness};
pub use self::types::{
    StageRefineRequest, StageRefineResponse, WritingHarness, WritingHarnessError,
};
