//! Zero-dependency, allocation-free domain and runtime decision kernels for Dispatch.
//!
//! Functions in [`domain`] and [`runtime`] use fixed-size values, bitmasks, arrays, and slices
//! without heap allocation or external dependencies. Kani verifies the exact production
//! code invoked by `dispatch-core`, `dispatch-host`, and `dispatch-server`.

#![cfg_attr(not(any(test, kani)), no_std)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]

pub mod domain;
pub mod runtime;

#[cfg(kani)]
mod kani_proofs;
