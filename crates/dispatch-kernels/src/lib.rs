//! Zero-dependency, allocation-free domain and runtime decision kernels for Dispatch.
//!
//! Every function in [`domain`] and [`runtime`] operates purely on `Copy` values, bitmasks,
//! fixed-capacity arrays, and slices with zero heap allocation and zero external dependencies
//! so Kani formally verifies the exact production code invoked by `dispatch-core` and
//! `dispatch-server`.

#![cfg_attr(not(any(test, kani)), no_std)]

pub mod domain;
pub mod runtime;

#[cfg(kani)]
mod kani_proofs;
