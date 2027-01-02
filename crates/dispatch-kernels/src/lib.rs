//! Zero-dependency, allocation-free domain decision kernels for Dispatch.
//!
//! Every function in [`domain`] operates purely on `Copy` values, bitmasks, and slices
//! with zero heap allocation and zero external dependencies so Kani formally verifies the
//! exact production code invoked by `dispatch-core`.

#![cfg_attr(not(any(test, kani)), no_std)]

pub mod domain;

#[cfg(kani)]
mod kani_proofs;
