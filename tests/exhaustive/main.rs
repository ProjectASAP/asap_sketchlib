//! Theorems checked on every outcome of a small sketch's randomness, or on
//! every short stream, so the comparison is exact and has no failure rate.
//!
//! Equally likely outcomes, each visited once, average to the expectation
//! itself. A pass covers the enumerated sizes only. That the library's hash
//! and coins behave as uniform and independent is assumed, not checked.

mod support;

mod count_min;
mod count_sketch;
mod ddsketch;
mod elastic;
mod exponential_histogram;
mod heaps;
mod hll;
mod kll;
mod membership;
mod space_saving;
mod univmon;
