//! Lazily-built table of `ln(1 - u)` draws used to amortise geometric-skip
//! sampling.
//!
//! Storing this as a [`LazyLock`] instead of a 64K-entry literal array keeps
//! the crate small enough to publish to crates.io while preserving the same
//! `LN_ONE_MINUS_U_TABLE[i]` access pattern. The table is generated once per
//! process from a [`SmallRng`] with a fixed seed, so values are stable
//! across runs and across versions of this crate.

use std::sync::LazyLock;

use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};

/// Number of precomputed entries. `LN_ONE_MINUS_U_TABLE[i]` is defined for
/// `i` in `0..LN_ONE_MINUS_U_TABLE_LEN`.
pub const LN_ONE_MINUS_U_TABLE_LEN: usize = 0x10000;

/// The table offset a skip schedule seeded with `seed` starts at: the
/// SplitMix64 finalizer of `seed`, so nearby seeds start far apart.
pub(crate) fn table_offset(seed: u64) -> usize {
    let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    ((z ^ (z >> 31)) as usize) & (LN_ONE_MINUS_U_TABLE_LEN - 1)
}

/// Fixed seed used to make the table reproducible across runs / versions.
const SEED: u64 = 0xA5A0_5A71_B11B_C0DE_u64;

/// Precomputes part of geometric sampling: `ln(1 - u)` with
/// `u` drawn uniformly from the open interval `(0, 1)`.
///
/// The table is materialised lazily on first access through [`LazyLock`].
/// Indexing (`LN_ONE_MINUS_U_TABLE[i]`), iteration (`LN_ONE_MINUS_U_TABLE.iter()`),
/// and length (`LN_ONE_MINUS_U_TABLE.len()`) all work via `Deref` to the
/// underlying slice.
pub static LN_ONE_MINUS_U_TABLE: LazyLock<Box<[f64]>> =
    LazyLock::new(|| build_ln_one_minus_u_table(1.0));

/// Builds a length-`LN_ONE_MINUS_U_TABLE_LEN` boxed slice whose i-th entry is
/// `ln(1 - u_i) * scale`, where `u_i ∈ (0, 1)` is drawn from a `SmallRng`
/// seeded with [`SEED`].
///
/// Backs [`LN_ONE_MINUS_U_TABLE`].
fn build_ln_one_minus_u_table(scale: f64) -> Box<[f64]> {
    let mut generator = SmallRng::seed_from_u64(SEED);
    (0..LN_ONE_MINUS_U_TABLE_LEN)
        .map(|_| {
            let k = loop {
                let r: f64 = generator.random::<f64>();
                if r != 0.0 && r != 1.0 {
                    break r;
                }
            };
            (1.0 - k).ln() * scale
        })
        .collect()
}
