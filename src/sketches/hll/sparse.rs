//! The certifiable HyperLogLog state: an exact set of item hashes while it
//! holds at most `m/8` of them, then the classic registers, read by the level
//! linear-counting estimator whose failure probability is certified without a
//! distinct bound ([`certified_failure_probability`]).
//!
//! STUB (test-first phase 3): the signatures the tests compile against. The
//! bodies keep today's behaviour (always dense, harmonic-mean readout, no
//! certificate) so the new tests fail on their assertions until the
//! implementation lands.

use std::marker::PhantomData;

use rmp_serde::{decode::Error as RmpDecodeError, encode::Error as RmpEncodeError};

use super::{Classic, HyperLogLogImpl, classic_estimate, register_bytes};
use crate::structures::fixed_structure::HllRegisterStorage;
use crate::{DataInput, DefaultXxHasher, HashProfile, SketchHasher};

/// HyperLogLog state that is an exact hash set up to
/// [`Self::sparse_threshold`] distinct hashes and the classic `2^p`
/// registers above it. Merging any states equals building one state from the
/// union of their streams.
#[derive(Clone, Debug)]
pub struct HyperLogLogSparse<Registers: HllRegisterStorage, H: SketchHasher = DefaultXxHasher> {
    registers: Registers,
    _hasher: PhantomData<H>,
}

impl<Registers: HllRegisterStorage, H: SketchHasher> Default for HyperLogLogSparse<Registers, H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Registers: HllRegisterStorage, H: SketchHasher> PartialEq for HyperLogLogSparse<Registers, H> {
    fn eq(&self, other: &Self) -> bool {
        self.registers.as_slice() == other.registers.as_slice()
    }
}

impl<Registers: HllRegisterStorage, H: SketchHasher> HyperLogLogSparse<Registers, H> {
    /// An empty state.
    pub fn new() -> Self {
        Self {
            registers: Registers::default(),
            _hasher: PhantomData,
        }
    }

    /// The most distinct hashes the sparse phase holds: `m / 8`, so the sparse
    /// state (8 bytes per hash) never exceeds the registers' bytes.
    pub fn sparse_threshold() -> usize {
        Registers::NUM_REGISTERS / 8
    }

    /// Inserts one pre-hashed item.
    pub fn update_with_hash(&mut self, hashed_val: u64) {
        let mut dense = self.as_classic();
        dense.update_with_hash(hashed_val);
        self.registers = dense.registers;
    }

    /// Hashes and inserts one item.
    pub fn update(&mut self, item: &DataInput) {
        self.update_with_hash(H::hash64_seeded(crate::DEFAULT_CANONICAL_SEED_INDEX, item));
    }

    /// Merges `other` into `self`: the state built from both streams.
    pub fn merge(&mut self, other: &Self) {
        for (mine, theirs) in self
            .registers
            .as_mut_slice()
            .iter_mut()
            .zip(other.registers.as_slice())
        {
            *mine = (*mine).max(*theirs);
        }
    }

    /// Whether the state still holds the exact hash set.
    pub fn is_sparse(&self) -> bool {
        false
    }

    /// The registers once dense; `None` while sparse.
    pub fn dense_registers(&self) -> Option<&[u8]> {
        Some(self.registers.as_slice())
    }

    /// The distinct-count estimate: the hash count while sparse, the level
    /// linear-counting estimate ([`level_linear_counting_estimate`]) once
    /// dense.
    pub fn estimate(&self) -> f64 {
        classic_estimate(self.registers.as_slice())
    }

    /// Bytes this state holds.
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>() + Registers::NUM_REGISTERS
    }

    /// Bytes a state of precision `precision` holds after `distinct_items`
    /// distinct items: the struct plus `min(8 * distinct_items, 2^precision)`.
    pub fn theoretical_memory_bytes(precision: usize, distinct_items: u64) -> usize {
        let _ = distinct_items;
        size_of::<Self>().saturating_add(register_bytes(precision))
    }

    fn as_classic(&self) -> HyperLogLogImpl<Classic, Registers, H> {
        let mut classic = HyperLogLogImpl::<Classic, Registers, H>::new();
        classic.registers = self.registers.clone();
        classic
    }
}

impl<Registers: HllRegisterStorage, H: SketchHasher + HashProfile> HyperLogLogSparse<Registers, H> {
    /// Serializes the state (either phase) into an ASAPv1 envelope.
    pub fn to_asapv1(&self) -> Result<Vec<u8>, RmpEncodeError> {
        self.as_classic().to_asapv1()
    }

    /// Deserializes a state written by [`Self::to_asapv1`].
    pub fn from_asapv1(bytes: &[u8]) -> Result<Self, RmpDecodeError> {
        let classic = HyperLogLogImpl::<Classic, Registers, H>::from_asapv1(bytes)?;
        Ok(Self {
            registers: classic.registers,
            _hasher: PhantomData,
        })
    }
}

/// The level linear-counting estimate over dense registers: for the least
/// level `j >= 1` with `K_j = #{registers >= j} <= m/2`,
/// `ln(1 - K_j/m) / ln(1 - 2^-(j-1)/m)`.
pub fn level_linear_counting_estimate(registers: &[u8]) -> f64 {
    classic_estimate(registers)
}

/// The certified probability that the state at `precision` estimates a
/// distinct count `N` off by more than `relative_error * N`, maximized over
/// every `N` (at most `max_distinct` when declared). See
/// `tests/oracles/hll_level_certificate.py` for the formula.
pub fn certified_failure_probability(
    precision: u32,
    relative_error: f64,
    max_distinct: Option<u64>,
) -> f64 {
    let _ = (precision, relative_error, max_distinct);
    1.0
}
