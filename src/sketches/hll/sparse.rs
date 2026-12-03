//! A HyperLogLog state that is exact while small: the sorted set of distinct
//! 64-bit item hashes while it holds at most `m/8` of them (8 bytes each, so
//! never more bytes than the registers), then the classic `2^p` registers
//! (same hash, same update rule as [`HyperLogLogImpl<Classic, _, _>`]).
//!
//! The phase is a function of the set `S` of distinct hashes seen: sparse iff
//! `|S| <= m/8`. Merging sparse states takes the union (densifying past the
//! threshold); merging with a dense state inserts the sparse side's hashes
//! into the registers. So merging any states, in any order or tree, gives the
//! state built from the union of their streams, byte for byte.
//!
//! Readout: the hash count while sparse (exact up to 64-bit hash collisions),
//! the classic estimate ([`HyperLogLogImpl::<Classic, _, _>::estimate`]'s
//! harmonic mean with the linear-counting small-range correction) once dense.

use rmp_serde::{decode::Error as RmpDecodeError, encode::Error as RmpEncodeError};
use serde::{Deserialize, Serialize};

use super::wire::{encode_metadata, validated_hll_payload};
use super::{Classic, HyperLogLogImpl, classic_estimate, register_bytes};
use crate::asapv1::admission_rate::admit_all;
use crate::asapv1::{envelope, kind};
use crate::structures::fixed_structure::HllRegisterStorage;
use crate::{DataInput, DefaultXxHasher, HashProfile, SketchHasher};

/// Bytes one sparse-phase hash takes.
const HASH_BYTES: usize = size_of::<u64>();

/// HyperLogLog state that is the exact set of distinct item hashes up to
/// [`Self::sparse_threshold`] of them and the classic `2^p` registers above
/// it. Merging any states equals building one state from the union of their
/// streams.
#[derive(Clone, Debug)]
pub struct HyperLogLogSparse<Registers: HllRegisterStorage, H: SketchHasher = DefaultXxHasher> {
    phase: Phase<Registers, H>,
}

#[derive(Clone, Debug)]
enum Phase<Registers: HllRegisterStorage, H: SketchHasher> {
    /// Distinct hashes, strictly ascending, at most the threshold.
    Sparse(Vec<u64>),
    /// The classic registers.
    Dense(HyperLogLogImpl<Classic, Registers, H>),
}

impl<Registers: HllRegisterStorage, H: SketchHasher> Default for HyperLogLogSparse<Registers, H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Registers: HllRegisterStorage, H: SketchHasher> PartialEq for HyperLogLogSparse<Registers, H> {
    fn eq(&self, other: &Self) -> bool {
        match (&self.phase, &other.phase) {
            (Phase::Sparse(mine), Phase::Sparse(theirs)) => mine == theirs,
            (Phase::Dense(mine), Phase::Dense(theirs)) => {
                mine.registers_as_slice() == theirs.registers_as_slice()
            }
            _ => false,
        }
    }
}

impl<Registers: HllRegisterStorage, H: SketchHasher> HyperLogLogSparse<Registers, H> {
    /// An empty (sparse) state.
    pub fn new() -> Self {
        Self {
            phase: Phase::Sparse(Vec::new()),
        }
    }

    /// The most distinct hashes the sparse phase holds: `m / 8`, so the sparse
    /// state (8 bytes per hash) never exceeds the registers' bytes.
    pub fn sparse_threshold() -> usize {
        Registers::NUM_REGISTERS / 8
    }

    /// Inserts one pre-hashed item. Costs a binary search, plus a shift of
    /// the larger hashes when the hash is new, while sparse.
    pub fn update_with_hash(&mut self, hashed_val: u64) {
        match &mut self.phase {
            Phase::Dense(dense) => dense.update_with_hash(hashed_val),
            Phase::Sparse(hashes) => {
                let Err(position) = hashes.binary_search(&hashed_val) else {
                    return;
                };
                if hashes.len() < Self::sparse_threshold() {
                    hashes.insert(position, hashed_val);
                } else {
                    let mut dense = densify(hashes);
                    dense.update_with_hash(hashed_val);
                    self.phase = Phase::Dense(dense);
                }
            }
        }
    }

    /// Hashes and inserts one item, hashed as the classic sketch hashes it.
    pub fn update(&mut self, item: &DataInput) {
        self.update_with_hash(HyperLogLogImpl::<Classic, Registers, H>::canonical_hash(
            item,
        ));
    }

    /// Merges `other` into `self`: the state built from both streams.
    pub fn merge(&mut self, other: &Self) {
        match (&mut self.phase, &other.phase) {
            (Phase::Dense(mine), Phase::Dense(theirs)) => mine.merge(theirs),
            (Phase::Dense(mine), Phase::Sparse(theirs)) => {
                mine.update_batch_with_hashes(theirs);
            }
            (Phase::Sparse(mine), Phase::Dense(theirs)) => {
                let mut dense = theirs.clone();
                dense.update_batch_with_hashes(mine);
                self.phase = Phase::Dense(dense);
            }
            (Phase::Sparse(mine), Phase::Sparse(theirs)) => {
                let union = sorted_union(mine, theirs);
                self.phase = if union.len() <= Self::sparse_threshold() {
                    Phase::Sparse(union)
                } else {
                    Phase::Dense(densify(&union))
                };
            }
        }
    }

    /// Whether the state still holds the exact hash set.
    pub fn is_sparse(&self) -> bool {
        matches!(self.phase, Phase::Sparse(_))
    }

    /// The registers once dense; `None` while sparse.
    pub fn dense_registers(&self) -> Option<&[u8]> {
        match &self.phase {
            Phase::Sparse(_) => None,
            Phase::Dense(dense) => Some(dense.registers_as_slice()),
        }
    }

    /// The distinct-count estimate: the number of distinct hashes while
    /// sparse, the classic HyperLogLog estimate once dense.
    pub fn estimate(&self) -> f64 {
        match &self.phase {
            Phase::Sparse(hashes) => hashes.len() as f64,
            Phase::Dense(dense) => {
                crate::analytics::ops::add(Registers::NUM_REGISTERS);
                classic_estimate(dense.registers_as_slice())
            }
        }
    }

    /// Bytes this state holds: the struct plus 8 per hash while sparse, plus
    /// one per register once dense. (A sparse vector's spare capacity is not
    /// counted.)
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + match &self.phase {
                Phase::Sparse(hashes) => HASH_BYTES * hashes.len(),
                Phase::Dense(_) => Registers::NUM_REGISTERS,
            }
    }

    /// Bytes a state of precision `precision` holds after `distinct_items`
    /// distinct items: the struct plus `min(8 * distinct_items, 2^precision)`.
    /// Saturates at `usize::MAX`.
    pub fn theoretical_memory_bytes(precision: usize, distinct_items: u64) -> usize {
        let sparse = usize::try_from(distinct_items)
            .unwrap_or(usize::MAX)
            .saturating_mul(HASH_BYTES);
        size_of::<Self>().saturating_add(sparse.min(register_bytes(precision)))
    }
}

/// The classic registers holding `hashes`.
fn densify<Registers: HllRegisterStorage, H: SketchHasher>(
    hashes: &[u64],
) -> HyperLogLogImpl<Classic, Registers, H> {
    let mut dense = HyperLogLogImpl::<Classic, Registers, H>::new();
    dense.update_batch_with_hashes(hashes);
    dense
}

/// The strictly ascending union of two strictly ascending lists.
fn sorted_union(a: &[u64], b: &[u64]) -> Vec<u64> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => {
                out.push(a[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(b[j]);
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}

/// Sparse HLL payload (`0x01 0x05`): the distinct hashes as one `bin`, each
/// a little-endian `u64`, strictly ascending.
#[derive(Debug, Serialize, Deserialize)]
struct HllPayloadSparse {
    #[serde(with = "serde_bytes")]
    hashes: Vec<u8>,
}

impl<Registers: HllRegisterStorage, H: SketchHasher + HashProfile> HyperLogLogSparse<Registers, H> {
    /// Serializes the state into an ASAPv1 envelope: the sparse kind
    /// (`0x01 0x05`) while sparse, the classic HLL kind (`0x01 0x01`, the same
    /// bytes a classic sketch with these registers writes) once dense.
    pub fn to_asapv1(&self) -> Result<Vec<u8>, RmpEncodeError> {
        match &self.phase {
            Phase::Dense(dense) => dense.to_asapv1(),
            Phase::Sparse(hashes) => {
                let metadata = encode_metadata::<Registers, H>(admit_all())?;
                let payload = rmp_serde::to_vec(&HllPayloadSparse {
                    hashes: hashes.iter().flat_map(|h| h.to_le_bytes()).collect(),
                })?;
                Ok(envelope::encode(
                    kind::HLL_CLASSIC_SPARSE,
                    &metadata,
                    &payload,
                ))
            }
        }
    }

    /// Deserializes a state written by [`Self::to_asapv1`], or a classic HLL
    /// (`0x01 0x01`) of the same precision, which decodes as a dense state.
    /// Bytes with an admission rate other than 1 are rejected: this state
    /// admits every update.
    pub fn from_asapv1(bytes: &[u8]) -> Result<Self, RmpDecodeError> {
        let decode_error = |problem: String| {
            RmpDecodeError::Uncategorized(format!("ASAPv1 sparse HLL envelope: {problem}"))
        };
        let stored_kind = envelope::peek_kind_id(bytes)?;
        if stored_kind == kind::HLL_CLASSIC {
            let dense = HyperLogLogImpl::<Classic, Registers, H>::from_asapv1(bytes)?;
            if dense.admission_rate() != admit_all() {
                return Err(decode_error("admission rate must be 1".to_string()));
            }
            return Ok(Self {
                phase: Phase::Dense(dense),
            });
        }
        let (payload, admission_rate) = validated_hll_payload::<H>(
            bytes,
            kind::HLL_CLASSIC_SPARSE,
            Registers::PRECISION as u32,
        )?;
        if admission_rate != admit_all() {
            return Err(decode_error("admission rate must be 1".to_string()));
        }
        let payload: HllPayloadSparse = envelope::decode_block(payload)?;
        if payload.hashes.len() % HASH_BYTES != 0 {
            return Err(decode_error(format!(
                "hash bin length {} is not a multiple of {HASH_BYTES}",
                payload.hashes.len()
            )));
        }
        let hashes: Vec<u64> = payload
            .hashes
            .chunks_exact(HASH_BYTES)
            .map(|chunk| u64::from_le_bytes(chunk.try_into().expect("8-byte chunk")))
            .collect();
        if hashes.len() > Self::sparse_threshold() {
            return Err(decode_error(format!(
                "{} hashes exceed the sparse threshold {}",
                hashes.len(),
                Self::sparse_threshold()
            )));
        }
        if hashes.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(decode_error(
                "hashes are not strictly ascending".to_string(),
            ));
        }
        Ok(Self {
            phase: Phase::Sparse(hashes),
        })
    }
}
