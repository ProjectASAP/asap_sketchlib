//! Count-Min grid of HyperLogLogs (`CountMinHll`).
//!
//! A grouped distinct-count sketch: given a stream of `(key, distinct_value)`
//! pairs, [`CountMinHll::estimate`] answers "how many distinct
//! `distinct_value`s have been seen for this `key`?"
//!
//! The grid is Count-Min-shaped — `rows` independent hash rows, a minimum
//! across them, and no Count-Sketch sign anywhere — where **every
//! `(row, col)` bucket is a small HyperLogLog**. Each insert routes `key` to one column per
//! row and records `distinct_value` into that bucket's HLL registers.
//! Querying a key reads the same buckets, takes the register-wise **minimum**
//! across rows and estimates from it: a bucket accumulates the distinct values
//! of every key that lands in it, so each of its registers is at least the
//! key's own, and the register-wise minimum is the tightest such bound.
//!
//! Storage is a [`Vector3D<u8>`](crate::Vector3D) of shape
//! `rows × cols × 2^precision`: the third dimension is the HLL register array
//! for each `(row, col)` bucket.
//!
//! The HyperLogLog register/rank math is [`crate::sketches::hll`]'s: the same
//! rank derivation, and literally the same classic estimator applied to each
//! bucket's register slice.
//!
//! # Performance notes
//!
//! - **Hash reuse**: a single `hash128_seeded(key)` call packs column-selection
//!   bits for all rows; a separate `hash64_seeded(distinct_value)` provides the
//!   HLL register/rank. Total: **2 hash calls per insert**, regardless of row
//!   count.
//! - **Bit-mask column selection**: `cols` is required to be a power of two,
//!   so a column index is a mask of the packed hash with no division.
//! - **Single-byte register update**: an insert reads and writes one register
//!   per row and leaves the rest of the bucket untouched.
//! - **Single-pass bucket estimator**: the shared classic estimator fuses the
//!   harmonic sum and the zero-count into one loop traversal.
//!
//! # Status
//!
//! Experimental: behind the `experimental` cargo feature, and its API may
//! change without a major version bump. For a per-key distinct
//! count on a stable API today, reach for `Hydra` with `HydraCounter::Hll`.
//!
//! # Related sketches
//!
//! - [`crate::sketches::hll`] — a single HyperLogLog for total-stream distinct
//!   counting (no per-key breakdown).
//! - [`crate::sketch_framework::hydra`] (`Hydra` with `HydraCounter::Hll`) —
//!   also answers per-key distinct-count queries, but stores one heap-allocated
//!   HLL object per grid cell. `CountMinHll` holds every register in a single
//!   contiguous `Vector3D<u8>`, so the whole grid is one allocation.
//!
//! # References
//!
//! - Cormode & Muthukrishnan, "An Improved Data Stream Summary: The Count-Min
//!   Sketch and its Applications," J. Algorithms 55(1), 2005.
//!   <https://www.cs.rutgers.edu/~muthu/cm-jal.pdf>
//! - Flajolet, Fusy, Gandouet & Meunier, "HyperLogLog: the analysis of a
//!   near-optimal cardinality estimation algorithm," 2007.

use crate::sketches::hll::classic_estimate;
use crate::{DataInput, DefaultXxHasher, SketchHasher, Vector3D};
use std::marker::PhantomData;

const DEFAULT_ROWS: usize = 4;
const DEFAULT_COLS: usize = 64;
const DEFAULT_PRECISION: u32 = 8;

/// Seed index for the value hash: fixed, non-zero (not the column hash's
/// seed 0) and independent of `rows`.
const HLL_SEED: usize = 1;

/// A Count-Min-shaped grid whose cells are per-bucket HyperLogLog sketches.
///
/// `rows` independent hash rows each route an item to one of `cols` columns; the
/// selected `(row, col)` bucket holds a `2^precision`-register HyperLogLog that
/// records the item. See the [module docs](crate::sketches::countminsketch_hll) for
/// the supported queries and the performance notes for the optimization strategy.
#[derive(Clone, Debug)]
pub struct CountMinHll<H: SketchHasher = DefaultXxHasher> {
    buckets: Vector3D<u8>,
    precision: u32,
    p_mask: u64,
    _hasher: PhantomData<H>,
}

impl Default for CountMinHll<DefaultXxHasher> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS, DEFAULT_PRECISION)
    }
}

impl<H: SketchHasher> CountMinHll<H> {
    /// Creates a sketch with the requested grid size and per-bucket HLL precision.
    ///
    /// `precision` is the HyperLogLog precision `p`; each bucket holds `2^p`
    /// registers.
    ///
    /// Panics if `precision` is not in `1..=18`, if `rows` is zero, if `cols`
    /// is not a power of two, or if the per-row column bits do not fit the
    /// 128-bit packed hash.
    pub fn with_dimensions(rows: usize, cols: usize, precision: u32) -> Self {
        assert!(
            (1..=18).contains(&precision),
            "precision must be in 1..=18, got {precision}"
        );
        assert!(rows > 0, "rows must be non-zero");
        assert!(
            cols >= 2 && cols.is_power_of_two(),
            "cols must be a power of two and at least 2, got {cols}; a single \
             column would route every row to the same bucket and collapse the \
             minimum across rows to one HyperLogLog"
        );
        let depth = 1usize << precision;
        let mut buckets = Vector3D::unfilled(rows, cols, depth);
        buckets.fill(0);
        let col_bits = buckets.mask_bits() as usize;
        assert!(
            rows.saturating_mul(col_bits) <= 128,
            "rows ({rows}) × column bits ({col_bits}) = {} exceeds the 128-bit packed \
             column hash; reduce rows or cols",
            rows * col_bits
        );
        Self {
            buckets,
            precision,
            p_mask: (1u64 << precision) - 1,
            _hasher: PhantomData,
        }
    }

    /// Bytes this sketch holds: the struct and its `rows * cols * 2^p`
    /// one-byte registers.
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>() + self.buckets.as_slice().len()
    }

    /// Number of hash rows.
    pub fn rows(&self) -> usize {
        self.buckets.rows()
    }

    /// Number of columns per row.
    pub fn cols(&self) -> usize {
        self.buckets.cols()
    }

    /// HyperLogLog precision `p` (each bucket has `2^p` registers).
    pub fn precision(&self) -> u32 {
        self.precision
    }

    /// Number of HLL registers per `(row, col)` bucket.
    pub fn registers_per_bucket(&self) -> usize {
        self.buckets.bucket_len()
    }

    /// Exposes the backing storage for inspection/testing.
    pub fn as_storage(&self) -> &Vector3D<u8> {
        &self.buckets
    }

    /// Computes the HLL `(register_index, rank)` pair from the HLL hash.
    #[inline(always)]
    fn register_and_rank_from_hash(&self, hll_hash: u64) -> (usize, u8) {
        let register_bits = 64 - self.precision;
        let index = ((hll_hash >> register_bits) & self.p_mask) as usize;
        let rank = ((hll_hash << self.precision) + self.p_mask).leading_zeros() as u8 + 1;
        (index, rank)
    }

    /// Records that `distinct_value` was observed for `key`.
    ///
    /// Uses **2 hash calls** regardless of row count:
    /// 1. `hash128_seeded(0, key)` → one 128-bit value that `Vector3D` slices
    ///    into a column index per row.
    /// 2. `hash64_seeded(HLL_SEED, distinct_value)` → HLL register index and
    ///    rank.
    ///
    /// The two use different seeds, so column placement and register
    /// selection are independent.
    pub fn update(&mut self, key: &DataInput, distinct_value: &DataInput) {
        let col_hash = H::hash128_seeded(0, key);
        let hll_hash = H::hash64_seeded(HLL_SEED, distinct_value);
        let (index, rank) = self.register_and_rank_from_hash(hll_hash);
        crate::analytics::ops::add(self.buckets.rows());
        self.buckets.fast_insert(
            |registers, &(index, rank): &(usize, u8), _row| {
                registers[index] = registers[index].max(rank);
            },
            (index, rank),
            &col_hash,
        );
    }

    /// Inserts each `(key, distinct_value)` pair in the slice.
    pub fn update_batch(&mut self, pairs: &[(&DataInput, &DataInput)]) {
        for (key, distinct_value) in pairs {
            self.update(key, distinct_value);
        }
    }

    /// The classic HyperLogLog estimate of the register-wise minimum of `key`'s
    /// buckets. The minimum is the key's own registers when one of its buckets
    /// holds no other key.
    pub fn estimate(&self, key: &DataInput) -> f64 {
        let col_hash = H::hash128_seeded(0, key);
        crate::analytics::ops::add(self.buckets.rows() << self.precision);
        let mut registers = self
            .buckets
            .bucket_slice(0, self.buckets.fast_col(&col_hash, 0))
            .to_vec();
        for row in 1..self.buckets.rows() {
            let bucket = self
                .buckets
                .bucket_slice(row, self.buckets.fast_col(&col_hash, row));
            for (register, &other) in registers.iter_mut().zip(bucket) {
                *register = (*register).min(other);
            }
        }
        classic_estimate(&registers)
    }

    /// Merges another sketch by taking the element-wise register maximum.
    ///
    /// Both sketches must share the same grid dimensions and precision, so
    /// that a given `(key, distinct_value)` pair would have landed in the same
    /// register of the same bucket in either one. Merging mismatched sketches
    /// would silently mix unrelated registers, so it returns an error rather
    /// than producing a sketch whose estimates mean nothing.
    ///
    /// `self` is left untouched when the dimensions do not line up.
    pub fn merge(&mut self, other: &Self) -> Result<(), String> {
        let mine = (self.buckets.rows(), self.buckets.cols(), self.precision);
        let theirs = (other.buckets.rows(), other.buckets.cols(), other.precision);
        if mine != theirs {
            return Err(format!(
                "cannot merge sketches of different shape: \
                 (rows, cols, precision) is {mine:?} against {theirs:?}"
            ));
        }
        crate::analytics::ops::add(2 * self.buckets.as_slice().len());
        for (reg, other_reg) in self
            .buckets
            .as_mut_slice()
            .iter_mut()
            .zip(other.buckets.as_slice().iter().copied())
        {
            *reg = (*reg).max(other_reg);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DataInput, MatrixFastHash};

    fn key(s: &'static str) -> DataInput<'static> {
        DataInput::Str(s)
    }

    /// A key alone in one of its buckets reads exactly what a sketch fed only
    /// that key reads, whatever its other buckets hold.
    #[test]
    fn a_key_alone_in_one_bucket_reads_its_own_registers() {
        let (rows, cols, precision) = (3, 16, 4);
        let keys: Vec<u64> = (0..24).collect();
        let values = |k: u64| (0..5 + k % 9).map(move |j| k * 1_000 + j);
        let mut sketch = CountMinHll::<DefaultXxHasher>::with_dimensions(rows, cols, precision);
        for &k in &keys {
            for v in values(k) {
                sketch.update(&DataInput::U64(k), &DataInput::U64(v));
            }
        }
        let col = |k: u64, row: usize| {
            let hash = DefaultXxHasher::hash128_seeded(0, &DataInput::U64(k));
            sketch.as_storage().fast_col(&hash, row)
        };
        let mut checked = 0;
        for &a in &keys {
            let alone = (0..rows).any(|r| keys.iter().all(|&b| b == a || col(b, r) != col(a, r)));
            if !alone {
                continue;
            }
            let mut own = CountMinHll::<DefaultXxHasher>::with_dimensions(1, 2, precision);
            for v in values(a) {
                own.update(&DataInput::U64(a), &DataInput::U64(v));
            }
            assert_eq!(
                sketch.estimate(&DataInput::U64(a)),
                own.estimate(&DataInput::U64(a)),
                "key {a}"
            );
            checked += 1;
        }
        assert!(checked > 0, "some key sits alone in a bucket");
    }

    /// A key sharing one row's bucket with a few values of another reads its
    /// clean row's registers, even where that shared bucket's classic estimate
    /// falls below the clean one.
    #[test]
    fn a_shared_bucket_never_pulls_the_estimate_below_the_clean_row() {
        let mut sketch = CountMinHll::<DefaultXxHasher>::with_dimensions(2, 16, 8);
        let grid = sketch.as_storage().clone();
        let col = |k: u64, row: usize| {
            let hash = DefaultXxHasher::hash128_seeded(0, &DataInput::U64(k));
            grid.fast_col(&hash, row)
        };
        let (a, b) = (0u64, 4u64);
        assert!(col(a, 0) != col(b, 0) && col(a, 1) == col(b, 1));
        let mut own = CountMinHll::<DefaultXxHasher>::with_dimensions(1, 2, 8);
        for v in 0..660u64 {
            sketch.update(&DataInput::U64(a), &DataInput::U64(v));
            own.update(&DataInput::U64(a), &DataInput::U64(v));
        }
        for v in 0..64u64 {
            sketch.update(&DataInput::U64(b), &DataInput::U64(1_000_000 + v));
        }
        let shared = classic_estimate(sketch.as_storage().bucket_slice(1, col(a, 1)));
        let clean = own.estimate(&DataInput::U64(a));
        assert!(
            shared < clean,
            "the shared bucket reads {shared} below {clean}"
        );
        assert_eq!(sketch.estimate(&DataInput::U64(a)), clean);
    }

    /// HyperLogLog's own relative-error band at this precision: `z` standard
    /// errors of `1.04 / sqrt(m)`. Derived from the sketch's configuration
    /// rather than chosen, so it moves when the configuration does.
    ///
    /// `z = 4` is a two-sided tail of 6.3e-5 under the normal approximation,
    /// matching what the E2E suites use.
    fn hll_band(precision: u32, z: f64) -> f64 {
        let m = (1u32 << precision) as f64;
        z * 1.04 / m.sqrt()
    }

    fn val(n: u64) -> DataInput<'static> {
        DataInput::U64(n)
    }

    #[test]
    fn default_initializes_expected_dimensions() {
        let sk = CountMinHll::default();
        assert_eq!(sk.rows(), DEFAULT_ROWS);
        assert_eq!(sk.cols(), DEFAULT_COLS);
        assert_eq!(sk.precision(), DEFAULT_PRECISION);
        assert_eq!(sk.registers_per_bucket(), 1 << DEFAULT_PRECISION);
        assert!(sk.as_storage().as_slice().iter().all(|&r| r == 0));
    }

    #[test]
    fn with_dimensions_uses_custom_sizes() {
        let sk = CountMinHll::<DefaultXxHasher>::with_dimensions(3, 16, 6);
        assert_eq!(sk.rows(), 3);
        assert_eq!(sk.cols(), 16);
        assert_eq!(sk.precision(), 6);
        assert_eq!(sk.registers_per_bucket(), 64);
        assert_eq!(sk.as_storage().len(), 3 * 16 * 64);
    }

    #[test]
    #[should_panic(expected = "cols must be a power of two")]
    fn with_dimensions_rejects_non_power_of_two_cols() {
        CountMinHll::<DefaultXxHasher>::with_dimensions(3, 17, 6);
    }

    #[test]
    fn every_column_is_reachable_and_no_row_repeats_another() {
        // Power-of-two cols means the column index is a clean slice of the
        // packed hash, so rows are independent and the load is flat. Check
        // both: every column gets hit, and two rows disagree often.
        let sk = CountMinHll::<DefaultXxHasher>::with_dimensions(4, 16, 4);
        let hash_for = |i: u64| DefaultXxHasher::hash128_seeded(0, &DataInput::U64(i));
        let mut seen = [0usize; 16];
        let mut rows_disagree = 0usize;
        for i in 0..4_000u64 {
            let h = hash_for(i);
            let c0 = MatrixFastHash::col_for_row(&h, 0, sk.cols());
            let c1 = MatrixFastHash::col_for_row(&h, 1, sk.cols());
            seen[c0] += 1;
            if c0 != c1 {
                rows_disagree += 1;
            }
        }
        assert!(
            seen.iter().all(|&n| n > 0),
            "every column must be reachable: {seen:?}"
        );
        // A flat 16-way split of 4000 keys puts ~250 in each column; allow a
        // generous band, but nothing like the 2x a folded modulo would give.
        assert!(
            seen.iter().all(|&n| (150..400).contains(&n)),
            "column load is lopsided: {seen:?}"
        );
        // Independent rows collide on 1/16 of keys; anything near 4000 would
        // mean row 1 is a copy of row 0.
        assert!(
            rows_disagree > 3_000,
            "rows 0 and 1 agree far too often ({rows_disagree} of 4000 differ)"
        );
    }

    #[test]
    fn same_distinct_value_repeated_counts_as_one() {
        let mut sk = CountMinHll::<DefaultXxHasher>::default();
        let k = key("user_A");
        let v = val(42);
        for _ in 0..500 {
            sk.update(&k, &v);
        }
        let est = sk.estimate(&k);
        // One distinct value leaves exactly one register set, so every
        // bucket takes the linear-counting branch and the answer is the
        // closed form m * ln(m / (m - 1)) — no sampling error to allow for.
        let m = (1u32 << DEFAULT_PRECISION) as f64;
        let exact = m * (m / (m - 1.0)).ln();
        assert!(
            (est - exact).abs() < 1e-9,
            "expected the linear-counting value {exact}, got {est}"
        );
    }

    #[test]
    fn distinct_values_accumulate_per_key() {
        let mut sk = CountMinHll::<DefaultXxHasher>::with_dimensions(4, 64, 8);
        let k = key("user_A");
        let n = 500u64;
        for i in 0..n {
            sk.update(&k, &val(i));
        }
        let est = sk.estimate(&k);
        let rel_err = (est - n as f64).abs() / n as f64;
        let band = hll_band(8, 4.0);
        assert!(
            rel_err < band,
            "estimate {est} against {n} is {rel_err} off, past HyperLogLog's \
             own band of {band} at precision 8"
        );
    }

    #[test]
    fn independent_keys_do_not_inflate_each_other() {
        let mut sk = CountMinHll::<DefaultXxHasher>::with_dimensions(4, 64, 8);
        // Insert 200 distinct values for key_A and 0 for key_B.
        let ka = key("key_A");
        let kb = key("key_B");
        for i in 0..200u64 {
            sk.update(&ka, &val(i));
        }
        let est_b = sk.estimate(&kb);
        // key_B shares a bucket with key_A only by collision, and the
        // minimum across rows discards any row where that happened. A bucket
        // no one has touched is all zeros, which takes the linear-counting
        // branch to m * ln(m/m) = 0 — so this is exact, not a tolerance.
        assert_eq!(
            est_b, 0.0,
            "key_B had no inserts and at least one clean row, so its estimate \
             must be exactly zero"
        );
    }

    #[test]
    fn merge_unions_distinct_values_per_key() {
        let mut a = CountMinHll::<DefaultXxHasher>::default();
        let mut b = CountMinHll::<DefaultXxHasher>::default();
        let k = key("user_A");
        for i in 0..1000u64 {
            a.update(&k, &val(i));
        }
        let est_a = a.estimate(&k);
        for i in 1000..2000u64 {
            b.update(&k, &val(i));
        }
        a.merge(&b).expect("same shape merges");
        let merged = a.estimate(&k);
        assert!(
            merged > est_a,
            "merged estimate {merged} should exceed single-sketch {est_a}"
        );
        let rel_err = (merged - 2000.0).abs() / 2000.0;
        let band = hll_band(DEFAULT_PRECISION, 4.0);
        assert!(
            rel_err < band,
            "merged estimate {merged} against 2000 is {rel_err} off, past \
             HyperLogLog's own band of {band}"
        );
    }

    #[test]
    fn merge_rejects_a_different_shape_and_leaves_the_target_alone() {
        let mut a = CountMinHll::<DefaultXxHasher>::with_dimensions(4, 32, 8);
        let b = CountMinHll::<DefaultXxHasher>::with_dimensions(4, 64, 8);
        let k = key("user_A");
        for i in 0..300u64 {
            a.update(&k, &val(i));
        }
        let before = a.as_storage().as_slice().to_vec();
        let err = a.merge(&b).expect_err("mismatched cols must not merge");
        assert!(err.contains("different shape"), "unexpected error: {err}");
        assert_eq!(
            a.as_storage().as_slice(),
            before.as_slice(),
            "a rejected merge must not touch the target"
        );
    }

    #[test]
    fn update_batch_matches_sequential_updates() {
        let k = key("user_A");
        let vals: Vec<DataInput<'static>> = (0..500u64).map(val).collect();
        let pairs: Vec<(&DataInput, &DataInput)> = vals.iter().map(|v| (&k, v)).collect();

        let mut sk_seq = CountMinHll::<DefaultXxHasher>::with_dimensions(4, 32, 8);
        for v in &vals {
            sk_seq.update(&k, v);
        }

        let mut sk_batch = CountMinHll::<DefaultXxHasher>::with_dimensions(4, 32, 8);
        sk_batch.update_batch(&pairs);

        assert_eq!(
            sk_seq.as_storage().as_slice(),
            sk_batch.as_storage().as_slice(),
            "update_batch must produce identical state to sequential updates"
        );
    }

    #[test]
    #[should_panic(expected = "exceeds the 128-bit packed column hash")]
    fn too_many_rows_for_col_bits_panics() {
        // cols=64 → column bits=6 → 22x6=132 > 128
        CountMinHll::<DefaultXxHasher>::with_dimensions(22, 64, 8);
    }

    #[test]
    fn max_rows_within_bit_capacity_is_accepted() {
        // cols=64 → column bits=6 → 21x6=126 <= 128
        let sk = CountMinHll::<DefaultXxHasher>::with_dimensions(21, 64, 6);
        assert_eq!(sk.rows(), 21);
    }
}
