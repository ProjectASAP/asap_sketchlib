//! Count Sketch whose rows also keep a running sum of squared counters.
//!
//! [`CountSketchWithL2Norm`] is the per-layer sketch of `UnivMon` and
//! `UnivMonTwoTier`; its L2 norm sets their terminal-mode heavy-hitter threshold.
//!
//! Each row's L2 accumulator is a cache of its counters: read through
//! `clamp_to_i64` it always equals the row's sum of squared counters,
//! saturated at `i64::MAX`, so the ASAPv1 payload does not carry it and the
//! decoder recomputes it.

use crate::common::structures::matrix_storage::RowEstimates;
use std::marker::PhantomData;

use crate::common::hash::{SEED_LIST, seed_for_index};
use crate::common::structures::matrix_storage::cols_mask_bits;
use crate::octo_delta::CountSketchCellDelta;
use crate::{
    DataInput, DefaultXxHasher, SketchHasher, Vector1D, Vector2D, compute_median_inline_f64,
};

pub(crate) mod wire;

use crate::common::structures::fixed_structure::{DEFAULT_COLS, DEFAULT_ROWS};

/// Count Sketch augmented with per-row L2 norm tracking for heavy-hitter detection.
#[derive(Clone, Debug)]
pub struct CountSketchWithL2Norm<H: SketchHasher = DefaultXxHasher> {
    counts: Vector2D<i64>,
    /// Per row, [`row_capped_square_sum`] of its counters, kept exact by every
    /// write in O(1) so `l2` reads it in O(rows). Read it through
    /// [`clamp_to_i64`].
    row_l2_squared: Vector1D<i128>,
    rows: usize,
    cols: usize,
    seed_index: usize,
    _hasher: PhantomData<H>,
}

/// The cap on one counter's contribution to its row's accumulator: `2^63`,
/// one past `i64::MAX`.
const SQUARE_CAP: i128 = 1 << 63;

/// One counter's contribution to its row's accumulator: its square, capped at
/// [`SQUARE_CAP`]. The square fits an `i128` (`i64::MIN^2 = 2^126`).
#[inline(always)]
fn capped_square(counter: i64) -> i128 {
    let counter = i128::from(counter);
    (counter * counter).min(SQUARE_CAP)
}

/// The sum of a row's [`capped_square`]s: what a row's accumulator holds.
/// Each term is at most `2^63`, so the sum of fewer than `2^64` terms fits an
/// `i128` and adding or removing one term is exact. Capping a term changes
/// nothing once clamped: a capped term alone already reaches `i64::MAX`, so
/// `clamp_to_i64` of this sum is `min(sum(counts[row]^2), i64::MAX)`.
fn row_capped_square_sum(row: &[i64]) -> i128 {
    row.iter().fold(0_i128, |sum, &counter| {
        sum.saturating_add(capped_square(counter))
    })
}

/// An accumulator as the value it stands for, saturated at `i64::MAX`.
#[inline(always)]
fn clamp_to_i64(accumulator: i128) -> i64 {
    accumulator.clamp(0, i128::from(i64::MAX)) as i64
}

impl CountSketchWithL2Norm {
    /// Bytes a sketch of `rows * cols` counters holds: [`Self::memory_bytes`]
    /// of one built with those dimensions, for every hasher.
    pub fn theoretical_memory_bytes(rows: usize, cols: usize) -> usize {
        size_of::<Self>().saturating_add(
            rows.saturating_mul(cols)
                .saturating_mul(size_of::<i64>())
                .saturating_add(rows.saturating_mul(size_of::<i128>())),
        )
    }

    /// Checks that a `rows` x `cols` `CountSketchWithL2Norm` fits one 128-bit key hash.
    ///
    /// Row `r` reads its column from bits `[r * mask_bits, (r + 1) * mask_bits)`
    /// and its sign from bit `127 - r`, where `mask_bits = cols_mask_bits(cols)`.
    /// Each row therefore claims `mask_bits + 1` bits, and the fields are in range
    /// and pairwise disjoint (so every column and sign is an independent hash
    /// draw) exactly while `rows * (mask_bits + 1) <= 128`.
    ///
    /// The sketch itself takes any shape: past one hash its rows are cut into
    /// [`rows_per_key_hash`](Self::rows_per_key_hash) blocks, each with its own
    /// hash. This check is for the layouts that read one hash per key: the
    /// `0x19 0x01` / `0x10 0x01` encodings, OctoSketch workers and the
    /// `*_with_hash` methods.
    pub(crate) fn check_hash_bits(rows: usize, cols: usize) -> Result<(), String> {
        let mask_bits = cols_mask_bits(cols.max(1)) as usize;
        let bits_required = mask_bits.saturating_add(1).saturating_mul(rows);
        if bits_required > 128 {
            return Err(format!(
                "CountSketchWithL2Norm rows={rows}, cols={cols} needs {bits_required} hash bits \
                 ({mask_bits} column bits + 1 sign bit per row), past the 128 the key hash carries"
            ));
        }
        Ok(())
    }

    /// Rows one 128-bit key hash serves at `cols` columns: each row spends
    /// `cols_mask_bits(cols)` column bits and one sign bit. At least 1.
    pub fn rows_per_key_hash(cols: usize) -> usize {
        128 / (cols_mask_bits(cols.max(1)) as usize + 1)
    }

    /// Seed index block `block` of a sketch at `seed_index` hashes at:
    /// `seed_index + SEED_LIST.len() * block`, so block 0 is the sketch's own
    /// seed index and every `(seed_index, block)` below `SEED_LIST.len()`
    /// seed indexes gets its own seed ([`seed_for_index`]).
    pub const fn key_hash_seed_index(seed_index: usize, block: usize) -> usize {
        seed_index + SEED_LIST.len() * block
    }

    /// Column and sign `CountSketchWithL2Norm` uses for `row`, given its 128-bit key hash.
    ///
    /// Shared with the OctoSketch worker sketches so a worker and its parent can
    /// never disagree about which cell a key lands in.
    #[inline(always)]
    pub fn cell_for_row(hashed_val: u128, row: usize, cols: usize, mask_bits: u32) -> (usize, i64) {
        let mask = (1u128 << mask_bits) - 1;
        let hashed = (hashed_val >> (row * mask_bits as usize)) & mask;
        let col = (hashed as usize) % cols;
        let bit = ((hashed_val >> (127 - row)) & 1) as i64;
        (col, -(1 - 2 * bit))
    }
}

// Default CountSketchWithL2Norm configuration.
impl Default for CountSketchWithL2Norm {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// CountSketchWithL2Norm constructors and operations.
impl<H: SketchHasher> CountSketchWithL2Norm<H> {
    /// Creates a sketch with the requested number of rows and columns.
    pub fn with_dimensions(rows: usize, cols: usize) -> Self {
        Self::with_dimensions_and_seed_index(rows, cols, 0)
    }

    /// Creates a sketch with the requested dimensions and a custom seed offset.
    ///
    /// Any shape builds. The rows are cut into blocks of
    /// [`CountSketchWithL2Norm::rows_per_key_hash`]; block `b` hashes the key
    /// at seed index [`CountSketchWithL2Norm::key_hash_seed_index`]`(seed_index, b)`
    /// and slices that 128-bit hash into its rows' disjoint column and sign
    /// fields, so rows in one block are independent draws of one hash and
    /// rows in different blocks draw different hashes.
    pub fn with_dimensions_and_seed_index(rows: usize, cols: usize, seed_index: usize) -> Self {
        CountSketchWithL2Norm {
            counts: Vector2D::filled(rows, cols, 0),
            row_l2_squared: Vector1D::filled(rows, 0),
            rows,
            cols,
            seed_index,
            _hasher: PhantomData,
        }
    }

    /// Number of rows in the sketch.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Number of columns in the sketch.
    pub fn cols(&self) -> usize {
        self.cols
    }

    /// Bytes this sketch holds: the struct, its `rows * cols` counters and its
    /// per-row sums of squares.
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.rows * self.cols * size_of::<i64>()
            + self.row_l2_squared.capacity() * size_of::<i128>()
    }

    /// Exposes the backing matrix for inspection/testing.
    pub fn as_storage(&self) -> &Vector2D<i64> {
        &self.counts
    }

    /// Merges another sketch while asserting compatible dimensions.
    pub fn merge(&mut self, other: &Self) {
        assert_eq!(
            (self.rows, self.cols),
            (other.rows, other.cols),
            "dimension mismatch while merging CountSketchWithL2Norm sketches"
        );
        assert_eq!(
            self.key_hash_seeds(),
            other.key_hash_seeds(),
            "seed mismatch while merging CountSketchWithL2Norm sketches"
        );

        crate::analytics::ops::add(self.rows * (3 * self.cols + 1));
        for i in 0..self.rows {
            for j in 0..self.cols {
                self.counts[i][j] += other.counts[i][j];
            }
            self.row_l2_squared[i] = row_capped_square_sum(self.counts.row_slice(i));
        }
    }

    /// Resets all counters and L2 accumulators to zero without reallocating.
    pub fn clear(&mut self) {
        self.counts.fill(0);
        self.row_l2_squared.fill(0);
    }

    /// Key hashes one update draws: `ceil(rows / rows_per_key_hash)`.
    pub fn key_hash_blocks(&self) -> usize {
        self.rows
            .div_ceil(128 / (self.counts.mask_bits() as usize + 1))
    }

    /// The seed each block of rows hashes the key with, block 0 first. Two
    /// sketches merge only when these are equal.
    pub fn key_hash_seeds(&self) -> Vec<u64> {
        (0..self.key_hash_blocks())
            .map(|block| {
                seed_for_index(CountSketchWithL2Norm::key_hash_seed_index(
                    self.seed_index,
                    block,
                ))
            })
            .collect()
    }

    /// Calls `visit(row, col, sign)` for every row's cell of `val` in a
    /// `rows` x `cols` sketch at `seed_index`, hashing once per block of rows.
    /// Takes the shape by value so `visit` may write the sketch.
    #[inline(always)]
    fn for_each_cell(
        (rows, cols, seed_index): (usize, usize, usize),
        mask_bits: u32,
        val: &DataInput,
        mut visit: impl FnMut(usize, usize, i64),
    ) {
        let per_hash = 128 / (mask_bits as usize + 1);
        let mut first = 0;
        let mut block = 0;
        while first < rows {
            let hashed = H::hash128_seeded(
                CountSketchWithL2Norm::key_hash_seed_index(seed_index, block),
                val,
            );
            for row in first..rows.min(first + per_hash) {
                let (col, sign) =
                    CountSketchWithL2Norm::cell_for_row(hashed, row - first, cols, mask_bits);
                visit(row, col, sign);
            }
            first += per_hash;
            block += 1;
        }
    }

    #[inline(always)]
    fn shape(&self) -> (usize, usize, usize) {
        (self.rows, self.cols, self.seed_index)
    }

    /// Inserts one weighted update, one key hash per block of rows.
    pub fn update_weighted(&mut self, val: &DataInput, c: i64) {
        let mask_bits = self.counts.mask_bits();
        Self::for_each_cell(self.shape(), mask_bits, val, |row, col, sign| {
            let old_value = self.counts.query_one_counter(row, col);
            self.write_counter(row, col, old_value + sign * c);
        });
    }

    /// Inserts using a precomputed hash value at `seed_index`.
    ///
    /// # Panics
    ///
    /// When the rows need more than one key hash
    /// ([`CountSketchWithL2Norm::check_hash_bits`]).
    pub fn update_weighted_with_hash(&mut self, hashed_val: u128, weight: i64) {
        self.assert_one_key_hash();
        let mask_bits = self.counts.mask_bits();
        for i in 0..self.rows {
            let (idx, sign_bit) =
                CountSketchWithL2Norm::cell_for_row(hashed_val, i, self.cols, mask_bits);
            let old_value = self.counts.query_one_counter(i, idx);
            self.write_counter(i, idx, old_value + sign_bit * weight);
        }
    }

    #[inline(always)]
    fn assert_one_key_hash(&self) {
        assert!(
            self.key_hash_blocks() == 1,
            "CountSketchWithL2Norm {}x{} hashes one key {} times; a precomputed hash serves one block",
            self.rows,
            self.cols,
            self.key_hash_blocks()
        );
    }

    /// Writes one counter and carries the row's accumulator with it in O(1):
    /// the old counter's [`capped_square`] leaves the sum and the new one's
    /// enters, exactly, so the accumulator stays [`row_capped_square_sum`] of
    /// the row through saturation and back.
    #[inline(always)]
    fn write_counter(&mut self, row: usize, col: usize, new_value: i64) {
        let old_value = self.counts.query_one_counter(row, col);
        crate::analytics::ops::add(1);
        self.counts[row][col] = new_value;
        self.row_l2_squared[row] += capped_square(new_value) - capped_square(old_value);
    }

    /// Seed offset this sketch hashes with; UnivMon gives each layer its own.
    pub fn seed_index(&self) -> usize {
        self.seed_index
    }

    /// Column-mask width used to slice the 128-bit hash into per-row indices.
    pub fn mask_bits(&self) -> u32 {
        self.counts.mask_bits()
    }

    /// Applies a counter delta promoted by an OctoSketch worker.
    ///
    /// The row's L2 accumulator is carried along exactly, so a parent fed only
    /// deltas reports the same `l2` as one fed the raw stream.
    pub fn apply_delta(&mut self, delta: CountSketchCellDelta) {
        let (row, col) = (delta.row as usize, delta.col as usize);
        let new_value = self.counts.query_one_counter(row, col) + delta.count as i64;
        self.write_counter(row, col, new_value);
    }

    /// Update and estimate with hash optimization.
    /// due to the limitation of seeds, use fast_insert only
    pub fn update_weighted_and_estimate(&mut self, val: &DataInput, weight: i64) -> f64 {
        let mask_bits = self.counts.mask_bits();
        let mut estimates = RowEstimates::with_capacity(self.rows);
        Self::for_each_cell(self.shape(), mask_bits, val, |row, col, sign| {
            let new_value = self.counts.query_one_counter(row, col) + sign * weight;
            self.write_counter(row, col, new_value);
            estimates.push((sign * new_value) as f64);
        });
        crate::analytics::ops::add(self.rows);
        compute_median_inline_f64(&mut estimates[..])
    }

    /// Returns the median estimate of the squared L2 norm across rows.
    pub fn l2_squared(&self) -> f64 {
        crate::analytics::ops::add(2 * self.rows);
        let mut values: RowEstimates = self.row_l2_squared.as_slice()[..self.rows]
            .iter()
            .map(|&v| clamp_to_i64(v) as f64)
            .collect();
        compute_median_inline_f64(&mut values)
    }

    /// Returns the estimated L2 norm (square root of `l2_squared`).
    pub fn l2(&self) -> f64 {
        let l2 = self.l2_squared();
        l2.sqrt()
    }

    /// Returns the frequency estimate with hash optimization.
    /// due to the limitation of seeds, use fast_insert only
    pub fn estimate(&self, val: &DataInput) -> f64 {
        let mut estimates = RowEstimates::with_capacity(self.rows);
        Self::for_each_cell(
            self.shape(),
            self.counts.mask_bits(),
            val,
            |row, col, sign| {
                estimates.push((sign * self.counts.query_one_counter(row, col)) as f64)
            },
        );
        crate::analytics::ops::add(self.rows);
        compute_median_inline_f64(&mut estimates[..])
    }

    /// Returns the frequency estimate using a precomputed hash value at
    /// `seed_index`.
    ///
    /// # Panics
    ///
    /// When the rows need more than one key hash.
    pub fn estimate_with_hash(&self, hashed_val: u128) -> f64 {
        self.assert_one_key_hash();
        let mask_bits = self.counts.mask_bits() as usize;
        let mask = (1u128 << mask_bits) - 1;
        let mut lst = RowEstimates::with_capacity(self.rows);
        let mut shift_amount = 0;
        let mut sign_bit_pos = 127;

        for i in 0..self.rows {
            let hashed = (hashed_val >> shift_amount) & mask;
            let idx = (hashed as usize) % self.cols;
            let bit = ((hashed_val >> sign_bit_pos) & 1) as i64;
            let sign_bit = -(1 - 2 * bit);
            let counter = self.counts.query_one_counter(i, idx);
            lst.push((sign_bit * counter) as f64);

            shift_amount += mask_bits;
            sign_bit_pos -= 1;
        }
        crate::analytics::ops::add(self.rows);
        compute_median_inline_f64(&mut lst[..])
    }
}

#[cfg(test)]
mod tests_count_l2_hh {
    use super::*;
    use std::collections::HashMap;

    /// The cells `key` lands in, row by row, read from the sketch after a
    /// single unit update of `key` into an empty sketch.
    fn touched_cells(
        rows: usize,
        cols: usize,
        seed_index: usize,
        key: &DataInput,
    ) -> Vec<(usize, i64)> {
        let mut sketch: CountSketchWithL2Norm =
            CountSketchWithL2Norm::with_dimensions_and_seed_index(rows, cols, seed_index);
        sketch.update_weighted(key, 1);
        (0..rows)
            .map(|row| {
                let counters = sketch.as_storage().row_slice(row);
                let col = counters
                    .iter()
                    .position(|&counter| counter != 0)
                    .expect("one cell per row is touched");
                (col, counters[col])
            })
            .collect()
    }

    /// 21 rows x (11 column bits + 1 sign bit) is past one 128-bit hash.
    /// The rows are cut into blocks of `128 / 12 = 10`; block `b` hashes at
    /// seed index `seed_index + 20 b` and slices that hash exactly as a
    /// one-hash sketch does, so block 0 is today's layout.
    #[test]
    fn rows_past_one_key_hash_draw_one_hash_per_block() {
        use crate::common::hash128_seeded;
        let (rows, cols, seed_index) = (21, 2048, 3);
        let mask_bits = cols_mask_bits(cols);
        let rows_per_hash = 128 / (mask_bits as usize + 1);
        assert_eq!(rows_per_hash, 10);
        for id in 0..200u64 {
            let key = DataInput::U64(id);
            let expected: Vec<(usize, i64)> = (0..rows)
                .map(|row| {
                    let block = row / rows_per_hash;
                    let hash = hash128_seeded(seed_index + 20 * block, &key);
                    CountSketchWithL2Norm::cell_for_row(hash, row % rows_per_hash, cols, mask_bits)
                })
                .collect();
            assert_eq!(
                touched_cells(rows, cols, seed_index, &key),
                expected,
                "key {id}"
            );
        }
    }

    /// Two rows in different hash blocks are independent: among key pairs
    /// that collide in row 0, the share that also collides in row 9 (the
    /// first row of the second block at 4096 columns) is about `1/cols`.
    #[test]
    fn rows_in_different_hash_blocks_collide_independently() {
        let (rows, cols) = (10, 4096);
        let mut by_first_row: HashMap<usize, Vec<usize>> = HashMap::new();
        let keys = 20_000u64;
        for id in 0..keys {
            let cells = touched_cells(rows, cols, 0, &DataInput::U64(id));
            by_first_row.entry(cells[0].0).or_default().push(cells[9].0);
        }
        let (mut pairs, mut both) = (0u64, 0u64);
        for cols_in_row_nine in by_first_row.values() {
            for (i, left) in cols_in_row_nine.iter().enumerate() {
                for right in &cols_in_row_nine[i + 1..] {
                    pairs += 1;
                    both += u64::from(left == right);
                }
            }
        }
        let expected = pairs as f64 / cols as f64;
        assert!(pairs > 40_000, "{pairs} colliding pairs");
        assert!(
            (both as f64) < 4.0 * expected + 10.0,
            "{both} of {pairs} pairs also collide in row 9 (expected about {expected:.1})"
        );
    }

    /// The rows' bound holds at 21 rows: over random streams the median row
    /// misses `F2` by more than `ε₂ = √(2 / (0.1 cols))` (each row's
    /// Chebyshev bound at failure 0.1) in no trial.
    #[test]
    fn wide_multi_block_l2_stays_within_the_row_bound() {
        use rand::{Rng, SeedableRng, rngs::StdRng};
        let (rows, cols) = (21, 2048);
        let f2_error = (2.0 / (0.1 * cols as f64)).sqrt();
        let mut rng = StdRng::seed_from_u64(0x5EED_0021);
        for trial in 0..100 {
            let mut sketch: CountSketchWithL2Norm =
                CountSketchWithL2Norm::with_dimensions_and_seed_index(rows, cols, 0);
            let mut f2 = 0.0f64;
            for _ in 0..2_000 {
                let weight = rng.random_range(1..=10i64);
                sketch.update_weighted(&DataInput::U64(rng.random()), weight);
                f2 += (weight * weight) as f64;
            }
            let estimate = sketch.l2_squared();
            assert!(
                (estimate - f2).abs() <= f2_error * f2,
                "trial {trial}: l2² {estimate} against F2 {f2}"
            );
        }
    }

    /// Merging two multi-block sketches with the same seeds adds their
    /// counters: the result is the sketch of the concatenated stream.
    #[test]
    fn multi_block_merge_is_the_sketch_of_both_streams() {
        let shape = |seed_index| -> CountSketchWithL2Norm {
            CountSketchWithL2Norm::with_dimensions_and_seed_index(21, 2048, seed_index)
        };
        let (mut left, mut right, mut both) = (shape(2), shape(2), shape(2));
        for id in 0..500u64 {
            let key = DataInput::U64(id);
            if id % 2 == 0 {
                left.update_weighted(&key, id as i64 + 1);
            } else {
                right.update_weighted(&key, id as i64 + 1);
            }
            both.update_weighted(&key, id as i64 + 1);
        }
        assert_eq!(left.key_hash_seeds(), right.key_hash_seeds());
        assert_eq!(left.key_hash_seeds().len(), 3);
        left.merge(&right);
        assert_eq!(left.as_storage().as_slice(), both.as_storage().as_slice());
        assert_eq!(left.l2(), both.l2());
        for id in 0..500u64 {
            assert_eq!(
                left.estimate(&DataInput::U64(id)),
                both.estimate(&DataInput::U64(id))
            );
        }
    }

    /// Sketches that hash at different seeds do not merge.
    #[test]
    #[should_panic(expected = "seed mismatch")]
    fn multi_block_merge_requires_equal_seeds() {
        let mut left: CountSketchWithL2Norm =
            CountSketchWithL2Norm::with_dimensions_and_seed_index(21, 2048, 1);
        let right: CountSketchWithL2Norm =
            CountSketchWithL2Norm::with_dimensions_and_seed_index(21, 2048, 2);
        left.merge(&right);
    }

    /// 10 x 2048 spends 120 bits and is accepted.
    #[test]
    fn count_sketch_with_l2_norm_accepts_the_widest_disjoint_geometry() {
        let sketch: CountSketchWithL2Norm =
            CountSketchWithL2Norm::with_dimensions_and_seed_index(10, 2048, 0);
        assert_eq!((sketch.rows(), sketch.cols()), (10, 2048));
    }

    #[test]
    fn count_sketch_with_l2_norm_estimates_and_l2_are_consistent() {
        let mut sketch: CountSketchWithL2Norm = CountSketchWithL2Norm::with_dimensions(3, 32);
        let key = DataInput::Str("gamma");

        let est_after_first = sketch.update_weighted_and_estimate(&key, 5);
        assert_eq!(est_after_first, 5.0);

        let est_after_second = sketch.update_weighted_and_estimate(&key, -2);
        assert_eq!(est_after_second, 3.0);

        let l2 = sketch.l2();
        assert!(l2 >= 3.0, "expected non-trivial l2, got {l2}");
    }

    #[test]
    fn count_sketch_with_l2_norm_merge_combines_frequency_vectors() {
        let mut left: CountSketchWithL2Norm = CountSketchWithL2Norm::with_dimensions(3, 32);
        let mut right: CountSketchWithL2Norm = CountSketchWithL2Norm::with_dimensions(3, 32);
        let key = DataInput::U32(42);

        left.update_weighted(&key, 4);
        assert_eq!(left.estimate(&key), 4.0);
        right.update_weighted(&key, 9);
        assert_eq!(right.estimate(&key), 9.0);

        left.merge(&right);
        assert_eq!(left.estimate(&key), 13.0);
        assert_eq!(left.l2(), 13.0);
    }

    #[test]
    fn count_sketch_with_l2_norm_round_trip_preserves_estimate_and_l2() {
        let mut sketch: CountSketchWithL2Norm =
            CountSketchWithL2Norm::with_dimensions_and_seed_index(3, 32, 7);
        let key = DataInput::Str("serialize");

        sketch.update_weighted(&key, 11);
        sketch.update_weighted(&key, -3);
        let base_est = sketch.estimate(&key);
        let base_l2 = sketch.l2();

        let encoded = sketch
            .to_asapv1()
            .expect("serialize CountSketchWithL2Norm into MessagePack");
        assert!(!encoded.is_empty(), "serialized bytes should not be empty");
        let data = encoded.clone();

        let decoded: CountSketchWithL2Norm = CountSketchWithL2Norm::from_asapv1(&data)
            .expect("deserialize CountSketchWithL2Norm from MessagePack");

        assert_eq!(sketch.rows(), decoded.rows());
        assert_eq!(sketch.cols(), decoded.cols());
        assert!(
            (decoded.estimate(&key) - base_est).abs() < f64::EPSILON,
            "estimate changed after round trip"
        );
        assert!(
            (decoded.l2() - base_l2).abs() < f64::EPSILON,
            "L2 changed after round trip"
        );
    }
}
