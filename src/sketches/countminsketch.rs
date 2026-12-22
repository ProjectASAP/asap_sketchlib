//! Count-Min Sketch implementation.
//!
//! A sub-linear space data structure for estimating frequencies of items in a
//! stream, with one-sided error bounded by the L1 norm of the stream.
//!
//! Reference:
//! - Cormode & Muthukrishnan, "An Improved Data Stream Summary: The Count-Min
//!   Sketch and its Applications," J. Algorithms 55(1), 2005.
//!   <https://www.cs.rutgers.edu/~muthu/cm-jal.pdf>

use std::marker::PhantomData;

use crate::asapv1::admission_rate::admit_all;
use crate::common::hash::check_matrix_shape;
use crate::common::structure_utils::{AdmittedRows, ToF64};
use crate::octo_delta::{
    CountMinSketchCellDelta, KeyedCountMinSketchCellDelta, OCTO_COUNT_MIN_DEFAULT_THRESHOLD,
    OCTO_MAX_PROMOTION_THRESHOLD,
};
use crate::{
    DataInput, DefaultMatrixI32, DefaultMatrixI64, DefaultMatrixI128, DefaultXxHasher, FastPath,
    FastPathHasher, FixedMatrix, MATRIX_MAX_ROWS, MatrixFastHash, MatrixStorage, NitroTarget,
    QuickMatrixI64, QuickMatrixI128, RegularPath, SketchHasher, Vector2D,
    nitro_delta_saturated_i32,
};

mod delta;
mod wire;
pub use delta::CountMinSketchDelta;
pub(crate) use wire::{CmsWireCounter, CmsWireMode};

use crate::common::structures::fixed_structure::{DEFAULT_COLS, DEFAULT_ROWS};
pub use crate::common::structures::fixed_structure::{QUICKSTART_COLS, QUICKSTART_ROWS};
const LOWER_32_MASK: u64 = (1u64 << 32) - 1;

/// A Count-Min Sketch for estimating item frequencies in a data stream.
#[derive(Clone, Debug)]
pub struct CountMinSketch<
    S: MatrixStorage = Vector2D<i32>,
    Mode = RegularPath,
    H: SketchHasher = DefaultXxHasher,
> {
    counts: S,
    _mode: PhantomData<Mode>,
    _hasher: PhantomData<H>,
    admission_rate: f64,
}

// Default Count-Min sketch for Vector2D<i32> (RegularPath).
impl Default for CountMinSketch<Vector2D<i32>, RegularPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// Default Count-Min sketch for Vector2D<i32> (FastPath).
impl Default for CountMinSketch<Vector2D<i32>, FastPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// Default Count-Min sketch for Vector2D<i64> (RegularPath).
impl Default for CountMinSketch<Vector2D<i64>, RegularPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// Default Count-Min sketch for Vector2D<i64> (FastPath).
impl Default for CountMinSketch<Vector2D<i64>, FastPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// Default Count-Min sketch for Vector2D<i128> (RegularPath).
impl Default for CountMinSketch<Vector2D<i128>, RegularPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// Default Count-Min sketch for Vector2D<i128> (FastPath).
impl Default for CountMinSketch<Vector2D<i128>, FastPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// Default Count-Min sketch for Vector2D<f64> (RegularPath and FastPath).
impl Default for CountMinSketch<Vector2D<f64>, RegularPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

impl Default for CountMinSketch<Vector2D<f64>, FastPath> {
    fn default() -> Self {
        Self::with_dimensions(DEFAULT_ROWS, DEFAULT_COLS)
    }
}

// Default Count-Min sketch for FixedMatrix (RegularPath).
impl Default for CountMinSketch<FixedMatrix, RegularPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(FixedMatrix::default())
    }
}

// Default Count-Min sketch for FixedMatrix (FastPath).
impl Default for CountMinSketch<FixedMatrix, FastPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(FixedMatrix::default())
    }
}

// Default Count-Min sketch for DefaultMatrixI32 (RegularPath).
impl Default for CountMinSketch<DefaultMatrixI32, RegularPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(DefaultMatrixI32::default())
    }
}

// Default Count-Min sketch for DefaultMatrixI32 (FastPath).
impl Default for CountMinSketch<DefaultMatrixI32, FastPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(DefaultMatrixI32::default())
    }
}

// Default Count-Min sketch for QuickMatrixI64 (RegularPath).
impl Default for CountMinSketch<QuickMatrixI64, RegularPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(QuickMatrixI64::default())
    }
}

// Default Count-Min sketch for QuickMatrixI64 (FastPath).
impl Default for CountMinSketch<QuickMatrixI64, FastPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(QuickMatrixI64::default())
    }
}

// Default Count-Min sketch for QuickMatrixI128 (RegularPath).
impl Default for CountMinSketch<QuickMatrixI128, RegularPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(QuickMatrixI128::default())
    }
}

// Default Count-Min sketch for QuickMatrixI128 (FastPath).
impl Default for CountMinSketch<QuickMatrixI128, FastPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(QuickMatrixI128::default())
    }
}

// Default Count-Min sketch for DefaultMatrixI64 (RegularPath).
impl Default for CountMinSketch<DefaultMatrixI64, RegularPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(DefaultMatrixI64::default())
    }
}

// Default Count-Min sketch for DefaultMatrixI64 (FastPath).
impl Default for CountMinSketch<DefaultMatrixI64, FastPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(DefaultMatrixI64::default())
    }
}

// Default Count-Min sketch for DefaultMatrixI128 (RegularPath).
impl Default for CountMinSketch<DefaultMatrixI128, RegularPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(DefaultMatrixI128::default())
    }
}

// Default Count-Min sketch for DefaultMatrixI128 (FastPath).
impl Default for CountMinSketch<DefaultMatrixI128, FastPath> {
    fn default() -> Self {
        CountMinSketch::from_storage(DefaultMatrixI128::default())
    }
}

// CountMinSketch constructors for Vector2D-backed storage.
impl<T, M, H: SketchHasher> CountMinSketch<Vector2D<T>, M, H>
where
    T: Copy + Default + std::ops::AddAssign,
{
    /// Creates a sketch with the requested number of rows and columns.
    ///
    /// Panics when [`CountMinSketch::check_shape`] refuses the shape.
    pub fn with_dimensions(rows: usize, cols: usize) -> Self {
        if let Err(problem) = check_matrix_shape("CMS", rows, cols) {
            panic!("{problem}");
        }
        CountMinSketch {
            counts: Vector2D::filled(rows, cols, T::default()),
            _mode: PhantomData,
            _hasher: PhantomData,
            admission_rate: admit_all(),
        }
    }
}

// Shape check; the rule is the same for every storage, path and hasher.
impl CountMinSketch {
    /// The shapes this sketch builds: both dimensions non-zero and
    /// `rows * cols` within `usize`. The constructors panic on any other
    /// shape; `to_asapv1` also needs `rows <= MATRIX_MAX_ROWS` and
    /// `cols <= u32::MAX`.
    ///
    /// ```
    /// use asap_sketchlib::CountMinSketch;
    /// assert!(CountMinSketch::check_shape(3, 64).is_ok());
    /// assert!(CountMinSketch::check_shape(0, 64).is_err());
    /// ```
    pub fn check_shape(rows: usize, cols: usize) -> Result<(), String> {
        check_matrix_shape("CMS", rows, cols)
    }
}

// Memory estimate; the size is the same for every hasher.
impl<S: MatrixStorage, Mode> CountMinSketch<S, Mode> {
    /// Bytes a sketch of `rows * cols` counters holds: [`Self::memory_bytes`]
    /// of one built with those dimensions. Defined on the default hasher, so
    /// [`CountMinF64::theoretical_memory_bytes`] needs no type parameters.
    pub fn theoretical_memory_bytes(rows: usize, cols: usize) -> usize {
        size_of::<Self>().saturating_add(
            rows.saturating_mul(cols)
                .saturating_mul(size_of::<S::Counter>()),
        )
    }
}

// Core CountMinSketch API for any storage.
impl<S: MatrixStorage, Mode, H: SketchHasher> CountMinSketch<S, Mode, H> {
    /// Creates a sketch from an existing matrix storage instance.
    ///
    /// Panics when [`Self::check_shape`] refuses the storage's shape.
    pub fn from_storage(counts: S) -> Self {
        if let Err(problem) = CountMinSketch::check_shape(counts.rows(), counts.cols()) {
            panic!("{problem}");
        }
        Self {
            counts,
            _mode: PhantomData,
            _hasher: PhantomData,
            admission_rate: admit_all(),
        }
    }

    /// Sets the probability `p` with which each update was admitted. Estimates
    /// count admitted updates alone; a consumer divides a key's frequency and a
    /// row's total by `p`.
    pub fn with_admission_rate(mut self, p: f64) -> Self {
        self.admission_rate = p;
        self
    }

    /// The probability with which each update was admitted; `1` unless set.
    pub fn admission_rate(&self) -> f64 {
        self.admission_rate
    }

    /// Number of rows in the sketch.
    #[inline(always)]
    pub fn rows(&self) -> usize {
        self.counts.rows()
    }

    /// Number of columns in the sketch.
    #[inline(always)]
    pub fn cols(&self) -> usize {
        self.counts.cols()
    }

    /// Bytes this sketch holds: the struct and its `rows * cols` counters.
    /// Exact for `Vector2D` storage.
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>() + self.rows() * self.cols() * size_of::<S::Counter>()
    }

    /// Exposes the backing matrix for inspection/testing.
    pub fn as_storage(&self) -> &S {
        &self.counts
    }

    /// Mutable access used internally for testing scenarios.
    pub fn as_storage_mut(&mut self) -> &mut S {
        &mut self.counts
    }

    /// Merges another sketch while asserting compatible dimensions and equal
    /// admission rates.
    pub fn merge(&mut self, other: &Self) {
        let self_rows = self.counts.rows();
        let self_cols = self.counts.cols();
        assert_eq!(
            (self_rows, self_cols),
            (other.counts.rows(), other.counts.cols()),
            "dimension mismatch while merging Count-Min sketches"
        );
        assert_eq!(
            self.admission_rate, other.admission_rate,
            "admission rate mismatch while merging Count-Min sketches"
        );

        for i in 0..self_rows {
            for j in 0..self_cols {
                let value = other.counts.query_one_counter(i, j);
                self.counts.increment_by_row(i, j, value);
            }
        }
    }

    /// Merges another sketch by keeping the larger of each counter pair.
    /// Correct only when the two sketches observed disjoint key sets; a shared
    /// key reads back as the larger side rather than the sum.
    pub fn merge_max(&mut self, other: &Self)
    where
        S::Counter: PartialOrd,
    {
        let self_rows = self.counts.rows();
        let self_cols = self.counts.cols();
        assert_eq!(
            (self_rows, self_cols),
            (other.counts.rows(), other.counts.cols()),
            "dimension mismatch while merging Count-Min sketches"
        );
        assert_eq!(
            self.admission_rate, other.admission_rate,
            "admission rate mismatch while merging Count-Min sketches"
        );

        for i in 0..self_rows {
            for j in 0..self_cols {
                let value = other.counts.query_one_counter(i, j);
                self.counts.update_one_counter(
                    i,
                    j,
                    |cell: &mut S::Counter, incoming: S::Counter| {
                        if incoming > *cell {
                            *cell = incoming;
                        }
                    },
                    value,
                );
            }
        }
    }
}

// DataInput adapters for the regular Count-Min update rule.
// Regular-path CountMinSketch operations. Uses PartialOrd to support both integer and f64 counters.
impl<S: MatrixStorage, H: SketchHasher> CountMinSketch<S, RegularPath, H>
where
    S::Counter: Copy + PartialOrd + From<i32> + std::ops::AddAssign,
{
    /// Inserts an observation while using the standard Count-Min minimum row update rule.
    #[inline(always)]
    pub fn update(&mut self, value: &DataInput) {
        let rows = self.counts.rows();
        let cols = self.counts.cols();
        for r in 0..rows {
            let hashed = H::hash64_seeded(r, value);
            let col = ((hashed & LOWER_32_MASK) as usize) % cols;
            self.counts.increment_by_row(r, col, S::Counter::from(1));
        }
    }

    /// Inserts observations with the given count (supports fractional weights for f64 counters).
    #[inline(always)]
    pub fn update_weighted(&mut self, value: &DataInput, weight: S::Counter) {
        let rows = self.counts.rows();
        let cols = self.counts.cols();
        for r in 0..rows {
            let hashed = H::hash64_seeded(r, value);
            let col = ((hashed & LOWER_32_MASK) as usize) % cols;
            self.counts.increment_by_row(r, col, weight);
        }
    }

    /// Inserts a batch of observations using the regular Count-Min update rule.
    #[inline(always)]
    pub fn update_batch(&mut self, values: &[DataInput]) {
        for value in values {
            self.update(value);
        }
    }

    /// Inserts a batch of observations with per-item counts.
    #[inline(always)]
    pub fn update_weighted_batch(&mut self, values: &[(DataInput, S::Counter)]) {
        for (value, many) in values {
            self.update_weighted(value, *many);
        }
    }

    /// Returns the frequency estimate for the provided value.
    #[inline(always)]
    pub fn estimate(&self, value: &DataInput) -> S::Counter {
        // Seed the running minimum from row 0's probed cell, then fold in the
        // rest. Mirrors the fast path's `fast_query_min`.
        probe_min::<S::Counter, H>(self.counts.rows(), self.counts.cols(), value, |row, col| {
            self.counts.query_one_counter(row, col)
        })
    }
}

/// Count-Min sketch with floating-point counters (no integer rounding).
pub type CountMinF64<H = DefaultXxHasher> = CountMinSketch<Vector2D<f64>, RegularPath, H>;

/// The regular-path point estimate: the minimum of the counters `value`
/// hashes to in each row, row 0's first (one code path for the owned sketch
/// and its view, so both answer alike, NaN counters included).
fn probe_min<T: PartialOrd + Copy, H: SketchHasher>(
    rows: usize,
    cols: usize,
    value: &DataInput,
    counter: impl Fn(usize, usize) -> T,
) -> T {
    let col0 = ((H::hash64_seeded(0, value) & LOWER_32_MASK) as usize) % cols;
    let mut min = counter(0, col0);
    for r in 1..rows {
        let hashed = H::hash64_seeded(r, value);
        let col = ((hashed & LOWER_32_MASK) as usize) % cols;
        let v = counter(r, col);
        if v < min {
            min = v;
        }
    }
    min
}

const CMS_VIEW_MAGIC: [u8; 4] = *b"CMV1";

/// A read-only Count-Min sketch with `f64` counters over a borrowed grid:
/// a stored sketch used in place (from [`CountMinSketch::to_view_bytes`]
/// bytes). Merges into an owned sketch as the owned sketch would; its point
/// estimates are those of the sketch it was written from (same hasher).
#[derive(Debug, Clone, Copy)]
pub struct CountMinF64View<'a> {
    rows: usize,
    cols: usize,
    admission_rate: f64,
    /// Row-major counters, `rows * cols` of them.
    grid: &'a [f64],
}

impl<'a> CountMinF64View<'a> {
    /// The view of bytes written by [`CountMinSketch::to_view_bytes`],
    /// borrowed in place; `bytes` must start 8-byte aligned.
    pub fn from_bytes(bytes: &'a [u8]) -> Result<Self, crate::views::ViewError> {
        let mut reader = crate::views::ViewReader::new(bytes, CMS_VIEW_MAGIC)?;
        let rows = reader.u64()? as usize;
        let cols = reader.u64()? as usize;
        let admission_rate = reader.f64()?;
        let cells = rows
            .checked_mul(cols)
            .ok_or_else(|| crate::views::ViewError("Count-Min grid too large".into()))?;
        let grid = reader.f64s(cells)?;
        check_matrix_shape("CMS", rows, cols)
            .map_err(|e| crate::views::ViewError(e.to_string()))?;
        crate::asapv1::admission_rate::to_key(admission_rate)
            .map_err(|e| crate::views::ViewError(format!("Count-Min {e}")))?;
        Ok(Self {
            rows,
            cols,
            admission_rate,
            grid,
        })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn cols(&self) -> usize {
        self.cols
    }

    /// An owned sketch with this view's counters.
    pub fn to_owned_sketch(&self) -> CountMinF64 {
        let mut sketch = CountMinF64::with_dimensions(self.rows, self.cols)
            .with_admission_rate(self.admission_rate);
        sketch
            .merge_view(self)
            .expect("a view merges into an empty sketch of its shape");
        sketch
    }

    /// The total update weight: every row receives each update once, so
    /// row 0's counters sum to it.
    pub fn total(&self) -> f64 {
        self.grid[..self.cols].iter().sum()
    }

    /// The point estimate of `value`, as the owned sketch answers it.
    pub fn estimate<H: SketchHasher>(&self, value: &DataInput) -> f64 {
        probe_min::<f64, H>(self.rows, self.cols, value, |row, col| {
            // One counter read, as `Vector2D::query_one_counter` counts it.
            crate::analytics::ops::add(1);
            self.grid[row * self.cols + col]
        })
    }
}

impl<H: SketchHasher> CountMinSketch<Vector2D<f64>, RegularPath, H> {
    /// This sketch in its zero-copy view layout (see [`crate::views`]):
    /// `CMV1`, version, `rows`, `cols`, `admission_rate`, then the counters
    /// `[f64; rows * cols]`, row by row.
    pub fn to_view_bytes(&self) -> Vec<u8> {
        let mut writer = crate::views::ViewWriter::new(CMS_VIEW_MAGIC);
        writer
            .u64(self.counts.rows() as u64)
            .u64(self.counts.cols() as u64)
            .f64(self.admission_rate)
            .f64s(self.counts.as_slice());
        writer.finish()
    }

    /// Merges a view into this sketch, as [`Self::merge`] merges an owned
    /// one (counter-wise sum). `Err` when the shape or admission rate
    /// differs.
    pub fn merge_view(&mut self, other: &CountMinF64View<'_>) -> Result<(), String> {
        if (self.counts.rows(), self.counts.cols()) != (other.rows, other.cols) {
            return Err("dimension mismatch while merging Count-Min sketches".into());
        }
        if self.admission_rate != other.admission_rate {
            return Err("admission rate mismatch while merging Count-Min sketches".into());
        }
        // Each cell read from the view and added in, as `Self::merge` counts
        // its reads and writes.
        crate::analytics::ops::add(2 * other.grid.len());
        for (cell, &value) in self.counts.as_mut_slice().iter_mut().zip(other.grid) {
            *cell += value;
        }
        Ok(())
    }
}

// Checked updates for f64 counters.
impl<H: SketchHasher> CountMinSketch<Vector2D<f64>, RegularPath, H> {
    /// Checks a weight [`Self::try_update_weighted`] accepts: finite and
    /// nonnegative, since a Count-Min estimate is a minimum over rows and is an
    /// upper bound only while every update adds.
    pub fn check_weight(weight: f64) -> Result<(), String> {
        if weight.is_finite() && weight >= 0.0 {
            Ok(())
        } else {
            Err(format!(
                "CMS weight {weight} must be finite and nonnegative"
            ))
        }
    }

    /// [`Self::update_weighted`] that rejects a weight [`Self::check_weight`]
    /// rejects, and an update that would carry a probed counter past
    /// `f64::MAX`. On an error the sketch is unchanged.
    pub fn try_update_weighted(&mut self, value: &DataInput, weight: f64) -> Result<(), String> {
        Self::check_weight(weight)?;
        let cols = self.counts.cols();
        let probed_cols = (0..self.counts.rows())
            .map(|r| ((H::hash64_seeded(r, value) & LOWER_32_MASK) as usize) % cols)
            .collect::<smallvec::SmallVec<[usize; MATRIX_MAX_ROWS]>>();
        for (r, &col) in probed_cols.iter().enumerate() {
            if !(self.counts.query_one_counter(r, col) + weight).is_finite() {
                return Err(format!("CMS counter overflow adding weight {weight}"));
            }
        }
        for (r, col) in probed_cols.into_iter().enumerate() {
            self.counts.increment_by_row(r, col, weight);
        }
        Ok(())
    }
}

impl<S: MatrixStorage<Counter = i32>, H: SketchHasher> CountMinSketch<S, RegularPath, H> {
    /// Inserts an observation, emitting a delta at every promotion of the
    /// default threshold `OCTO_COUNT_MIN_DEFAULT_THRESHOLD`.
    #[inline(always)]
    pub fn update_emit_delta(
        &mut self,
        value: &DataInput,
        emit: &mut impl FnMut(CountMinSketchCellDelta),
    ) {
        self.update_emit_delta_with_threshold(value, OCTO_COUNT_MIN_DEFAULT_THRESHOLD, emit);
    }

    /// Inserts an observation, emitting a delta and clearing the counter each
    /// time a row counter reaches `threshold` (OctoSketch Algorithm 1).
    #[inline(always)]
    pub fn update_emit_delta_with_threshold(
        &mut self,
        value: &DataInput,
        threshold: u32,
        emit: &mut impl FnMut(CountMinSketchCellDelta),
    ) {
        let threshold = threshold.clamp(1, OCTO_MAX_PROMOTION_THRESHOLD) as i32;
        let rows = self.counts.rows();
        let cols = self.counts.cols();
        for r in 0..rows {
            let hashed = H::hash64_seeded(r, value);
            let col = ((hashed & LOWER_32_MASK) as usize) % cols;
            self.counts.increment_by_row(r, col, 1);
            let current = self.counts.query_one_counter(r, col);
            if current >= threshold {
                emit(CountMinSketchCellDelta {
                    row: r as u32,
                    col: col as u32,
                    count: current as u32,
                });
                self.counts.update_one_counter(r, col, |c, _| *c = 0, ());
            }
        }
    }

    /// As `update_emit_delta_with_threshold`, but every delta carries the flow
    /// key so an aggregator can maintain the heavy-hitter heap that workers
    /// no longer keep.
    pub fn update_emit_keyed_delta_with_threshold(
        &mut self,
        value: &DataInput,
        threshold: u32,
        emit: &mut impl FnMut(KeyedCountMinSketchCellDelta),
    ) {
        self.update_emit_delta_with_threshold(value, threshold, &mut |delta| {
            emit(KeyedCountMinSketchCellDelta {
                key: value.to_owned_input(),
                delta,
            })
        });
    }
}

impl<S, H: SketchHasher> CountMinSketch<S, FastPath, H>
where
    S: MatrixStorage<Counter = i32> + FastPathHasher<H>,
{
    /// Inserts an observation via fast-path, emitting a delta at every
    /// promotion of the default threshold `OCTO_COUNT_MIN_DEFAULT_THRESHOLD`.
    #[inline(always)]
    pub fn update_emit_delta(
        &mut self,
        value: &DataInput,
        emit: &mut impl FnMut(CountMinSketchCellDelta),
    ) {
        self.update_emit_delta_with_threshold(value, OCTO_COUNT_MIN_DEFAULT_THRESHOLD, emit);
    }

    /// Fast-path counterpart of the regular-path threshold API.
    #[inline(always)]
    pub fn update_emit_delta_with_threshold(
        &mut self,
        value: &DataInput,
        threshold: u32,
        emit: &mut impl FnMut(CountMinSketchCellDelta),
    ) {
        let threshold = threshold.clamp(1, OCTO_MAX_PROMOTION_THRESHOLD) as i32;
        let hashed_val = <S as FastPathHasher<H>>::hash_for_matrix(&self.counts, value);
        let rows = self.counts.rows();
        let cols = self.counts.cols();
        for r in 0..rows {
            let col = hashed_val.col_for_row(r, cols);
            self.counts.increment_by_row(r, col, 1);
            let current = self.counts.query_one_counter(r, col);
            if current >= threshold {
                emit(CountMinSketchCellDelta {
                    row: r as u32,
                    col: col as u32,
                    count: current as u32,
                });
                self.counts.update_one_counter(r, col, |c, _| *c = 0, ());
            }
        }
    }

    /// Fast-path counterpart of `update_emit_keyed_delta_with_threshold`.
    pub fn update_emit_keyed_delta_with_threshold(
        &mut self,
        value: &DataInput,
        threshold: u32,
        emit: &mut impl FnMut(KeyedCountMinSketchCellDelta),
    ) {
        self.update_emit_delta_with_threshold(value, threshold, &mut |delta| {
            emit(KeyedCountMinSketchCellDelta {
                key: value.to_owned_input(),
                delta,
            })
        });
    }
}

impl<S: MatrixStorage, Mode, H: SketchHasher> CountMinSketch<S, Mode, H>
where
    S::Counter: Copy + std::ops::AddAssign + From<i32>,
{
    /// Zeroes every counter and returns the Nitro sampler to its start,
    /// keeping the shape, the allocation and the admission rate.
    pub fn clear(&mut self) {
        self.counts.reset_sampler();
        let zero = S::Counter::from(0);
        for r in 0..self.counts.rows() {
            for c in 0..self.counts.cols() {
                self.counts
                    .update_one_counter(r, c, |cell: &mut S::Counter, z| *cell = z, zero);
            }
        }
    }

    /// Total admitted update weight: row 0's counters summed in `f64`, exact below 2^53.
    pub fn total(&self) -> f64
    where
        S::Counter: ToF64,
    {
        (0..self.counts.cols())
            .map(|c| self.counts.query_one_counter(0, c).to_f64())
            .sum()
    }

    /// Applies a delta update to the sketch counters.
    pub fn apply_delta(&mut self, delta: CountMinSketchCellDelta) {
        self.counts.increment_by_row(
            delta.row as usize,
            delta.col as usize,
            S::Counter::from(delta.count as i32),
        );
    }
}

// DataInput adapters for the fast-path Count-Min update rule.
// Fast-path CountMinSketch operations using precomputed hashes. Uses PartialOrd for f64 support.
impl<S, H: SketchHasher> CountMinSketch<S, FastPath, H>
where
    S: MatrixStorage + crate::FastPathHasher<H>,
    S::Counter: Copy + PartialOrd + From<i32> + std::ops::AddAssign,
{
    /// Inserts an observation using the combined hash optimization.
    #[inline(always)]
    pub fn update(&mut self, value: &DataInput) {
        let hashed_val = <S as FastPathHasher<H>>::hash_for_matrix(&self.counts, value);
        self.counts
            .fast_insert(|a, b, _| *a += *b, S::Counter::from(1), &hashed_val);
    }

    /// Inserts observations with the given count using the fast-path hash.
    #[inline(always)]
    pub fn update_weighted(&mut self, value: &DataInput, weight: S::Counter) {
        let hashed_val = <S as FastPathHasher<H>>::hash_for_matrix(&self.counts, value);
        self.counts
            .fast_insert(|a, b, _| *a += *b, weight, &hashed_val);
    }

    /// Inserts a batch of observations using the fast-path hash.
    #[inline(always)]
    pub fn update_batch(&mut self, values: &[DataInput]) {
        for value in values {
            self.update(value);
        }
    }

    /// Inserts a batch of observations with per-item counts using the fast-path hash.
    #[inline(always)]
    pub fn update_weighted_batch(&mut self, values: &[(DataInput, S::Counter)]) {
        for (value, many) in values {
            self.update_weighted(value, *many);
        }
    }

    /// Returns the frequency estimate for the provided value.
    #[inline(always)]
    pub fn estimate(&self, value: &DataInput) -> S::Counter {
        let hashed_val = <S as FastPathHasher<H>>::hash_for_matrix(&self.counts, value);
        self.counts.fast_query_min(&hashed_val, |val, _, _| *val)
    }
}

// Core fast-path operations that operate on pre-computed hashes.
impl<S, H: SketchHasher> CountMinSketch<S, FastPath, H>
where
    S: MatrixStorage,
    S::Counter: Copy + PartialOrd + From<i32> + std::ops::AddAssign,
{
    /// Inserts an observation using the combined hash optimization.
    /// Hash value can be reused with other sketches.
    #[inline(always)]
    pub fn update_with_hash(&mut self, hashed_val: &H::HashType) {
        self.counts
            .fast_insert(|a, b, _| *a += *b, S::Counter::from(1), hashed_val);
    }

    #[inline(always)]
    /// Inserts multiple observations using a pre-computed hash value.
    pub fn update_weighted_with_hash(&mut self, hashed_val: &H::HashType, weight: S::Counter) {
        self.counts
            .fast_insert(|a, b, _| *a += *b, weight, hashed_val);
    }

    /// Inserts a batch of observations using pre-computed hash values.
    #[inline(always)]
    pub fn update_batch_with_hashes(&mut self, hashes: &[H::HashType]) {
        for hashed_val in hashes {
            self.update_with_hash(hashed_val);
        }
    }

    /// Inserts a batch of observations with per-item counts using pre-computed hash values.
    #[inline(always)]
    pub fn update_weighted_batch_with_hashes(&mut self, hashes: &[(H::HashType, S::Counter)]) {
        for (hashed_val, many) in hashes {
            self.update_weighted_with_hash(hashed_val, *many);
        }
    }

    /// Returns the frequency estimate using a pre-computed hash value.
    #[inline(always)]
    pub fn estimate_with_hash(&self, hashed_val: &H::HashType) -> S::Counter {
        self.counts.fast_query_min(hashed_val, |val, _, _| *val)
    }
}

// Nitro sampling helpers for fast-path CountMinSketch.
impl<H: SketchHasher> CountMinSketch<Vector2D<i32>, FastPath, H> {
    /// Enables Nitro sampling with the provided rate.
    pub fn enable_nitro(&mut self, sampling_rate: f64) {
        self.counts.enable_nitro(sampling_rate);
    }

    /// Enables Nitro sampling with a reproducible, seed-selected schedule.
    ///
    /// See [`crate::Nitro::with_seed`]: the unseeded path starts every
    /// sketch at the same point in the skip table, so two sketches at the same
    /// rate admit the same subset and are not independent trials.
    pub fn enable_nitro_with_seed(&mut self, sampling_rate: f64, seed: u64) {
        self.counts.enable_nitro_with_seed(sampling_rate, seed);
    }

    /// Disables Nitro sampling and resets its internal state.
    pub fn disable_nitro(&mut self) {
        self.counts.disable_nitro();
    }

    /// Inserts an observation through Nitro's per-row sampling schedule.
    ///
    /// The cells written are the ones a plain `update` would write — the hash
    /// is `FastPathHasher::hash_for_matrix` and the column is
    /// `MatrixFastHash::col_for_row`, exactly as `MatrixStorage::fast_insert`
    /// derives them, so `nitro_estimate` reads back what this wrote. The hash
    /// is computed once per observation, and the admitted rows are collected
    /// into an inline buffer, so the hot path does not allocate.
    #[inline(always)]
    pub fn nitro_update(&mut self, value: &DataInput) {
        let rows = self.counts.rows();
        let mut admitted = AdmittedRows::new();
        self.counts.nitro_mut().admit_rows(rows, &mut admitted);
        if admitted.is_empty() {
            return;
        }
        let cols = self.counts.cols();
        let hashed = <Vector2D<i32> as FastPathHasher<H>>::hash_for_matrix(&self.counts, value);
        for (row, weight) in admitted {
            let col = MatrixFastHash::col_for_row(&hashed, row, cols);
            let delta = nitro_delta_saturated_i32(weight);
            self.counts
                .update_one_counter(row, col, |a: &mut i32, b: i32| *a += b, delta);
        }
    }

    /// Returns the median estimate using a fast-path matrix hash.
    pub fn nitro_estimate(&self, value: &DataInput) -> f64 {
        let hashed_val = <Vector2D<i32> as FastPathHasher<H>>::hash_for_matrix(&self.counts, value);
        self.counts
            .fast_query_median(&hashed_val, |val, _, _| (*val) as f64)
    }
}

/// Thin wrappers to satisfy the NitroTarget trait for CountMinSketch.
// NitroTarget integration for fast-path CountMinSketch.
impl<H: SketchHasher> NitroTarget for CountMinSketch<Vector2D<i32>, FastPath, H> {
    #[inline(always)]
    fn rows(&self) -> usize {
        self.counts.rows()
    }

    #[inline(always)]
    fn update_row(&mut self, row: usize, hashed: u128, delta: u64) {
        self.counts.update_by_row(
            row,
            hashed,
            |a, b| *a += b,
            nitro_delta_saturated_i32(delta),
        );
    }

    #[inline(always)]
    fn update_sample(&mut self, value: &DataInput, delta: u64) {
        // Hash with the SAME derivation the estimator uses so both share one
        // hash domain (raw hash128_seeded bit-slicing diverges in Packed64 mode).
        let hashed = <Vector2D<i32> as FastPathHasher<H>>::hash_for_matrix(&self.counts, value);
        let cols = self.counts.cols();
        for row in 0..self.counts.rows() {
            let col = <H::HashType as MatrixFastHash>::col_for_row(&hashed, row, cols);
            self.counts.update_one_counter(
                row,
                col,
                |a, b| *a += b,
                nitro_delta_saturated_i32(delta),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{all_counter_zero_i32, counter_index};
    use crate::{DataInput, MATRIX_MAX_ROWS, hash64_seeded};
    use std::panic::catch_unwind;

    #[derive(Clone, Debug)]
    struct ShiftedSeedHasher;

    impl SketchHasher for ShiftedSeedHasher {
        type HashType = <crate::DefaultXxHasher as SketchHasher>::HashType;

        fn hash64_seeded(seed_index: usize, key: &DataInput) -> u64 {
            crate::DefaultXxHasher::hash64_seeded(seed_index + 7, key)
        }
        fn hash128_seeded(seed_index: usize, key: &DataInput) -> u128 {
            crate::DefaultXxHasher::hash128_seeded(seed_index + 7, key)
        }
        fn hash64_seeded_owned(seed_index: usize, key: &crate::OwnedDataInput) -> u64 {
            crate::DefaultXxHasher::hash64_seeded_owned(seed_index + 7, key)
        }
        fn hash128_seeded_owned(seed_index: usize, key: &crate::OwnedDataInput) -> u128 {
            crate::DefaultXxHasher::hash128_seeded_owned(seed_index + 7, key)
        }
        fn hash_for_matrix_seeded(
            seed_index: usize,
            rows: usize,
            cols: usize,
            key: &DataInput,
        ) -> Self::HashType {
            crate::DefaultXxHasher::hash_for_matrix_seeded(seed_index + 7, rows, cols, key)
        }
    }

    /// The emit-delta path writes the cells `update` and `estimate` read, under
    /// any hasher.
    #[test]
    fn emit_delta_writes_the_cells_of_the_sketch_hasher() {
        type Sketch = CountMinSketch<Vector2D<i32>, RegularPath, ShiftedSeedHasher>;
        let key = DataInput::U64(42);
        let mut sketch = Sketch::with_dimensions(4, 64);
        for _ in 0..5 {
            sketch.update_emit_delta_with_threshold(&key, 1000, &mut |_| {});
        }
        assert_eq!(sketch.estimate(&key), 5);
    }

    /// `with_dimensions` and `from_storage` panic on both paths exactly when
    /// `check_shape` refuses the shape: a zero dimension or a counter count
    /// past `usize`. Any row count builds.
    #[test]
    fn constructors_panic_exactly_when_check_shape_refuses() {
        type Regular = CountMinSketch<Vector2D<i64>, RegularPath>;
        type Fast = CountMinSketch<Vector2D<i64>, FastPath>;
        for (rows, cols) in [
            (0, 8),
            (1, 0),
            (1, 1),
            (3, 64),
            (MATRIX_MAX_ROWS, 7),
            (MATRIX_MAX_ROWS + 1, 7),
            (2 * MATRIX_MAX_ROWS, 64),
        ] {
            let accepted = CountMinSketch::check_shape(rows, cols).is_ok();
            assert_eq!(accepted, rows >= 1 && cols >= 1);
            let shape = format!("{rows}x{cols}");
            assert_eq!(
                catch_unwind(|| Regular::with_dimensions(rows, cols)).is_ok(),
                accepted,
                "{shape}"
            );
            assert_eq!(
                catch_unwind(|| Fast::with_dimensions(rows, cols)).is_ok(),
                accepted,
                "{shape}"
            );
            let storage = || Vector2D::filled(rows, cols, 0i64);
            assert_eq!(
                catch_unwind(|| Regular::from_storage(storage())).is_ok(),
                accepted,
                "{shape}"
            );
            assert_eq!(
                catch_unwind(|| Fast::from_storage(storage())).is_ok(),
                accepted,
                "{shape}"
            );
        }
        let problem = CountMinSketch::check_shape(2, usize::MAX).expect_err("overflow");
        assert!(problem.contains("overflow usize"), "got {problem}");
        assert!(catch_unwind(|| Regular::with_dimensions(2, usize::MAX)).is_err());
    }

    /// `clear` returns the Nitro sampler to its start: a cleared sketch fed
    /// more updates equals a fresh one fed only those.
    #[test]
    fn clear_restarts_the_nitro_sampler() {
        for (rate, seed) in [(0.3, None), (0.25, Some(11u64))] {
            let build = || {
                let mut sketch = CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(5, 128);
                match seed {
                    Some(seed) => sketch.enable_nitro_with_seed(rate, seed),
                    None => sketch.enable_nitro(rate),
                }
                sketch
            };
            let mut cleared = build();
            for i in 0..3_000u64 {
                cleared.nitro_update(&DataInput::U64(i % 97));
            }
            cleared.clear();
            let mut fresh = build();
            for i in 0..3_000u64 {
                let key = DataInput::U64(i.wrapping_mul(31) % 211);
                cleared.nitro_update(&key);
                fresh.nitro_update(&key);
            }
            assert_eq!(
                cleared.as_storage().as_slice(),
                fresh.as_storage().as_slice(),
                "rate {rate}, seed {seed:?}"
            );
        }
    }

    /// `clear` zeroes every counter and keeps the shape and admission rate; a
    /// cleared sketch then counts like a new one.
    #[test]
    fn clear_zeroes_the_counters_and_keeps_the_shape() {
        let mut sketch = CountMinSketch::<Vector2D<i64>, FastPath>::with_dimensions(4, 64)
            .with_admission_rate(0.5);
        for i in 0..1_000u64 {
            sketch.update(&DataInput::U64(i % 37));
        }
        sketch.clear();
        assert_eq!((sketch.rows(), sketch.cols()), (4, 64));
        assert_eq!(sketch.admission_rate(), 0.5);
        assert!(sketch.as_storage().as_slice().iter().all(|&c| c == 0));
        sketch.update(&DataInput::U64(5));
        let mut fresh = CountMinSketch::<Vector2D<i64>, FastPath>::with_dimensions(4, 64);
        fresh.update(&DataInput::U64(5));
        assert_eq!(
            sketch.as_storage().as_slice(),
            fresh.as_storage().as_slice()
        );
    }

    #[test]
    fn countmin_update_emit_delta_emits_at_threshold_and_resets_period() {
        let mut sketch = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(3, 64);
        let key = DataInput::U64(42);
        let mut deltas: Vec<CountMinSketchCellDelta> = Vec::new();

        for _ in 0..(OCTO_COUNT_MIN_DEFAULT_THRESHOLD - 1) {
            sketch.update_emit_delta(&key, &mut |d| deltas.push(d));
        }
        assert!(
            deltas.is_empty(),
            "regular CMS worker path should not emit before threshold"
        );

        sketch.update_emit_delta(&key, &mut |d| deltas.push(d));
        assert_eq!(
            deltas.len(),
            3,
            "should emit one delta per row at threshold"
        );
        assert!(
            deltas
                .iter()
                .all(|d| d.count == OCTO_COUNT_MIN_DEFAULT_THRESHOLD)
        );

        for _ in 0..(OCTO_COUNT_MIN_DEFAULT_THRESHOLD - 1) {
            sketch.update_emit_delta(&key, &mut |d| deltas.push(d));
        }
        assert_eq!(deltas.len(), 3, "no second emission before next threshold");
        sketch.update_emit_delta(&key, &mut |d| deltas.push(d));
        assert_eq!(deltas.len(), 6, "should emit again on next threshold");
    }

    #[test]
    fn countmin_apply_delta_increments_parent_counter() {
        let mut parent = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(3, 64);
        let delta = CountMinSketchCellDelta {
            row: 1,
            col: 5,
            count: OCTO_COUNT_MIN_DEFAULT_THRESHOLD,
        };
        parent.apply_delta(delta);
        assert_eq!(
            parent.as_storage().query_one_counter(1, 5),
            OCTO_COUNT_MIN_DEFAULT_THRESHOLD as i32
        );
    }

    // test for dimension of CMS after initialization
    #[test]
    fn dimension_test() {
        // test default sketch dimension
        let cm = CountMinSketch::<Vector2D<i32>, RegularPath>::default();
        assert_eq!(cm.rows(), 3);
        assert_eq!(cm.cols(), 4096);
        let storage = cm.as_storage();
        all_counter_zero_i32(storage);

        // test for custom dimension size
        let cm_customize = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(3, 17);
        assert_eq!(cm_customize.rows(), 3);
        assert_eq!(cm_customize.cols(), 17);

        let storage_customize = cm_customize.as_storage();
        all_counter_zero_i32(storage_customize);
    }

    #[test]
    fn fast_path_update_same_estimate() {
        let mut slow = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(3, 64);
        let mut fast = CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 64);

        let keys = vec![
            DataInput::Str("alpha"),
            DataInput::Str("beta"),
            DataInput::Str("gamma"),
            DataInput::Str("delta"),
            DataInput::Str("epsilon"),
        ];

        for key in &keys {
            slow.update(key);
            fast.update(key);
        }

        for key in &keys {
            assert_eq!(
                slow.estimate(key),
                fast.estimate(key),
                "fast path should match standard insert for key {key:?}"
            );
        }
    }

    #[test]
    fn estimate_does_not_clamp_i64_counts_above_i32_max() {
        let mut sk = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(3, 64);
        let key = DataInput::Str("pkt_len");
        let count: i64 = 35_000_000_000; // ~35 billion, well past i32::MAX

        sk.update_weighted(&key, count);

        let est = sk.estimate(&key);
        assert!(
            est >= count,
            "estimate {est} should be at least the true count {count}, not clamped"
        );
        assert_ne!(est, i32::MAX as i64, "estimate must not clamp to i32::MAX");
    }

    #[test]
    fn merge_adds_counters_element_wise() {
        let mut left = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(2, 32);
        let mut right = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(2, 32);
        let key = DataInput::Str("delta");

        left.update(&key);
        right.update(&key);
        right.update(&key);

        let left_indices: Vec<_> = (0..left.rows())
            .map(|row| counter_index(row, &key, left.cols()))
            .collect();

        left.merge(&right);

        for (row, idx) in left_indices.into_iter().enumerate() {
            assert_eq!(left.as_storage().query_one_counter(row, idx), 3);
        }
    }

    /// `total` is the summed update weight on both paths and adds under merge.
    #[test]
    fn total_sums_the_update_weight() {
        let mut regular = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(3, 16);
        let mut fast = CountMinSketch::<Vector2D<i64>, FastPath>::with_dimensions(3, 16);
        assert_eq!(regular.total(), 0.0);
        for i in 0..100u64 {
            regular.update(&DataInput::U64(i % 7));
            fast.update(&DataInput::U64(i % 7));
        }
        regular.update_weighted(&DataInput::U64(3), 25);
        fast.update_weighted(&DataInput::U64(3), 25);
        assert_eq!(regular.total(), 125.0);
        assert_eq!(fast.total(), 125.0);

        let mut other = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(3, 16);
        other.update_weighted(&DataInput::Str("x"), 10);
        regular.merge(&other);
        assert_eq!(regular.total(), 135.0);

        let mut f64_sketch: CountMinF64 = CountMinF64::with_dimensions(2, 8);
        f64_sketch.update_weighted(&DataInput::U64(1), 0.5);
        f64_sketch.update_weighted(&DataInput::U64(2), 1.25);
        assert_eq!(f64_sketch.total(), 1.75);

        let mut narrow = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(1, 4);
        for c in 0..4 {
            narrow.as_storage_mut().increment_by_row(0, c, i32::MAX);
        }
        assert_eq!(narrow.total(), 4.0 * i32::MAX as f64);
    }

    #[test]
    #[should_panic(expected = "dimension mismatch while merging Count-Min sketches")]
    fn merge_requires_matching_dimensions() {
        let mut left = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(2, 32);
        let right = CountMinSketch::<Vector2D<i32>, RegularPath>::with_dimensions(3, 32);
        left.merge(&right);
    }

    #[test]
    fn cm_regular_path_correctness() {
        let mut sk = CountMinSketch::<Vector2D<i32>, RegularPath>::default();
        // Insert values 0..9 once using the regular path.
        for i in 0..10 {
            sk.update(&DataInput::I32(i));
        }

        // Build the expected counter array by mirroring the regular-path hashing logic.
        let storage = sk.as_storage();
        let rows = storage.rows();
        let cols = storage.cols();
        let mut expected_once = vec![0_i32; rows * cols];
        for i in 0..10 {
            let value = DataInput::I32(i);
            for r in 0..rows {
                let hashed = hash64_seeded(r, &value);
                let col = ((hashed & LOWER_32_MASK) as usize) % cols;
                let idx = r * cols + col;
                expected_once[idx] += 1;
            }
        }
        // All counters should match the expected single-pass values.
        assert_eq!(storage.as_slice(), expected_once.as_slice());

        // Insert the same values again; counters should double.
        for i in 0..10 {
            sk.update(&DataInput::I32(i));
        }
        let expected_twice: Vec<i32> = expected_once.iter().map(|v| v * 2).collect();
        assert_eq!(sk.as_storage().as_slice(), expected_twice.as_slice());

        // Estimates for inserted keys should be exactly 2.
        for i in 0..10 {
            assert_eq!(
                sk.estimate(&DataInput::I32(i)),
                2,
                "estimate for {i} should be 2, but get {}",
                sk.estimate(&DataInput::I32(i))
            )
        }
    }

    #[test]
    fn cm_fast_path_correctness() {
        let mut sk = CountMinSketch::<Vector2D<i32>, FastPath>::default();
        for i in 0..10 {
            sk.update(&DataInput::I32(i));
        }

        let storage = sk.as_storage();
        let rows = storage.rows();
        let cols = storage.cols();
        let mask_bits = storage.mask_bits();
        let mask = (1u64 << mask_bits) - 1;
        let mut expected_once = vec![0_i32; rows * cols];

        for i in 0..10 {
            let value = DataInput::I32(i);
            let hash = hash64_seeded(0, &value);
            for row in 0..rows {
                let hashed = (hash >> (mask_bits as usize * row)) & mask;
                let col = (hashed as usize) % cols;
                let idx = row * cols + col;
                expected_once[idx] += 1;
            }
        }

        assert_eq!(storage.as_slice(), expected_once.as_slice());
    }
}
