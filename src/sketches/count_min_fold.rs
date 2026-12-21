//! Folding Count-Min Sketch (CountMinSketchFold)
//!
//! A memory-efficient CMS variant for sub-window aggregation. Instead of
//! allocating the full W columns required by the final merged query, each
//! sub-window uses only W/2^k physical columns (where k is the fold level).
//!
//! Cells lazily expand: a cell starts as [`FoldCell::Empty`], becomes
//! [`FoldCell::Single`] on the first insert, and only upgrades to
//! [`FoldCell::Collided`] when a *second distinct* `full_col` actually
//! collides into the same physical column. This ensures zero overhead for
//! non-colliding cells.
//!
//! When sub-window sketches are merged, columns are progressively "unfolded"
//! until reaching the full CMS resolution. Folding introduces **zero**
//! additional approximation error — the accuracy is identical to a full-width
//! CMS with W columns.

use crate::{DataInput, DefaultXxHasher, SketchHasher, TopKHeap};
use std::marker::PhantomData;

const LOWER_32_MASK: u64 = (1u64 << 32) - 1;

/// The widest `full_cols`, since a full column is stored as `u16`.
pub const MAX_FULL_COLS: usize = 1 << 16;

// ---------------------------------------------------------------------------
// FoldEntry / FoldCell
// ---------------------------------------------------------------------------

/// A single tagged counter in a folded cell.
#[derive(Clone, Debug)]
pub struct FoldEntry {
    /// Column index in the target full-width CMS (permanent address).
    pub full_col: u16,
    /// Accumulated counter value.
    pub count: i64,
}

/// Cell in a CountMinSketchFold. Lazily expands only when a real column collision occurs.
///
/// - `Empty`    — no key has hashed to this physical column yet (zero memory).
/// - `Single`   — exactly one `full_col` present (no heap allocation).
/// - `Collided` — two or more distinct `full_col` values share this physical
///   column; entries are stored in a `Vec`.
#[derive(Clone, Debug, Default)]
pub enum FoldCell {
    /// Cell with no stored entries.
    #[default]
    Empty,
    /// Cell holding one `(full_col, count)` pair inline.
    Single {
        /// Full-width column stored inline.
        full_col: u16,
        /// Counter value stored inline.
        count: i64,
    },
    /// Cell holding multiple colliding entries.
    Collided(Vec<FoldEntry>),
}

impl FoldCell {
    /// Insert `delta` for the given `full_col`. Upgrades the cell
    /// representation only when a genuine collision is detected.
    #[inline]
    pub fn add(&mut self, full_col: u16, delta: i64) {
        crate::analytics::ops::add(1);
        match self {
            FoldCell::Empty => {
                *self = FoldCell::Single {
                    full_col,
                    count: delta,
                };
            }
            FoldCell::Single {
                full_col: existing_col,
                count,
            } => {
                if *existing_col == full_col {
                    *count += delta;
                } else {
                    // Real collision — upgrade to Collided.
                    crate::analytics::ops::add(2);
                    let existing = FoldEntry {
                        full_col: *existing_col,
                        count: *count,
                    };
                    let new_entry = FoldEntry {
                        full_col,
                        count: delta,
                    };
                    *self = FoldCell::Collided(vec![existing, new_entry]);
                }
            }
            FoldCell::Collided(entries) => {
                for entry in entries.iter_mut() {
                    crate::analytics::ops::add(1);
                    if entry.full_col == full_col {
                        entry.count += delta;
                        return;
                    }
                }
                crate::analytics::ops::add(1);
                entries.push(FoldEntry {
                    full_col,
                    count: delta,
                });
            }
        }
    }

    /// Look up the counter for a specific `full_col`. Returns 0 when absent.
    #[inline]
    pub fn get(&self, full_col: u16) -> i64 {
        crate::analytics::ops::add(1);
        match self {
            FoldCell::Empty => 0,
            FoldCell::Single {
                full_col: col,
                count,
            } => {
                if *col == full_col {
                    *count
                } else {
                    0
                }
            }
            FoldCell::Collided(entries) => {
                for entry in entries {
                    crate::analytics::ops::add(1);
                    if entry.full_col == full_col {
                        return entry.count;
                    }
                }
                0
            }
        }
    }

    /// Merge another cell's entries into this cell (same fold level).
    pub fn merge_from(&mut self, other: &FoldCell) {
        crate::analytics::ops::add(1);
        match other {
            FoldCell::Empty => {}
            FoldCell::Single { full_col, count } => {
                self.add(*full_col, *count);
            }
            FoldCell::Collided(entries) => {
                for entry in entries {
                    crate::analytics::ops::add(1);
                    self.add(entry.full_col, entry.count);
                }
            }
        }
    }

    /// Returns the number of distinct `full_col` entries stored in this cell.
    pub fn entry_count(&self) -> usize {
        match self {
            FoldCell::Empty => 0,
            FoldCell::Single { .. } => 1,
            FoldCell::Collided(entries) => entries.len(),
        }
    }

    /// Returns true if no entries are stored.
    pub fn is_empty(&self) -> bool {
        matches!(self, FoldCell::Empty)
    }

    /// Bytes this cell's entry list holds outside the cell.
    pub(crate) fn list_bytes(&self) -> usize {
        match self {
            FoldCell::Collided(entries) => entries.capacity() * size_of::<FoldEntry>(),
            _ => 0,
        }
    }

    /// Iterate over all `(full_col, count)` pairs in this cell.
    pub fn iter(&self) -> FoldCellIter<'_> {
        match self {
            FoldCell::Empty => FoldCellIter::Empty,
            FoldCell::Single { full_col, count } => FoldCellIter::Single(Some((*full_col, *count))),
            FoldCell::Collided(entries) => FoldCellIter::Multi(entries.iter()),
        }
    }
}

/// Iterator over `(full_col, count)` pairs in a [`FoldCell`].
pub enum FoldCellIter<'a> {
    /// Iterator over an empty cell.
    Empty,
    /// Iterator over a single inline entry.
    Single(Option<(u16, i64)>),
    /// Iterator over multiple stored entries.
    Multi(std::slice::Iter<'a, FoldEntry>),
}

impl<'a> Iterator for FoldCellIter<'a> {
    type Item = (u16, i64);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            FoldCellIter::Empty => None,
            FoldCellIter::Single(opt) => opt.take(),
            FoldCellIter::Multi(iter) => iter.next().map(|e| (e.full_col, e.count)),
        }
    }
}

// ---------------------------------------------------------------------------
// CountMinSketchFold
// ---------------------------------------------------------------------------

/// Folding Count-Min Sketch.
///
/// A sub-window CMS that uses `full_cols / 2^fold_level` physical columns.
/// Each physical cell lazily tracks which full-CMS column(s) it holds,
/// expanding only on real collisions. When sub-windows are merged the columns
/// are "unfolded" back towards the full-width CMS.
#[derive(Clone, Debug)]
pub struct CountMinSketchFold<H: SketchHasher = DefaultXxHasher> {
    /// Number of hash functions (rows). Same across all fold levels.
    rows: usize,
    /// Number of physical columns = `full_cols >> fold_level`.
    fold_cols: usize,
    /// Target full-width CMS column count (invariant across merges).
    full_cols: usize,
    /// Folding level: 0 = full-width CMS, k = folded by 2^k.
    fold_level: u32,
    /// Flat storage: `cells[row * fold_cols + col]`.
    cells: Vec<FoldCell>,
    /// Top-K heavy-hitter tracking heap.
    heap: TopKHeap,
    _hasher: PhantomData<H>,
}

impl<H: SketchHasher> CountMinSketchFold<H> {
    // -- Construction -------------------------------------------------------

    /// Creates a new CountMinSketchFold.
    ///
    /// * `rows`      — number of hash functions (typically 3–5).
    /// * `full_cols`  — target full-width CMS column count (must be power of 2).
    /// * `fold_level` — folding depth; physical columns = `full_cols / 2^fold_level`.
    /// * `top_k`      — capacity of the heavy-hitter heap.
    ///
    /// # Panics
    ///
    /// Panics if `full_cols` is not a power of two, is above 65536, or
    /// `fold_level` is too large.
    pub fn new(rows: usize, full_cols: usize, fold_level: u32, heap_size: usize) -> Self {
        assert!(
            full_cols.is_power_of_two(),
            "full_cols must be a power of two, got {full_cols}"
        );
        assert!(
            full_cols <= MAX_FULL_COLS,
            "full_cols must be at most {MAX_FULL_COLS}, got {full_cols}"
        );
        assert!(
            fold_level <= full_cols.trailing_zeros(),
            "fold_level {fold_level} too large for full_cols {full_cols}"
        );

        let fold_cols = full_cols >> fold_level;
        let total_cells = rows * fold_cols;
        let cells = vec![FoldCell::Empty; total_cells];

        CountMinSketchFold {
            rows,
            fold_cols,
            full_cols,
            fold_level,
            cells,
            heap: TopKHeap::new(heap_size),
            _hasher: PhantomData,
        }
    }

    /// Creates a CountMinSketchFold equivalent to a full-width CMS (fold_level = 0).
    pub fn unfolded(rows: usize, full_cols: usize, heap_size: usize) -> Self {
        Self::new(rows, full_cols, 0, heap_size)
    }

    // -- Accessors ----------------------------------------------------------

    #[inline(always)]
    /// Returns the number of sketch rows.
    pub fn rows(&self) -> usize {
        self.rows
    }

    #[inline(always)]
    /// Returns the number of physical folded columns.
    pub fn fold_cols(&self) -> usize {
        self.fold_cols
    }

    #[inline(always)]
    /// Returns the target full-width column count.
    pub fn full_cols(&self) -> usize {
        self.full_cols
    }

    #[inline(always)]
    /// Returns the current folding depth.
    pub fn fold_level(&self) -> u32 {
        self.fold_level
    }

    /// Returns a reference to the internal cell grid.
    pub fn cells(&self) -> &[FoldCell] {
        &self.cells
    }

    /// Returns a reference to the heavy-hitter heap.
    pub fn heap(&self) -> &TopKHeap {
        &self.heap
    }

    /// Returns a mutable reference to the heavy-hitter heap.
    pub fn heap_mut(&mut self) -> &mut TopKHeap {
        &mut self.heap
    }

    /// Returns the cell at `(row, fold_col)`.
    #[inline(always)]
    pub fn cell(&self, row: usize, fold_col: usize) -> &FoldCell {
        &self.cells[row * self.fold_cols + fold_col]
    }

    /// Bytes this sketch holds: the struct, the allocated cells, the entry
    /// lists of collided cells and [`TopKHeap::memory_bytes`].
    pub fn memory_bytes(&self) -> usize {
        let lists: usize = self.cells.iter().map(FoldCell::list_bytes).sum();
        size_of::<Self>() - size_of::<TopKHeap>()
            + self.cells.capacity() * size_of::<FoldCell>()
            + lists
            + self.heap.memory_bytes()
    }

    /// Total number of `(full_col, count)` entries across all cells.
    pub fn total_entries(&self) -> usize {
        self.cells.iter().map(|c| c.entry_count()).sum()
    }

    /// Number of cells that contain more than one entry (real collisions).
    pub fn collided_cells(&self) -> usize {
        self.cells.iter().filter(|c| c.entry_count() > 1).count()
    }

    // -- Hashing helpers ----------------------------------------------------

    /// Compute the full-width column for `(row, key)`.
    #[inline(always)]
    fn full_col_for(&self, row: usize, key: &DataInput) -> u16 {
        let hashed = H::hash64_seeded(row, key);
        ((hashed & LOWER_32_MASK) as usize % self.full_cols) as u16
    }

    /// Compute the physical (folded) column from a full column.
    #[inline(always)]
    fn fold_col_of(&self, full_col: u16) -> usize {
        (full_col as usize) & (self.fold_cols - 1)
    }

    // -- Insert -------------------------------------------------------------

    /// Insert `key` with count `delta`.
    pub fn update_weighted(&mut self, key: &DataInput, weight: i64) {
        for r in 0..self.rows {
            let full_col = self.full_col_for(r, key);
            let fc = self.fold_col_of(full_col);
            self.cells[r * self.fold_cols + fc].add(full_col, weight);
        }
        // Update top-k heap with current estimate.
        let est = self.estimate(key);
        self.heap.update(key, est);
    }

    /// Insert `key` once (delta = 1).
    #[inline]
    pub fn update(&mut self, key: &DataInput) {
        self.update_weighted(key, 1);
    }

    // -- Point Query --------------------------------------------------------

    /// Returns the CMS frequency estimate for `key` (minimum across rows).
    pub fn estimate(&self, key: &DataInput) -> i64 {
        let mut min_count = i64::MAX;
        for r in 0..self.rows {
            let full_col = self.full_col_for(r, key);
            let fc = self.fold_col_of(full_col);
            let row_count = self.cells[r * self.fold_cols + fc].get(full_col);
            if row_count < min_count {
                min_count = row_count;
            }
        }
        min_count
    }

    // -- Same-level merge ---------------------------------------------------

    /// Merge `other` into `self` without unfolding. Both must share the same
    /// `full_cols`, `rows`, and `fold_level`.
    ///
    /// After merging, the top-k heap is reconciled by re-querying all heap
    /// items from both sources against the merged sketch.
    pub fn merge_same_level(&mut self, other: &CountMinSketchFold<H>) {
        assert_eq!(self.rows, other.rows, "row count mismatch");
        assert_eq!(self.full_cols, other.full_cols, "full_cols mismatch");
        assert_eq!(self.fold_level, other.fold_level, "fold_level mismatch");
        assert_eq!(self.fold_cols, other.fold_cols, "fold_cols mismatch");

        for idx in 0..self.cells.len() {
            self.cells[idx].merge_from(&other.cells[idx]);
        }

        self.reconcile_heap_from(other);
    }

    // -- Scatter helper -----------------------------------------------------

    /// Scatter all entries from `self` into a pre-allocated `target` sketch at
    /// any lower (or equal) fold level. Zero cloning — borrows only.
    ///
    /// The scatter formula `new_fc = full_col & (target.fold_cols - 1)` works
    /// for any source-to-target level jump in a single pass because every
    /// `FoldCell` entry carries its permanent `full_col` address.
    fn scatter_into(&self, target: &mut CountMinSketchFold<H>) {
        debug_assert_eq!(self.rows, target.rows);
        debug_assert_eq!(self.full_cols, target.full_cols);
        debug_assert!(target.fold_level <= self.fold_level);

        let target_fold_cols = target.fold_cols;
        for r in 0..self.rows {
            let src_row_off = r * self.fold_cols;
            let dst_row_off = r * target_fold_cols;
            for c in 0..self.fold_cols {
                let cell = &self.cells[src_row_off + c];
                let listed = match cell {
                    FoldCell::Collided(entries) => entries.len(),
                    _ => 0,
                };
                crate::analytics::ops::add(1 + listed);
                for (full_col, count) in cell.iter() {
                    let new_fc = (full_col as usize) & (target_fold_cols - 1);
                    target.cells[dst_row_off + new_fc].add(full_col, count);
                }
            }
        }
    }

    // -- Unfold merge -------------------------------------------------------

    /// Merge two **same-level** CountMinSketchFold sketches into a new sketch one fold
    /// level lower (doubled physical columns).
    ///
    /// Both `a` and `b` must be at fold level k > 0. The result is at level k-1.
    pub fn unfold_merge(
        a: &CountMinSketchFold<H>,
        b: &CountMinSketchFold<H>,
    ) -> CountMinSketchFold<H> {
        assert_eq!(a.rows, b.rows, "row count mismatch");
        assert_eq!(a.full_cols, b.full_cols, "full_cols mismatch");
        assert_eq!(a.fold_level, b.fold_level, "fold_level mismatch");
        assert!(a.fold_level > 0, "cannot unfold from fold_level 0");

        let new_level = a.fold_level - 1;
        let new_fold_cols = a.full_cols >> new_level;
        let heap_k = a.heap.capacity().max(b.heap.capacity());

        let mut result = CountMinSketchFold {
            rows: a.rows,
            fold_cols: new_fold_cols,
            full_cols: a.full_cols,
            fold_level: new_level,
            cells: {
                crate::analytics::ops::add(a.rows * new_fold_cols);
                vec![FoldCell::Empty; a.rows * new_fold_cols]
            },
            heap: TopKHeap::new(heap_k),
            _hasher: PhantomData,
        };

        // Single-pass scatter from both sources into the wider grid.
        a.scatter_into(&mut result);
        b.scatter_into(&mut result);

        // Reconcile top-k heaps from both sources.
        for source in [a, b] {
            for item in source.heap.heap() {
                let key_ref = item.key.as_data_input();
                let est = result.estimate(&key_ref);
                result.heap.update(&key_ref, est);
            }
        }

        result
    }

    /// Fully unfold a CountMinSketchFold to fold_level 0 (equivalent to a standard CMS).
    /// If already at level 0 this returns a clone.
    pub fn unfold_full(&self) -> CountMinSketchFold<H> {
        self.unfold_to(0)
    }

    // -- Hierarchical merge -------------------------------------------------

    /// Unfold `self` down to the target fold level (must be <= current level).
    /// If already at the target level, returns a clone.
    ///
    /// Single-pass scatter: 1 allocation, 1 pass — regardless of how many
    /// levels are skipped.
    pub fn unfold_to(&self, target_level: u32) -> CountMinSketchFold<H> {
        assert!(
            target_level <= self.fold_level,
            "target_level {target_level} > current fold_level {}",
            self.fold_level
        );
        if target_level == self.fold_level {
            return self.clone();
        }

        let new_fold_cols = self.full_cols >> target_level;
        let mut result = CountMinSketchFold {
            rows: self.rows,
            fold_cols: new_fold_cols,
            full_cols: self.full_cols,
            fold_level: target_level,
            cells: {
                crate::analytics::ops::add(self.rows * new_fold_cols);
                vec![FoldCell::Empty; self.rows * new_fold_cols]
            },
            heap: TopKHeap::new(self.heap.capacity()),
            _hasher: PhantomData,
        };

        self.scatter_into(&mut result);

        // Reconcile heap.
        for item in self.heap.heap() {
            let key_ref = item.key.as_data_input();
            let est = result.estimate(&key_ref);
            result.heap.update(&key_ref, est);
        }

        result
    }

    // -- N-way hierarchical merge -------------------------------------------

    /// Merge a sequence of CountMinSketchFold sketches into a single level-0 sketch.
    ///
    /// Allocates one level-0 result and scatters all N inputs directly into
    /// it. **0 clones, 1 allocation, N scatter passes.** Handles mixed fold
    /// levels — each source is scattered from whatever level it is at.
    pub fn hierarchical_merge(sketches: &[CountMinSketchFold<H>]) -> CountMinSketchFold<H> {
        assert!(!sketches.is_empty(), "need at least one sketch to merge");
        if sketches.len() == 1 {
            return sketches[0].unfold_to(0);
        }

        let rows = sketches[0].rows;
        let full_cols = sketches[0].full_cols;
        let heap_k = sketches.iter().map(|s| s.heap.capacity()).max().unwrap();

        let mut result = CountMinSketchFold {
            rows,
            fold_cols: full_cols,
            full_cols,
            fold_level: 0,
            cells: {
                crate::analytics::ops::add(rows * full_cols);
                vec![FoldCell::Empty; rows * full_cols]
            },
            heap: TopKHeap::new(heap_k),
            _hasher: PhantomData,
        };

        for sk in sketches {
            assert_eq!(sk.rows, rows, "row count mismatch");
            assert_eq!(sk.full_cols, full_cols, "full_cols mismatch");
            sk.scatter_into(&mut result);
        }

        // Reconcile heaps from all sources.
        for sk in sketches {
            for item in sk.heap.heap() {
                let key_ref = item.key.as_data_input();
                let est = result.estimate(&key_ref);
                result.heap.update(&key_ref, est);
            }
        }

        result
    }

    // -- Conversion ---------------------------------------------------------

    /// Extract the flat i64 counter array equivalent to a standard CMS.
    ///
    /// Returns a `rows × full_cols` row-major vector where each element is
    /// the accumulated count for that `(row, full_col)` cell.
    ///
    /// Works at *any* fold level — the full_col stored in each entry maps
    /// directly to the output position.
    pub fn to_flat_counters(&self) -> Vec<i64> {
        let mut out = vec![0i64; self.rows * self.full_cols];
        for r in 0..self.rows {
            for c in 0..self.fold_cols {
                let cell = &self.cells[r * self.fold_cols + c];
                for (full_col, count) in cell.iter() {
                    out[r * self.full_cols + full_col as usize] += count;
                }
            }
        }
        out
    }

    // -- Clear --------------------------------------------------------------

    /// Reset all cells to [`FoldCell::Empty`] and clear the heap.
    ///
    /// The outer `Vec<FoldCell>` allocation is preserved; inner `Collided(Vec)`
    /// data is dropped.
    pub fn clear(&mut self) {
        self.cells.fill(FoldCell::Empty);
        self.heap.clear();
    }

    // -- Heap helpers -------------------------------------------------------

    /// Rebuilds the heap from both sides' residents, each scored against `self`.
    fn reconcile_heap_from(&mut self, other: &CountMinSketchFold<H>) {
        let candidates: Vec<_> = self
            .heap
            .heap()
            .iter()
            .chain(other.heap.heap())
            .map(|item| item.key.clone())
            .collect();
        self.heap.clear();
        for key in candidates {
            let key_ref = key.as_data_input();
            let est = self.estimate(&key_ref);
            self.heap.update(&key_ref, est);
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::sample_zipf_u64;
    use crate::{CountMinSketch, OwnedDataInput, RegularPath, Vector2D};
    use std::collections::HashMap;

    /// A same-level merge rescores both sides' residents: a key resident only
    /// in `self` that the merge makes the heaviest stays in the heap.
    #[test]
    fn merge_same_level_rescores_both_heaps() {
        let mut left = CountMinSketchFold::<DefaultXxHasher>::new(3, 1024, 2, 1);
        let mut right = CountMinSketchFold::<DefaultXxHasher>::new(3, 1024, 2, 1);
        let a = DataInput::U64(1);
        let b = DataInput::U64(2);
        for _ in 0..10 {
            left.update(&a);
        }
        for _ in 0..100 {
            right.update(&a);
        }
        for _ in 0..105 {
            right.update(&b);
        }
        left.merge_same_level(&right);
        let heap = left.heap().heap();
        assert_eq!(heap.len(), 1);
        assert_eq!(heap[0].key, OwnedDataInput::U64(1));
        assert_eq!(heap[0].count, left.estimate(&a));
        assert_eq!(left.estimate(&a), 110);
    }

    // -- FoldCell unit tests ------------------------------------------------

    #[test]
    fn cell_starts_empty() {
        let cell = FoldCell::Empty;
        assert_eq!(cell.entry_count(), 0);
        assert!(cell.is_empty());
        assert_eq!(cell.get(42), 0);
    }

    #[test]
    fn cell_single_add() {
        let mut cell = FoldCell::Empty;
        cell.add(10, 5);
        assert_eq!(cell.entry_count(), 1);
        assert_eq!(cell.get(10), 5);
        assert_eq!(cell.get(11), 0);
        assert!(matches!(cell, FoldCell::Single { .. }));
    }

    #[test]
    fn cell_single_accumulates() {
        let mut cell = FoldCell::Empty;
        cell.add(10, 5);
        cell.add(10, 3);
        assert_eq!(cell.entry_count(), 1);
        assert_eq!(cell.get(10), 8);
        // Still Single — no collision occurred.
        assert!(matches!(cell, FoldCell::Single { .. }));
    }

    #[test]
    fn cell_collision_upgrades_to_collided() {
        let mut cell = FoldCell::Empty;
        cell.add(10, 5);
        cell.add(42, 3); // different full_col → real collision
        assert_eq!(cell.entry_count(), 2);
        assert!(matches!(cell, FoldCell::Collided(_)));
        assert_eq!(cell.get(10), 5);
        assert_eq!(cell.get(42), 3);
    }

    #[test]
    fn cell_collided_accumulates() {
        let mut cell = FoldCell::Empty;
        cell.add(10, 5);
        cell.add(42, 3);
        cell.add(10, 2);
        cell.add(42, 7);
        assert_eq!(cell.get(10), 7);
        assert_eq!(cell.get(42), 10);
        assert_eq!(cell.entry_count(), 2);
    }

    #[test]
    fn cell_collided_third_entry() {
        let mut cell = FoldCell::Empty;
        cell.add(10, 1);
        cell.add(42, 2);
        cell.add(99, 3);
        assert_eq!(cell.entry_count(), 3);
        assert_eq!(cell.get(10), 1);
        assert_eq!(cell.get(42), 2);
        assert_eq!(cell.get(99), 3);
    }

    #[test]
    fn cell_merge_from_empty() {
        let mut a = FoldCell::Empty;
        a.add(10, 5);
        let b = FoldCell::Empty;
        a.merge_from(&b);
        assert_eq!(a.get(10), 5);
    }

    #[test]
    fn cell_merge_from_single() {
        let mut a = FoldCell::Empty;
        a.add(10, 5);
        let mut b = FoldCell::Empty;
        b.add(10, 3);
        a.merge_from(&b);
        assert_eq!(a.get(10), 8);
        assert!(matches!(a, FoldCell::Single { .. })); // still no collision
    }

    #[test]
    fn cell_merge_from_collision() {
        let mut a = FoldCell::Empty;
        a.add(10, 5);
        let mut b = FoldCell::Empty;
        b.add(42, 3);
        a.merge_from(&b);
        assert_eq!(a.get(10), 5);
        assert_eq!(a.get(42), 3);
        assert!(matches!(a, FoldCell::Collided(_)));
    }

    #[test]
    fn cell_iter_empty() {
        let cell = FoldCell::Empty;
        assert_eq!(cell.iter().count(), 0);
    }

    #[test]
    fn cell_iter_single() {
        let mut cell = FoldCell::Empty;
        cell.add(7, 99);
        let items: Vec<_> = cell.iter().collect();
        assert_eq!(items, vec![(7, 99)]);
    }

    #[test]
    fn cell_iter_collided() {
        let mut cell = FoldCell::Empty;
        cell.add(7, 10);
        cell.add(15, 20);
        let mut items: Vec<_> = cell.iter().collect();
        items.sort();
        assert_eq!(items, vec![(7, 10), (15, 20)]);
    }

    // -- CountMinSketchFold basic tests ------------------------------------------------

    #[test]
    fn count_min_sketch_fold_dimensions() {
        let sketch: CountMinSketchFold = CountMinSketchFold::new(3, 4096, 4, 10);
        assert_eq!(sketch.rows(), 3);
        assert_eq!(sketch.full_cols(), 4096);
        assert_eq!(sketch.fold_cols(), 256); // 4096 / 2^4
        assert_eq!(sketch.fold_level(), 4);
    }

    #[test]
    fn count_min_sketch_fold_level_zero_is_full() {
        let sketch: CountMinSketchFold = CountMinSketchFold::unfolded(3, 1024, 10);
        assert_eq!(sketch.fold_cols(), 1024);
        assert_eq!(sketch.fold_level(), 0);
    }

    #[test]
    #[should_panic(expected = "full_cols must be a power of two")]
    fn count_min_sketch_fold_rejects_non_power_of_two() {
        let _: CountMinSketchFold = CountMinSketchFold::new(3, 1000, 0, 10);
    }

    #[test]
    #[should_panic(expected = "full_cols must be at most 65536")]
    fn count_min_sketch_fold_rejects_more_columns_than_u16_holds() {
        let _: CountMinSketchFold = CountMinSketchFold::new(3, 1 << 17, 0, 10);
    }

    #[test]
    #[should_panic(expected = "fold_level")]
    fn count_min_sketch_fold_rejects_excessive_fold_level() {
        let _: CountMinSketchFold = CountMinSketchFold::new(3, 256, 9, 10); // 256 = 2^8, fold_level 9 is too big
    }

    #[test]
    fn count_min_sketch_fold_update_estimate_single_key() {
        let mut sketch: CountMinSketchFold = CountMinSketchFold::new(3, 1024, 4, 10);
        let key = DataInput::Str("hello");
        sketch.update_weighted(&key, 7);
        assert_eq!(sketch.estimate(&key), 7);
    }

    #[test]
    fn count_min_sketch_fold_update_accumulates() {
        let mut sketch: CountMinSketchFold = CountMinSketchFold::new(3, 1024, 4, 10);
        let key = DataInput::Str("hello");
        sketch.update_weighted(&key, 3);
        sketch.update_weighted(&key, 4);
        assert_eq!(sketch.estimate(&key), 7);
    }

    #[test]
    fn count_min_sketch_fold_absent_key_returns_zero() {
        let mut sketch: CountMinSketchFold = CountMinSketchFold::new(3, 1024, 4, 10);
        sketch.update_weighted(&DataInput::Str("present"), 10);
        assert_eq!(sketch.estimate(&DataInput::Str("absent")), 0);
    }

    #[test]
    fn count_min_sketch_fold_multiple_keys() {
        let mut sketch: CountMinSketchFold = CountMinSketchFold::new(3, 4096, 4, 10);
        for i in 0..100u64 {
            sketch.update_weighted(&DataInput::U64(i), i as i64);
        }
        for i in 0..100u64 {
            let est = sketch.estimate(&DataInput::U64(i));
            // CMS only over-estimates, and CountMinSketchFold is exact w.r.t. the full CMS.
            assert!(
                est >= i as i64,
                "estimate {est} < true count {i} for key {i}"
            );
        }
    }

    // -- Exact match with standard CountMinSketch ---------------------------------

    #[test]
    fn count_min_sketch_fold_matches_standard_cms_exact() {
        let rows = 3;
        let cols = 256; // small for deterministic testing
        let fold_level = 3; // 256/8 = 32 physical columns

        let mut fold: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut standard =
            CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);

        let keys: Vec<DataInput> = (0..50).map(DataInput::I32).collect();
        for key in &keys {
            fold.update_weighted(key, 1);
            standard.update(key);
        }

        // Every single query must match exactly.
        for key in &keys {
            let fold_est = fold.estimate(key);
            let std_est = standard.estimate(key);
            assert_eq!(
                fold_est, std_est,
                "mismatch for {key:?}: fold={fold_est}, std={std_est}"
            );
        }

        // Also verify via flat counter extraction.
        let flat = fold.to_flat_counters();
        let std_flat = standard.as_storage().as_slice();
        assert_eq!(flat.len(), std_flat.len());
        for (i, (f, s)) in flat.iter().zip(std_flat.iter()).enumerate() {
            assert_eq!(
                *f, *s,
                "flat counter mismatch at index {i}: fold={f}, std={s}"
            );
        }
    }

    #[test]
    fn count_min_sketch_fold_matches_standard_cms_update_weighted() {
        let rows = 3;
        let cols = 512;
        let fold_level = 4;

        let mut fold: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut standard =
            CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);

        // Insert keys with varying counts.
        for i in 0..30 {
            let key = DataInput::U64(i);
            let count = (i + 1) as i64;
            fold.update_weighted(&key, count);
            standard.update_weighted(&key, count);
        }

        for i in 0..30 {
            let key = DataInput::U64(i);
            assert_eq!(fold.estimate(&key), standard.estimate(&key));
        }
    }

    // -- Same-level merge ---------------------------------------------------

    #[test]
    fn same_level_merge_adds_counts() {
        let rows = 3;
        let cols = 1024;
        let fold_level = 3;

        let mut a: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut b: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);

        let key = DataInput::Str("user_001");
        a.update_weighted(&key, 100);
        b.update_weighted(&key, 200);

        a.merge_same_level(&b);
        assert_eq!(a.estimate(&key), 300);
    }

    #[test]
    fn same_level_merge_matches_standard_cms_merge() {
        let rows = 3;
        let cols = 512;
        let fold_level = 4;

        let mut fa: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut fb: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut sa = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);
        let mut sb = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);

        for i in 0..20 {
            let key = DataInput::U64(i);
            fa.update_weighted(&key, 1);
            sa.update(&key);
        }
        for i in 10..30 {
            let key = DataInput::U64(i);
            fb.update_weighted(&key, 1);
            sb.update(&key);
        }

        fa.merge_same_level(&fb);
        sa.merge(&sb);

        for i in 0..30 {
            let key = DataInput::U64(i);
            assert_eq!(
                fa.estimate(&key),
                sa.estimate(&key),
                "mismatch after same-level merge for key {i}"
            );
        }
    }

    // -- Unfold merge -------------------------------------------------------

    #[test]
    fn unfold_merge_reduces_level() {
        let rows = 3;
        let cols = 1024;
        let fold_level = 3;

        let a: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let b: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);

        let result = CountMinSketchFold::unfold_merge(&a, &b);
        assert_eq!(result.fold_level(), 2);
        assert_eq!(result.fold_cols(), cols >> 2);
    }

    #[test]
    fn unfold_merge_preserves_counts() {
        let rows = 3;
        let cols = 256;
        let fold_level = 2;

        let mut a: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut b: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);

        let key_a = DataInput::Str("alpha");
        let key_b = DataInput::Str("beta");
        a.update_weighted(&key_a, 10);
        b.update_weighted(&key_b, 20);

        let merged = CountMinSketchFold::unfold_merge(&a, &b);
        assert_eq!(merged.fold_level(), 1);
        assert_eq!(merged.estimate(&key_a), 10);
        assert_eq!(merged.estimate(&key_b), 20);
    }

    #[test]
    fn unfold_merge_matches_standard_cms_merge() {
        let rows = 3;
        let cols = 512;
        let fold_level = 2;

        let mut fa: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut fb: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut sa = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);
        let mut sb = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);

        for i in 0..40 {
            let key = DataInput::U64(i);
            fa.update_weighted(&key, (i + 1) as i64);
            sa.update_weighted(&key, (i + 1) as i64);
        }
        for i in 20..60 {
            let key = DataInput::U64(i);
            fb.update_weighted(&key, (i + 1) as i64);
            sb.update_weighted(&key, (i + 1) as i64);
        }

        let merged_fold = CountMinSketchFold::unfold_merge(&fa, &fb);
        sa.merge(&sb);

        for i in 0..60 {
            let key = DataInput::U64(i);
            assert_eq!(
                merged_fold.estimate(&key),
                sa.estimate(&key),
                "unfold merge mismatch for key {i}"
            );
        }
    }

    // -- Hierarchical merge -------------------------------------------------

    #[test]
    fn hierarchical_merge_four_sketches() {
        let rows = 3;
        let cols = 1024;
        let fold_level = 2; // 1024/4 = 256 physical cols

        let mut sketches = Vec::new();
        let mut standard =
            CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);

        for epoch in 0..4u64 {
            let mut sk: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
            for i in (epoch * 10)..((epoch + 1) * 10) {
                let key = DataInput::U64(i);
                sk.update_weighted(&key, 1);
                standard.update(&key);
            }
            sketches.push(sk);
        }

        let merged = CountMinSketchFold::hierarchical_merge(&sketches);
        assert_eq!(merged.fold_level(), 0);

        for i in 0..40u64 {
            let key = DataInput::U64(i);
            assert_eq!(
                merged.estimate(&key),
                standard.estimate(&key),
                "hierarchical merge mismatch for key {i}"
            );
        }
    }

    // -- unfold_full --------------------------------------------------------

    #[test]
    fn unfold_full_matches_flat_counters() {
        let rows = 3;
        let cols = 256;
        let fold_level = 4;

        let mut sk: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        for i in 0..30 {
            sk.update_weighted(&DataInput::I32(i), 1);
        }

        let flat_before = sk.to_flat_counters();
        let full = sk.unfold_full();
        assert_eq!(full.fold_level(), 0);
        assert_eq!(full.fold_cols(), cols);

        let flat_after = full.to_flat_counters();
        assert_eq!(flat_before, flat_after);
    }

    // -- to_flat_counters ---------------------------------------------------

    #[test]
    fn to_flat_counters_matches_standard_cms() {
        let rows = 3;
        let cols = 128;
        let fold_level = 3;

        let mut fold: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        let mut standard =
            CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);

        for i in 0..20 {
            let key = DataInput::I32(i);
            fold.update_weighted(&key, 1);
            standard.update(&key);
        }

        let flat = fold.to_flat_counters();
        let std_flat = standard.as_storage().as_slice();
        assert_eq!(
            flat.len(),
            std_flat.len(),
            "the flattened counters must cover the whole rows x cols matrix"
        );
        for (i, (f, s)) in flat.iter().zip(std_flat.iter()).enumerate() {
            assert_eq!(*f, *s, "flat counter mismatch at [{i}]: fold={f}, std={s}");
        }
    }

    // -- Memory efficiency --------------------------------------------------

    #[test]
    fn sparse_subwindow_has_few_collisions() {
        let rows = 3;
        let cols = 4096;
        let fold_level = 4; // 256 physical cols

        let mut sk: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 10);
        // Insert only 50 distinct keys into a 256-column folded sketch.
        for i in 0..50u64 {
            sk.update_weighted(&DataInput::U64(i), 1);
        }

        let total_entries = sk.total_entries();
        let collided = sk.collided_cells();

        // With 50 keys across 256 columns, total entries ≈ 50 * rows.
        // Some keys may hash-collide (same full_col, different keys), so
        // total_entries ≤ 50 * rows. Very few fold-collisions expected.
        assert!(
            total_entries <= rows * 50,
            "total_entries={total_entries} should be <= {} (rows*distinct_keys)",
            rows * 50
        );
        assert!(
            total_entries >= rows * 45,
            "total_entries={total_entries} unexpectedly low"
        );
        // Very few fold-collisions expected with 50 keys in 256 physical columns.
        assert!(collided < 30, "expected few collided cells, got {collided}");
    }

    // -- Top-K heap integration ---------------------------------------------

    #[test]
    fn heap_tracks_heavy_hitters() {
        let mut sk: CountMinSketchFold = CountMinSketchFold::new(3, 1024, 3, 5);

        // Insert keys with different frequencies.
        for _ in 0..100 {
            sk.update_weighted(&DataInput::Str("heavy"), 1);
        }
        for _ in 0..10 {
            sk.update_weighted(&DataInput::Str("medium"), 1);
        }
        sk.update_weighted(&DataInput::Str("light"), 1);

        let heap_items = sk.heap().heap();
        assert!(!heap_items.is_empty());

        // "heavy" should be in the heap with the highest count.
        let heavy = heap_items
            .iter()
            .find(|item| item.key == OwnedDataInput::String("heavy".to_owned()));
        assert!(heavy.is_some(), "heavy hitter should be in heap");
        assert_eq!(heavy.unwrap().count, 100);
    }

    #[test]
    fn heap_survives_same_level_merge() {
        let mut a: CountMinSketchFold = CountMinSketchFold::new(3, 1024, 3, 5);
        let mut b: CountMinSketchFold = CountMinSketchFold::new(3, 1024, 3, 5);

        for _ in 0..50 {
            a.update_weighted(&DataInput::Str("user_x"), 1);
        }
        for _ in 0..70 {
            b.update_weighted(&DataInput::Str("user_x"), 1);
        }

        a.merge_same_level(&b);

        let found = a
            .heap()
            .heap()
            .iter()
            .find(|item| item.key == OwnedDataInput::String("user_x".to_owned()));
        assert!(found.is_some());
        assert_eq!(found.unwrap().count, 120);
    }

    #[test]
    fn heap_survives_unfold_merge() {
        let mut a: CountMinSketchFold = CountMinSketchFold::new(3, 512, 2, 5);
        let mut b: CountMinSketchFold = CountMinSketchFold::new(3, 512, 2, 5);

        for _ in 0..40 {
            a.update_weighted(&DataInput::Str("endpoint_a"), 1);
        }
        for _ in 0..60 {
            b.update_weighted(&DataInput::Str("endpoint_a"), 1);
        }

        let merged = CountMinSketchFold::unfold_merge(&a, &b);
        let found = merged
            .heap()
            .heap()
            .iter()
            .find(|item| item.key == OwnedDataInput::String("endpoint_a".to_owned()));
        assert!(found.is_some());
        assert_eq!(found.unwrap().count, 100);
    }

    // -- Error bound (statistical) ------------------------------------------

    #[test]
    fn count_min_sketch_fold_error_bound_zipf() {
        let rows = 3;
        let cols = 4096;
        let fold_level = 4;
        let domain = 8192;
        let exponent = 1.1;
        let samples = 200_000;

        let mut fold: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 20);
        let mut truth = HashMap::<u64, i64>::new();

        for value in sample_zipf_u64(domain, exponent, samples, 0x5eed_c0de) {
            fold.update_weighted(&DataInput::U64(value), 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let epsilon = std::f64::consts::E / cols as f64;
        let delta = 1.0 / std::f64::consts::E.powi(rows as i32);
        let error_bound = epsilon * samples as f64;
        let correct_lower_bound = truth.len() as f64 * (1.0 - delta);

        let mut within_count = 0;
        for (key, true_count) in &truth {
            let est = fold.estimate(&DataInput::U64(*key));
            if ((est - true_count).unsigned_abs() as f64) < error_bound {
                within_count += 1;
            }
        }

        assert!(
            within_count as f64 > correct_lower_bound,
            "in-bound items {within_count} not > expected {correct_lower_bound}"
        );
    }

    // -- Motivation scenario tests ------------------------------------------

    #[test]
    fn scenario_rate_limiting() {
        // Per-User Request Counting (from motivation Example 1)
        let rows = 3;
        let cols = 4096;
        let fold_level = 4;

        // Epoch 1: 10:00-10:01
        let mut epoch1: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 5);
        epoch1.update_weighted(&DataInput::Str("user_001"), 350);
        epoch1.update_weighted(&DataInput::Str("user_002"), 10);
        epoch1.update_weighted(&DataInput::Str("user_003"), 600);

        // Epoch 2: 10:01-10:02
        let mut epoch2: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 5);
        epoch2.update_weighted(&DataInput::Str("user_001"), 350);
        epoch2.update_weighted(&DataInput::Str("user_002"), 5);
        epoch2.update_weighted(&DataInput::Str("user_003"), 700);

        // Merge via same-level (both at fold_level 4)
        epoch1.merge_same_level(&epoch2);

        assert_eq!(epoch1.estimate(&DataInput::Str("user_001")), 700);
        assert_eq!(epoch1.estimate(&DataInput::Str("user_002")), 15);
        assert_eq!(epoch1.estimate(&DataInput::Str("user_003")), 1300);
    }

    #[test]
    fn scenario_error_frequency() {
        // Per-Endpoint Error Frequency (from motivation Example 2)
        let rows = 3;
        let cols = 4096;
        let fold_level = 4;

        let mut epoch1: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 5);
        epoch1.update_weighted(&DataInput::Str("/api/v1/search"), 300);
        epoch1.update_weighted(&DataInput::Str("/api/v1/checkout"), 5);
        epoch1.update_weighted(&DataInput::Str("/api/v1/login"), 200);
        epoch1.update_weighted(&DataInput::Str("/api/v2/recommend"), 1);

        let mut epoch2: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 5);
        epoch2.update_weighted(&DataInput::Str("/api/v1/search"), 50);
        epoch2.update_weighted(&DataInput::Str("/api/v1/checkout"), 5);
        epoch2.update_weighted(&DataInput::Str("/api/v1/login"), 10);
        epoch2.update_weighted(&DataInput::Str("/api/v2/recommend"), 100);

        epoch1.merge_same_level(&epoch2);

        assert_eq!(epoch1.estimate(&DataInput::Str("/api/v1/search")), 350);
        assert_eq!(epoch1.estimate(&DataInput::Str("/api/v1/login")), 210);
        assert_eq!(epoch1.estimate(&DataInput::Str("/api/v2/recommend")), 101);
        assert_eq!(epoch1.estimate(&DataInput::Str("/api/v1/checkout")), 10);
    }

    // -- Motivation scenario tests ------------------------------------------

    #[test]
    fn scenario_ddos_detection() {
        // Per-Source-IP Packet Counting (from motivation Example 3)
        let rows = 3;
        let cols = 4096;
        let fold_level = 4;

        let mut epoch1: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 5);
        epoch1.update_weighted(&DataInput::Str("192.168.1.1"), 50);
        epoch1.update_weighted(&DataInput::Str("10.0.0.42"), 10_000);
        epoch1.update_weighted(&DataInput::Str("172.16.5.99"), 30);
        epoch1.update_weighted(&DataInput::Str("10.0.0.43"), 8_000);

        let mut epoch2: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 5);
        epoch2.update_weighted(&DataInput::Str("192.168.1.1"), 45);
        epoch2.update_weighted(&DataInput::Str("10.0.0.42"), 15_000);
        epoch2.update_weighted(&DataInput::Str("172.16.5.99"), 25);
        epoch2.update_weighted(&DataInput::Str("10.0.0.43"), 200);

        let mut epoch3: CountMinSketchFold = CountMinSketchFold::new(rows, cols, fold_level, 5);
        epoch3.update_weighted(&DataInput::Str("192.168.1.1"), 60);
        epoch3.update_weighted(&DataInput::Str("10.0.0.42"), 12_000);
        epoch3.update_weighted(&DataInput::Str("172.16.5.99"), 9_000);
        epoch3.update_weighted(&DataInput::Str("10.0.0.43"), 100);

        // Hierarchical merge of 3 epochs (not a power of 2, tests carry-forward).
        let merged = CountMinSketchFold::hierarchical_merge(&[epoch1, epoch2, epoch3]);

        let threshold = 15_000;
        let ip_42 = merged.estimate(&DataInput::Str("10.0.0.42"));
        let ip_99 = merged.estimate(&DataInput::Str("172.16.5.99"));
        let ip_43 = merged.estimate(&DataInput::Str("10.0.0.43"));

        assert_eq!(ip_42, 37_000);
        assert!(ip_42 > threshold, "10.0.0.42 should exceed threshold");
        assert_eq!(ip_99, 9_055);
        assert!(ip_99 < threshold);
        assert_eq!(ip_43, 8_300);
        assert!(ip_43 < threshold);
    }

    // -- Scatter-based optimization tests -----------------------------------

    #[test]
    fn scatter_merge_matches_standard_cms_n1_to_n8() {
        // Verify N-way scatter merge produces identical results to a standard
        // CMS that saw all the same inserts, for N = 1..8.
        let rows = 3;
        let cols = 1024;
        let fold_level = 3;

        for n in 1..=8u64 {
            let mut sketches = Vec::new();
            let mut standard =
                CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(rows, cols);

            for epoch in 0..n {
                let mut sk: CountMinSketchFold =
                    CountMinSketchFold::new(rows, cols, fold_level, 10);
                for i in (epoch * 10)..((epoch + 1) * 10) {
                    let key = DataInput::U64(i);
                    sk.update_weighted(&key, 1);
                    standard.update(&key);
                }
                sketches.push(sk);
            }

            let merged = CountMinSketchFold::hierarchical_merge(&sketches);
            assert_eq!(merged.fold_level(), 0, "N={n}: should reach level 0");

            for i in 0..(n * 10) {
                let key = DataInput::U64(i);
                assert_eq!(
                    merged.estimate(&key),
                    standard.estimate(&key),
                    "N={n}: mismatch for key {i}"
                );
            }
        }
    }

    #[test]
    fn unfold_to_single_pass_preserves_flat_counters() {
        // Verify that unfold_to (single-pass scatter) preserves exact flat
        // counters for every possible target level.
        let rows = 3;
        let cols = 256;
        let fold_level = 4;

        let mut sk = CountMinSketchFold::<DefaultXxHasher>::new(rows, cols, fold_level, 10);
        for i in 0..40 {
            sk.update_weighted(&DataInput::U64(i), (i + 1) as i64);
        }

        let expected = sk.to_flat_counters();

        for target in (0..fold_level).rev() {
            let unfolded = sk.unfold_to(target);
            assert_eq!(unfolded.fold_level(), target);
            assert_eq!(unfolded.fold_cols(), cols >> target);
            assert_eq!(
                unfolded.to_flat_counters(),
                expected,
                "flat counters mismatch at target_level={target}"
            );
        }
    }

    #[test]
    fn unfold_to_same_level_returns_clone() {
        let mut sk: CountMinSketchFold = CountMinSketchFold::new(3, 256, 3, 10);
        sk.update_weighted(&DataInput::Str("x"), 42);

        let result = sk.unfold_to(3);
        assert_eq!(result.fold_level(), 3);
        assert_eq!(result.estimate(&DataInput::Str("x")), 42);
    }

    #[test]
    fn hierarchical_merge_mixed_fold_levels() {
        // Sketches at different fold levels should merge correctly.
        let rows = 3;
        let cols = 1024;

        let mut sk_high: CountMinSketchFold = CountMinSketchFold::new(rows, cols, 4, 10);
        let mut sk_low: CountMinSketchFold = CountMinSketchFold::new(rows, cols, 2, 10);

        for i in 0..20u64 {
            sk_high.update_weighted(&DataInput::U64(i), 1);
        }
        for i in 10..30u64 {
            sk_low.update_weighted(&DataInput::U64(i), 1);
        }

        let merged = CountMinSketchFold::hierarchical_merge(&[sk_high.clone(), sk_low.clone()]);
        assert_eq!(merged.fold_level(), 0);

        // Build reference by scattering each to level 0 and merging.
        let a = sk_high.unfold_to(0);
        let b = sk_low.unfold_to(0);
        let mut reference = a;
        reference.merge_same_level(&b);

        for i in 0..30u64 {
            let key = DataInput::U64(i);
            assert_eq!(
                merged.estimate(&key),
                reference.estimate(&key),
                "mixed-level merge mismatch for key {i}"
            );
        }
    }
}
