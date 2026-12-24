//! Tumbling (non-overlapping, fixed-duration) window support for sketches.
//!
//! A tumbling window collects items for a fixed duration, then closes. Closed
//! windows are retained up to a configurable limit and can be merged for
//! aggregate queries. A [`SketchPool`] recycles sketch instances when windows
//! expire, avoiding allocation churn.
//!
//! # Supported sketch types
//!
//! Any type implementing [`TumblingWindowSketch`] can be used. Built-in
//! implementations are provided for [`CountMinSketchFold`], [`CountSketchFold`], [`Kll`], and
//! experimental [`UnivMonQ`].

use crate::DataInput;
use crate::count_min_fold::CountMinSketchFold;
use crate::count_sketch_fold::CountSketchFold;
use crate::kll::{Kll, index_seed};
use crate::{UnivMonQ, UnivMonQConfig};

// ---------------------------------------------------------------------------
// TumblingWindowSketch trait
// ---------------------------------------------------------------------------

/// Trait unifying insert / merge / clear / construct for pool and tumbling
/// window manager use.
///
/// The `tumbling_` prefix avoids collision with existing method names on the
/// underlying sketch types.
pub trait TumblingWindowSketch: Clone + Sized {
    /// Configuration sufficient to construct a fresh instance.
    type Config: Clone;

    /// Create a new sketch from its configuration.
    fn from_config(config: &Self::Config) -> Self;

    /// Insert one observation.
    fn tumbling_update_weighted(&mut self, key: &DataInput, value: i64);

    /// Merge `other` into `self`.
    fn tumbling_merge(&mut self, other: &Self);

    /// Reset to the empty state, preserving allocations where possible.
    fn tumbling_clear(&mut self);

    /// Prepares a cleared sketch to hold window `window_id` of a manager
    /// built from `config`; a no-op unless overridden.
    fn tumbling_open_window(&mut self, _config: &Self::Config, _window_id: u64) {}

    /// Bytes this sketch holds, for [`TumblingWindow::memory_bytes`];
    /// `size_of::<Self>()` unless overridden.
    fn tumbling_memory_bytes(&self) -> usize {
        size_of::<Self>()
    }

    /// Cells a clone or clear of this sketch touches, which the `op-count`
    /// feature counts; 0 unless overridden.
    fn tumbling_cells(&self) -> usize {
        0
    }
}

/// `C_in` of an in-crate tumbling sketch: heap bytes over cell bytes.
fn inner_cells<S: crate::analytics::frameworks::InnerSketch>(
    memory_bytes: usize,
    params: &S::Params,
) -> usize {
    crate::analytics::frameworks::heap_cells(memory_bytes, size_of::<S>(), S::cell_bytes(params))
}

/// Bytes one closed-window slot holds.
pub(crate) fn closed_window_bytes<S: TumblingWindowSketch>() -> usize {
    size_of::<ClosedWindow<S>>()
}

// ---------------------------------------------------------------------------
// Config structs
// ---------------------------------------------------------------------------

/// Configuration for constructing a [`CountMinSketchFold`] via [`TumblingWindowSketch`].
#[derive(Clone, Debug)]
pub struct CountMinSketchFoldConfig {
    /// Number of sketch rows.
    pub rows: usize,
    /// Full-width column count before folding.
    pub full_cols: usize,
    /// Folding depth applied to the sketch.
    pub fold_level: u32,
    /// Capacity of the heavy-hitter heap.
    pub heap_size: usize,
}

/// Configuration for constructing a [`CountSketchFold`] via [`TumblingWindowSketch`].
#[derive(Clone, Debug)]
pub struct CountSketchFoldConfig {
    /// Number of sketch rows.
    pub rows: usize,
    /// Full-width column count before folding.
    pub full_cols: usize,
    /// Folding depth applied to the sketch.
    pub fold_level: u32,
    /// Capacity of the heavy-hitter heap.
    pub heap_size: usize,
}

/// Configuration for constructing a [`Kll`] via [`TumblingWindowSketch`].
#[derive(Clone, Debug)]
pub struct KllConfig {
    /// Main KLL capacity parameter.
    pub k: usize,
    /// Minimum compactor size parameter.
    pub m: usize,
    /// Optional seed for the compaction coin. When `Some`, window `w` of a
    /// [`TumblingWindow`] tosses its own coin, seeded from `seed` and `w`, so
    /// two processes running the same tumbling pipeline produce
    /// byte-identical sketches and no two windows share a coin sequence.
    /// When `None`, every sketch is seeded from the OS through [`Kll::new`]
    /// and cross-process agreement is not achievable.
    pub seed: Option<u64>,
}

// ---------------------------------------------------------------------------
// TumblingWindowSketch impls
// ---------------------------------------------------------------------------

impl TumblingWindowSketch for CountMinSketchFold {
    type Config = CountMinSketchFoldConfig;

    fn from_config(config: &Self::Config) -> Self {
        CountMinSketchFold::new(
            config.rows,
            config.full_cols,
            config.fold_level,
            config.heap_size,
        )
    }

    fn tumbling_update_weighted(&mut self, key: &DataInput, weight: i64) {
        self.update_weighted(key, weight);
    }

    fn tumbling_merge(&mut self, other: &Self) {
        self.merge_same_level(other);
    }

    fn tumbling_clear(&mut self) {
        self.clear();
    }

    fn tumbling_memory_bytes(&self) -> usize {
        self.memory_bytes()
    }

    fn tumbling_cells(&self) -> usize {
        inner_cells::<Self>(self.memory_bytes(), &Default::default())
    }
}

impl TumblingWindowSketch for CountSketchFold {
    type Config = CountSketchFoldConfig;

    fn from_config(config: &Self::Config) -> Self {
        CountSketchFold::new(
            config.rows,
            config.full_cols,
            config.fold_level,
            config.heap_size,
        )
    }

    fn tumbling_update_weighted(&mut self, key: &DataInput, weight: i64) {
        self.update_weighted(key, weight);
    }

    fn tumbling_merge(&mut self, other: &Self) {
        self.merge_same_level(other);
    }

    fn tumbling_clear(&mut self) {
        self.clear();
    }

    fn tumbling_memory_bytes(&self) -> usize {
        self.memory_bytes()
    }

    fn tumbling_cells(&self) -> usize {
        inner_cells::<Self>(self.memory_bytes(), &Default::default())
    }
}

impl TumblingWindowSketch for Kll {
    type Config = KllConfig;

    fn from_config(config: &Self::Config) -> Self {
        match config.seed {
            Some(seed) => Kll::with_seed(config.k, config.m, seed),
            None => Kll::new(config.k, config.m),
        }
    }

    fn tumbling_update_weighted(&mut self, key: &DataInput, _weight: i64) {
        // KLL is a quantile sketch — each call is one observation.
        let _ = self.update_data_input(key);
    }

    fn tumbling_merge(&mut self, other: &Self) {
        self.merge(other);
    }

    fn tumbling_clear(&mut self) {
        self.clear();
    }

    fn tumbling_open_window(&mut self, config: &Self::Config, window_id: u64) {
        if let Some(seed) = config.seed {
            self.reseed(index_seed(seed, window_id));
        }
    }

    fn tumbling_memory_bytes(&self) -> usize {
        self.memory_bytes()
    }

    fn tumbling_cells(&self) -> usize {
        inner_cells::<Self>(self.memory_bytes(), &Default::default())
    }
}

impl TumblingWindowSketch for UnivMonQ {
    type Config = UnivMonQConfig;

    fn from_config(config: &Self::Config) -> Self {
        UnivMonQ::new(*config).expect("TumblingWindow received an invalid UnivMon-Q config")
    }

    fn tumbling_update_weighted(&mut self, key: &DataInput, _weight: i64) {
        let _ = self.update_data_input(key);
    }

    fn tumbling_merge(&mut self, other: &Self) {
        self.merge(other)
            .expect("TumblingWindow UnivMon-Q configurations must match");
    }

    fn tumbling_clear(&mut self) {
        self.clear();
    }

    fn tumbling_memory_bytes(&self) -> usize {
        self.memory_bytes()
    }

    fn tumbling_cells(&self) -> usize {
        inner_cells::<Self>(self.memory_bytes(), &self.config())
    }
}

// ---------------------------------------------------------------------------
// SketchPool
// ---------------------------------------------------------------------------

/// Generic object pool that recycles sketch instances via [`TumblingWindowSketch::tumbling_clear`].
pub struct SketchPool<S: TumblingWindowSketch> {
    free_list: Vec<S>,
    total_allocated: usize,
    config: S::Config,
}

impl<S: TumblingWindowSketch> SketchPool<S> {
    /// Create a pool and pre-allocate `cap` sketches.
    pub fn new(cap: usize, config: S::Config) -> Self {
        let mut free_list = Vec::with_capacity(cap);
        for _ in 0..cap {
            free_list.push(S::from_config(&config));
        }
        SketchPool {
            free_list,
            total_allocated: cap,
            config,
        }
    }

    /// Take a sketch from the free-list, or allocate a fresh one.
    pub fn take(&mut self) -> S {
        crate::analytics::ops::add(1);
        if let Some(s) = self.free_list.pop() {
            s
        } else {
            self.total_allocated += 1;
            S::from_config(&self.config)
        }
    }

    /// Return a sketch to the pool after clearing it.
    pub fn put(&mut self, mut sketch: S) {
        #[cfg(feature = "op-count")]
        crate::analytics::ops::add(1 + sketch.tumbling_cells());
        sketch.tumbling_clear();
        self.free_list.push(sketch);
    }

    /// Number of sketches currently available in the free-list.
    pub fn available(&self) -> usize {
        self.free_list.len()
    }

    /// Total number of sketches ever allocated by this pool.
    pub fn total_allocated(&self) -> usize {
        self.total_allocated
    }
}

// ---------------------------------------------------------------------------
// ClosedWindow
// ---------------------------------------------------------------------------

/// A closed (immutable) tumbling window with its sketch and metadata.
struct ClosedWindow<S: TumblingWindowSketch> {
    sketch: S,
    _window_id: u64,
}

// ---------------------------------------------------------------------------
// TumblingWindow
// ---------------------------------------------------------------------------

/// Manages a sequence of tumbling (non-overlapping) windows over a sketch
/// type `S`. Each window collects items for `window_size` time units, then
/// closes. At most `max_windows` closed windows are retained; older ones
/// are evicted and their sketches returned to the pool.
pub struct TumblingWindow<S: TumblingWindowSketch> {
    /// Currently open window's sketch.
    active: S,
    /// Sequential counter for window IDs.
    active_window_id: u64,
    /// Timestamp when the active window opened.
    active_start: u64,
    /// Duration of each window.
    window_size: u64,
    /// Maximum number of closed windows to retain.
    max_windows: usize,
    /// Closed windows, ordered oldest-to-newest.
    closed: Vec<ClosedWindow<S>>,
    /// Pool for recycling sketch instances.
    pool: SketchPool<S>,
}

impl<S: TumblingWindowSketch> TumblingWindow<S> {
    /// Create a new tumbling window manager.
    ///
    /// * `window_size` — duration of each window in abstract time units.
    /// * `max_windows` — maximum number of closed windows to retain.
    /// * `config`      — sketch configuration for constructing fresh sketches.
    /// * `pool_initial_size`    — initial number of pre-allocated pool sketches.
    pub fn new(
        window_size: u64,
        max_windows: usize,
        config: S::Config,
        pool_initial_size: usize,
    ) -> Self {
        assert!(window_size > 0, "window_size must be > 0");
        let mut pool = SketchPool::<S>::new(pool_initial_size, config.clone());
        let mut active = pool.take();
        active.tumbling_open_window(&config, 0);
        TumblingWindow {
            active,
            active_window_id: 0,
            active_start: 0,
            window_size,
            max_windows,
            closed: Vec::with_capacity(max_windows),
            pool,
        }
    }

    /// Insert an observation at the given timestamp.
    ///
    /// If `time` falls beyond the current window boundary, the active window
    /// is closed and new windows are opened as needed. A period that saw no
    /// arrivals is closed as an empty window like any other and takes a place
    /// in `max_windows`, so a long enough gap retires every window that holds
    /// data.
    pub fn update_weighted(&mut self, time: u64, key: &DataInput, weight: i64) {
        self.advance_to(time);
        self.active.tumbling_update_weighted(key, weight);
    }

    /// Force-close the active window at `current_time` and open a fresh one.
    pub fn flush(&mut self, current_time: u64) {
        self.advance_to(current_time);
        // If the active window still contains the current_time, close it anyway.
        self.close_active();
    }

    /// Closes every window that ends at or before `time`. Of a longer run
    /// only the first and the last `max_windows` are closed one by one: the
    /// windows between are empty and evicted before the run ends.
    fn advance_to(&mut self, time: u64) {
        let passed = time.saturating_sub(self.active_start) / self.window_size;
        let retained = self.max_windows as u64;
        if passed <= retained {
            for _ in 0..passed {
                self.close_active();
            }
            return;
        }
        self.close_active();
        let skipped = passed - 1 - retained;
        self.active_window_id += skipped;
        self.active_start += skipped * self.window_size;
        self.active
            .tumbling_open_window(&self.pool.config, self.active_window_id);
        for _ in 0..retained {
            self.close_active();
        }
    }

    /// Close the active window, push it to closed, evict if over limit.
    fn close_active(&mut self) {
        let mut next = self.pool.take();
        next.tumbling_open_window(&self.pool.config, self.active_window_id + 1);
        let old_active = std::mem::replace(&mut self.active, next);
        crate::analytics::ops::add(1);
        self.closed.push(ClosedWindow {
            sketch: old_active,
            _window_id: self.active_window_id,
        });
        self.active_window_id += 1;
        self.active_start += self.window_size;

        // Evict oldest if over limit.
        while self.closed.len() > self.max_windows {
            crate::analytics::ops::add(1 + 2 * (self.closed.len() - 1));
            let evicted = self.closed.remove(0);
            self.pool.put(evicted.sketch);
        }
    }

    /// Merge all closed windows + the active window into a single sketch.
    pub fn query_all(&self) -> S {
        #[cfg(feature = "op-count")]
        crate::analytics::ops::add(self.active.tumbling_cells());
        let mut merged = self.active.clone();
        for cw in &self.closed {
            crate::analytics::ops::add(1);
            merged.tumbling_merge(&cw.sketch);
        }
        merged
    }

    /// Merge the `n` most recent closed windows + the active window.
    ///
    /// If `n >= closed_count()`, this is equivalent to `query_all()`.
    pub fn query_recent(&self, n: usize) -> S {
        #[cfg(feature = "op-count")]
        crate::analytics::ops::add(self.active.tumbling_cells());
        let mut merged = self.active.clone();
        let start = self.closed.len().saturating_sub(n);
        for cw in &self.closed[start..] {
            crate::analytics::ops::add(1);
            merged.tumbling_merge(&cw.sketch);
        }
        merged
    }

    /// Bytes this manager holds: the struct, its closed-window and pool
    /// slots, and every sketch's heap as
    /// [`TumblingWindowSketch::tumbling_memory_bytes`] counts it.
    pub fn memory_bytes(&self) -> usize {
        let heap = |s: &S| s.tumbling_memory_bytes() - size_of::<S>();
        size_of::<Self>()
            + self.closed.capacity() * size_of::<ClosedWindow<S>>()
            + self.pool.free_list.capacity() * size_of::<S>()
            + heap(&self.active)
            + self.closed.iter().map(|w| heap(&w.sketch)).sum::<usize>()
            + self.pool.free_list.iter().map(heap).sum::<usize>()
    }

    /// Reference to the active (currently open) sketch.
    pub fn active_sketch(&self) -> &S {
        &self.active
    }

    /// Number of closed windows currently retained.
    pub fn closed_count(&self) -> usize {
        self.closed.len()
    }

    /// Number of sketches available in the pool.
    pub fn pool_available(&self) -> usize {
        self.pool.available()
    }

    /// Total sketches ever allocated by the pool.
    pub fn pool_total_allocated(&self) -> usize {
        self.pool.total_allocated()
    }
}

// ---------------------------------------------------------------------------
// Specialized hierarchical merge queries for CountMinSketchFold / CountSketchFold
// ---------------------------------------------------------------------------

impl TumblingWindow<CountMinSketchFold> {
    /// Hierarchically merges all windows into one CountMinSketchFold.
    ///
    /// This produces a progressively unfolded result — more accurate than
    /// repeated `merge_same_level` when the fold level is > 0.
    pub fn query_all_hierarchical(&self) -> CountMinSketchFold {
        let sketches: Vec<CountMinSketchFold> = self
            .closed
            .iter()
            .map(|cw| cw.sketch.clone())
            .chain(std::iter::once(self.active.clone()))
            .collect();
        CountMinSketchFold::hierarchical_merge(&sketches)
    }
}

impl TumblingWindow<CountSketchFold> {
    /// Hierarchically merges all windows into one CountSketchFold.
    pub fn query_all_hierarchical(&self) -> CountSketchFold {
        let sketches: Vec<CountSketchFold> = self
            .closed
            .iter()
            .map(|cw| cw.sketch.clone())
            .chain(std::iter::once(self.active.clone()))
            .collect();
        CountSketchFold::hierarchical_merge(&sketches)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{sample_normal_f64, sample_uniform_f64, sample_zipf_u64};
    use std::collections::HashMap;

    // -- Pool tests ----------------------------------------------------------

    #[test]
    fn pool_take_returns_preallocated() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut pool = SketchPool::<CountMinSketchFold>::new(4, config);
        assert_eq!(pool.available(), 4);
        assert_eq!(pool.total_allocated(), 4);

        let _s1 = pool.take();
        assert_eq!(pool.available(), 3);
        assert_eq!(pool.total_allocated(), 4);
    }

    #[test]
    fn pool_take_allocates_when_empty() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut pool = SketchPool::<CountMinSketchFold>::new(0, config);
        assert_eq!(pool.available(), 0);
        assert_eq!(pool.total_allocated(), 0);

        let _s = pool.take();
        assert_eq!(pool.total_allocated(), 1);
    }

    #[test]
    fn pool_put_recycles() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut pool = SketchPool::<CountMinSketchFold>::new(1, config);
        let s = pool.take();
        assert_eq!(pool.available(), 0);

        pool.put(s);
        assert_eq!(pool.available(), 1);
        assert_eq!(pool.total_allocated(), 1);
    }

    // -- Clear method tests --------------------------------------------------

    #[test]
    fn count_min_sketch_fold_clear_resets_to_empty() {
        let mut sk: CountMinSketchFold = CountMinSketchFold::new(3, 1024, 3, 10);
        for i in 0..50u64 {
            sk.update_weighted(&DataInput::U64(i), 1);
        }
        assert!(sk.estimate(&DataInput::U64(0)) > 0);

        sk.clear();

        for i in 0..50u64 {
            assert_eq!(
                sk.estimate(&DataInput::U64(i)),
                0,
                "key {i} should be 0 after clear"
            );
        }
        assert!(sk.heap().is_empty(), "heap should be empty after clear");
    }

    #[test]
    fn count_sketch_fold_clear_resets_to_empty() {
        let mut sk: CountSketchFold = CountSketchFold::new(3, 1024, 3, 10);
        for i in 0..50u64 {
            sk.update_weighted(&DataInput::U64(i), 1);
        }
        assert_ne!(sk.estimate(&DataInput::U64(0)), 0);

        sk.clear();

        for i in 0..50u64 {
            assert_eq!(
                sk.estimate(&DataInput::U64(i)),
                0,
                "key {i} should be 0 after clear"
            );
        }
        assert!(sk.heap().is_empty(), "heap should be empty after clear");
    }

    #[test]
    fn kll_clear_resets_to_empty() {
        let mut sk = Kll::new(200, 8);
        for i in 0..1000 {
            sk.update_data_input(&DataInput::F64(i as f64)).unwrap();
        }
        assert!(sk.count() > 0);

        sk.clear();

        assert_eq!(sk.count(), 0, "count should be 0 after clear");
        let cdf = sk.cdf();
        assert_eq!(cdf.value_at(0.5), 0.0, "empty sketch should return 0.0");
    }

    #[test]
    fn univmon_q_tumbling_merges_quantiles_and_universal_metrics() {
        let config = UnivMonQConfig {
            layers: 8,
            top_layer_cols: 256,
            cols_halving_period: 0,
            rows: 5,
            counter_bits: 64,
            heap_size: 64,
            ordered_samples: 64,
            seed_index: 5,
        };
        let mut windows: TumblingWindow<UnivMonQ> = TumblingWindow::new(100, 4, config, 2);
        for value in 0..300_u64 {
            windows.update_weighted(value, &DataInput::F64((value % 50) as f64), 1);
        }
        let merged = windows.query_all();
        assert_eq!(merged.count(), 300);
        assert_eq!(merged.quantile(0.5), Some(24.0));
        assert_eq!(merged.estimate_cardinality(), 50.0);
    }

    // -- Construction guard tests --------------------------------------------

    #[test]
    #[should_panic(expected = "window_size must be > 0")]
    fn zero_window_size_panics() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let _tw = TumblingWindow::<CountMinSketchFold>::new(0, 5, config, 4);
    }

    // -- Window mechanics tests ----------------------------------------------

    #[test]
    fn window_closes_on_time_advance() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(100, 10, config, 4);

        // Insert into window 0 (time 0..99).
        tw.update_weighted(0, &DataInput::Str("a"), 1);
        tw.update_weighted(50, &DataInput::Str("a"), 1);
        assert_eq!(tw.closed_count(), 0);

        // Time 100 → window 0 closes, window 1 opens.
        tw.update_weighted(100, &DataInput::Str("b"), 1);
        assert_eq!(tw.closed_count(), 1);

        // Time 200 → window 1 closes.
        tw.update_weighted(200, &DataInput::Str("c"), 1);
        assert_eq!(tw.closed_count(), 2);
    }

    #[test]
    fn window_evicts_oldest_beyond_max() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(100, 3, config, 4);

        // One key per window: five windows open, four of them close, and the
        // fourth close pushes the retained count past max_windows.
        for w in 0..5 {
            tw.update_weighted(w * 100, &DataInput::U64(w), 1);
        }

        assert_eq!(
            tw.closed_count(),
            3,
            "max_windows 3 retains exactly three closed windows"
        );

        // Windows 1, 2 and 3 are the retained ones and window 4 is active, so
        // the merge sees their keys and not window 0's.
        let merged = tw.query_all();
        for w in 1..5u64 {
            assert_eq!(
                merged.estimate(&DataInput::U64(w)),
                1,
                "window {w}'s key is still in the merge"
            );
        }
        assert_eq!(
            merged.estimate(&DataInput::U64(0)),
            0,
            "the evicted window's key is gone from the merge, not merely capped"
        );
    }

    #[test]
    fn window_pool_recycles_on_eviction() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(100, 2, config, 4);

        let initial_total = tw.pool_total_allocated();

        // Six keys open six windows: five close and three are evicted, so
        // three sketches go back to the pool and every close after the first
        // eviction is served from the free list.
        for w in 0..6 {
            tw.update_weighted(w * 100, &DataInput::U64(w), 1);
        }

        assert_eq!(tw.closed_count(), 2, "max_windows 2 retains two windows");
        assert_eq!(
            tw.pool_available(),
            1,
            "the last evicted sketch is waiting in the pool"
        );
        assert_eq!(
            tw.pool_total_allocated(),
            initial_total,
            "recycling covers every window after the pool was primed, so nothing new is allocated"
        );

        // The free list is a stack, so the active window is running on the
        // sketch window 2 was using. `put` clears on the way in, so window 2's
        // key must not read back through it.
        assert_eq!(
            tw.active_sketch().estimate(&DataInput::U64(5)),
            1,
            "the recycled sketch holds the active window's own key"
        );
        assert_eq!(
            tw.active_sketch().estimate(&DataInput::U64(2)),
            0,
            "a recycled sketch is cleared, so its previous window's key is gone"
        );
    }

    // -- Merge correctness tests ---------------------------------------------

    #[test]
    fn query_all_matches_manual_merge() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> =
            TumblingWindow::new(100, 10, config.clone(), 4);

        let mut manual: CountMinSketchFold = CountMinSketchFold::new(
            config.rows,
            config.full_cols,
            config.fold_level,
            config.heap_size,
        );

        let keys: Vec<DataInput> = (0..20u64).map(DataInput::U64).collect();
        for (i, key) in keys.iter().enumerate() {
            let time = (i as u64) * 30; // spread across windows
            tw.update_weighted(time, key, 1);
            manual.update_weighted(key, 1);
        }

        let merged = tw.query_all();
        for key in &keys {
            assert_eq!(
                merged.estimate(key),
                manual.estimate(key),
                "query_all mismatch for {key:?}"
            );
        }
    }

    #[test]
    fn query_recent_selects_subset() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(100, 10, config, 4);

        // Window 0: key "old"
        tw.update_weighted(0, &DataInput::Str("old"), 5);
        // Window 1: key "new"
        tw.update_weighted(100, &DataInput::Str("new"), 10);
        // Window 2 (active): key "active"
        tw.update_weighted(200, &DataInput::Str("active"), 7);

        // query_recent(1) should include 1 most recent closed + active.
        let recent = tw.query_recent(1);
        assert_eq!(recent.estimate(&DataInput::Str("new")), 10);
        assert_eq!(recent.estimate(&DataInput::Str("active")), 7);
        // "old" is in window 0 which is not in the recent 1.
        assert_eq!(recent.estimate(&DataInput::Str("old")), 0);
    }

    // -- CountMinSketchFold hierarchical merge via tumbling windows ----------------------

    #[test]
    fn count_min_sketch_fold_tumbling_hierarchical_merge() {
        let rows = 3;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 5000;
        let exponent = 1.1;
        let samples_per_window = 10_000;
        let num_windows = 8;

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let mut truth = HashMap::<u64, i64>::new();
        let stream = sample_zipf_u64(
            domain,
            exponent,
            samples_per_window * num_windows,
            0xCAFE_BABE,
        );

        for (i, &value) in stream.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::U64(value), 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged = tw.query_all_hierarchical();

        // Verify most estimates are within CMS error bound.
        let epsilon = std::f64::consts::E / full_cols as f64;
        let l1_norm: f64 = truth.values().map(|&c| c as f64).sum();
        let error_bound = epsilon * l1_norm;

        let mut within = 0usize;
        for (&key, &true_count) in &truth {
            let est = merged.estimate(&DataInput::U64(key));
            if ((est - true_count).abs() as f64) < error_bound {
                within += 1;
            }
        }

        let pct = within as f64 / truth.len() as f64 * 100.0;
        assert!(
            pct > 90.0,
            "only {pct:.1}% within CMS error bound (expected > 90%)"
        );
    }

    // -- KLL quantile via tumbling windows ------------------------------------

    #[test]
    fn kll_tumbling_quantile_accuracy() {
        let config = KllConfig {
            k: 200,
            m: 8,
            seed: None,
        };
        let samples_per_window = 5000;
        let num_windows = 4;

        let mut tw: TumblingWindow<Kll> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let values = sample_uniform_f64(
            0.0,
            1_000_000.0,
            samples_per_window * num_windows,
            0xDEAD_BEEF,
        );

        for (i, &v) in values.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::F64(v), 1);
        }

        let merged = tw.query_all();
        let cdf = merged.cdf();

        let mut sorted = values.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());

        // Check median is roughly correct (within 2% rank tolerance).
        let est_median = cdf.value_at(0.5);
        let n = sorted.len();
        let lower_idx = ((0.48 * n as f64).ceil() as usize).min(n - 1);
        let upper_idx = ((0.52 * n as f64).ceil() as usize).min(n - 1);
        assert!(
            est_median >= sorted[lower_idx] && est_median <= sorted[upper_idx],
            "median estimate {est_median} outside [{}, {}]",
            sorted[lower_idx],
            sorted[upper_idx]
        );
    }

    // -- Flush test ----------------------------------------------------------

    #[test]
    fn flush_closes_active_window() {
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(100, 10, config, 4);

        tw.update_weighted(10, &DataInput::Str("x"), 5);
        assert_eq!(tw.closed_count(), 0);

        tw.flush(50);
        assert_eq!(tw.closed_count(), 1);

        // Active should now be empty.
        assert_eq!(tw.active_sketch().estimate(&DataInput::Str("x")), 0);

        // But query_all should still find the data.
        let all = tw.query_all();
        assert_eq!(all.estimate(&DataInput::Str("x")), 5);
    }

    // -- CountSketchFold tumbling test ------------------------------------------------

    #[test]
    fn count_sketch_fold_tumbling_basic() {
        let config = CountSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountSketchFold> = TumblingWindow::new(100, 10, config, 4);

        tw.update_weighted(0, &DataInput::Str("hello"), 5);
        tw.update_weighted(100, &DataInput::Str("hello"), 3);
        tw.update_weighted(200, &DataInput::Str("hello"), 2);

        let merged = tw.query_all();
        assert_eq!(merged.estimate(&DataInput::Str("hello")), 10);
    }

    #[test]
    fn count_sketch_fold_tumbling_hierarchical_merge() {
        let config = CountSketchFoldConfig {
            rows: 5,
            full_cols: 4096,
            fold_level: 2,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountSketchFold> = TumblingWindow::new(100, 10, config, 6);

        for w in 0..4u64 {
            for i in (w * 10)..((w + 1) * 10) {
                tw.update_weighted(w * 100 + i, &DataInput::U64(i), 1);
            }
        }

        let merged = tw.query_all_hierarchical();
        assert_eq!(merged.fold_level(), 0);

        // Count Sketch uses signed counters + median; allow small error.
        let mut errors = 0;
        for i in 0..40u64 {
            let est = merged.estimate(&DataInput::U64(i));
            if (est - 1).abs() > 1 {
                errors += 1;
            }
        }
        assert!(
            errors == 0,
            "{errors}/40 keys had error > 1 (expected 0 with wide sketch)"
        );
    }

    // -- Accuracy & correctness tests ----------------------------------------

    #[test]
    fn count_min_sketch_fold_tumbling_accuracy_zipf() {
        let rows = 3;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 10_000;
        let exponent = 1.1;
        let total_samples = 500_000;
        let num_windows = 16;
        let samples_per_window = total_samples / num_windows;

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let stream = sample_zipf_u64(domain, exponent, total_samples, 0xACC0_BAC1);
        let mut truth = HashMap::<u64, i64>::new();

        for (i, &value) in stream.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::U64(value), 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged = tw.query_all();

        // CMS error bound: epsilon = e / full_cols, bound = epsilon * L1
        let epsilon = std::f64::consts::E / full_cols as f64;
        let l1_norm: f64 = truth.values().map(|&c| c as f64).sum();
        let error_bound = epsilon * l1_norm;
        // delta = 1 / e^rows → expected fraction within bound = 1 - delta
        let delta = (-(rows as f64)).exp();
        let required_pct = (1.0 - delta) * 100.0;

        let mut within = 0usize;
        let mut total_abs_error = 0i64;
        let mut max_abs_error = 0i64;
        for (&key, &true_count) in &truth {
            let est = merged.estimate(&DataInput::U64(key));
            let err = (est - true_count).abs();
            total_abs_error += err;
            max_abs_error = max_abs_error.max(err);
            if (err as f64) <= error_bound {
                within += 1;
            }
        }

        let pct = within as f64 / truth.len() as f64 * 100.0;
        let mean_abs_error = total_abs_error as f64 / truth.len() as f64;
        eprintln!(
            "[count_min_sketch_fold_tumbling_accuracy_zipf] mean_abs_error={mean_abs_error:.2}, \
             max_abs_error={max_abs_error}, pct_within_bound={pct:.1}% \
             (required>{required_pct:.1}%), error_bound={error_bound:.2}"
        );

        assert!(
            pct >= required_pct,
            "only {pct:.1}% within CMS error bound (expected >= {required_pct:.1}%)"
        );
    }

    #[test]
    fn count_min_sketch_fold_hierarchical_vs_flat_merge() {
        let rows = 3;
        let full_cols = 4096;
        // fold_level = 3 so hierarchical merge with 8 windows (log2(8)=3 rounds)
        // reaches fold_level 0.
        let fold_level = 3;
        let top_k = 20;
        let domain = 5000;
        let exponent = 1.1;
        let total_samples = 100_000;
        let num_windows = 8;
        let samples_per_window = total_samples / num_windows;

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };

        let stream = sample_zipf_u64(domain, exponent, total_samples, 0xF1A7_CAFE);

        // Build two identical tumbling window instances.
        let mut tumbling_flat: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config.clone(),
            num_windows + 2,
        );
        let mut tumbling_hier: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let mut truth = HashMap::<u64, i64>::new();
        for (i, &value) in stream.iter().enumerate() {
            let t = i as u64;
            let key = DataInput::U64(value);
            tumbling_flat.update_weighted(t, &key, 1);
            tumbling_hier.update_weighted(t, &key, 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged_flat = tumbling_flat.query_all();
        let merged_hier = tumbling_hier.query_all_hierarchical();

        // Hierarchical merge should reach fold_level 0.
        assert_eq!(
            merged_hier.fold_level(),
            0,
            "hierarchical merge should reach fold_level 0"
        );

        // Both should produce identical estimates for all keys.
        // Note: flat merge stays at the original fold_level, so we unfold it
        // for a fair comparison.
        let merged_flat_unfolded = merged_flat.unfold_full();

        for &key in truth.keys() {
            let est_flat = merged_flat_unfolded.estimate(&DataInput::U64(key));
            let est_hier = merged_hier.estimate(&DataInput::U64(key));
            assert_eq!(
                est_flat, est_hier,
                "flat vs hierarchical mismatch for key {key}: flat={est_flat}, hier={est_hier}"
            );
        }
    }

    #[test]
    fn count_sketch_fold_tumbling_accuracy_zipf() {
        let rows = 5;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 10_000;
        let exponent = 1.1;
        let total_samples = 500_000;
        let num_windows = 16;
        let samples_per_window = total_samples / num_windows;

        let config = CountSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let stream = sample_zipf_u64(domain, exponent, total_samples, 0xC5_ACCA);
        let mut truth = HashMap::<u64, i64>::new();

        for (i, &value) in stream.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::U64(value), 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged = tw.query_all();

        // CS error bound: epsilon = sqrt(e / cols), bound = epsilon * L2
        let epsilon = (std::f64::consts::E / full_cols as f64).sqrt();
        let l2_norm: f64 = truth
            .values()
            .map(|&c| (c as f64) * (c as f64))
            .sum::<f64>()
            .sqrt();
        let error_bound = epsilon * l2_norm;
        let delta = (-(rows as f64)).exp();
        let required_pct = (1.0 - delta) * 100.0;

        let mut within = 0usize;
        let mut total_abs_error = 0i64;
        let mut max_abs_error = 0i64;
        for (&key, &true_count) in &truth {
            let est = merged.estimate(&DataInput::U64(key));
            let err = (est - true_count).abs();
            total_abs_error += err;
            max_abs_error = max_abs_error.max(err);
            if (err as f64) <= error_bound {
                within += 1;
            }
        }

        let pct = within as f64 / truth.len() as f64 * 100.0;
        let mean_abs_error = total_abs_error as f64 / truth.len() as f64;
        eprintln!(
            "[count_sketch_fold_tumbling_accuracy_zipf] mean_abs_error={mean_abs_error:.2}, \
             max_abs_error={max_abs_error}, pct_within_bound={pct:.1}% \
             (required>{required_pct:.1}%), error_bound={error_bound:.2}"
        );

        assert!(
            pct >= required_pct,
            "only {pct:.1}% within CS error bound (expected >= {required_pct:.1}%)"
        );
    }

    #[test]
    fn kll_tumbling_multi_quantile_accuracy() {
        let config = KllConfig {
            k: 200,
            m: 8,
            seed: None,
        };
        let total_samples = 100_000;
        let num_windows = 8;
        let samples_per_window = total_samples / num_windows;

        let mut tw: TumblingWindow<Kll> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let values = sample_uniform_f64(0.0, 10_000_000.0, total_samples, 0x411_00171);

        for (i, &v) in values.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::F64(v), 1);
        }

        let merged = tw.query_all();
        let cdf = merged.cdf();

        let mut sorted = values.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = sorted.len();

        let quantiles = [0.10, 0.25, 0.50, 0.75, 0.90];
        let tolerance = 0.02;

        for &q in &quantiles {
            let est = cdf.value_at(q);
            let lo_idx = (((q - tolerance).max(0.0) * n as f64).ceil() as usize).min(n - 1);
            let hi_idx = (((q + tolerance).min(1.0) * n as f64).ceil() as usize).min(n - 1);
            assert!(
                est >= sorted[lo_idx] && est <= sorted[hi_idx],
                "quantile {q} estimate {est} outside [{}, {}] (rank tolerance {tolerance})",
                sorted[lo_idx],
                sorted[hi_idx]
            );
        }
    }

    #[test]
    fn kll_tumbling_distribution_shift() {
        let config = KllConfig {
            k: 400,
            m: 8,
            seed: None,
        };
        let samples_per_phase = 50_000;
        let windows_per_phase = 4;
        let samples_per_window = samples_per_phase / windows_per_phase;
        let num_windows = windows_per_phase * 2;

        let mut tw: TumblingWindow<Kll> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        // Phase 1: normal(100, 10)
        let phase1 = sample_normal_f64(100.0, 10.0, samples_per_phase, 0xFA_ACE1);
        // Phase 2: normal(500, 50)
        let phase2 = sample_normal_f64(500.0, 50.0, samples_per_phase, 0xFA_ACE2);

        for (i, &v) in phase1.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::F64(v), 1);
        }
        for (i, &v) in phase2.iter().enumerate() {
            let t = (samples_per_phase + i) as u64;
            tw.update_weighted(t, &DataInput::F64(v), 1);
        }

        let merged = tw.query_all();
        let cdf = merged.cdf();

        // Check distributional shape rather than exact quantile bounds.
        // With equal halves from normal(100,10) and normal(500,50):
        // - p10 should be solidly in the first distribution (< 200)
        // - p50 should be between the two modes (50 .. 600)
        // - p90 should be solidly in the second distribution (> 350)
        let p10 = cdf.value_at(0.10);
        let p50 = cdf.value_at(0.50);
        let p90 = cdf.value_at(0.90);

        eprintln!("[kll_tumbling_distribution_shift] p10={p10:.1}, p50={p50:.1}, p90={p90:.1}");

        assert!(
            p10 < 200.0,
            "p10={p10:.1} should be in the first distribution (< 200)"
        );
        assert!(
            p50 > 50.0 && p50 < 600.0,
            "p50={p50:.1} should be between modes (50..600)"
        );
        assert!(
            p90 > 350.0,
            "p90={p90:.1} should be in the second distribution (> 350)"
        );

        // Verify ordering is monotonic.
        assert!(p10 < p50, "p10 ({p10:.1}) should be < p50 ({p50:.1})");
        assert!(p50 < p90, "p50 ({p50:.1}) should be < p90 ({p90:.1})");
    }

    // -- Seeded determinism ---------------------------------------------------

    #[test]
    fn kll_tumbling_seeded_is_byte_identical_across_instances() {
        let make = || {
            TumblingWindow::<Kll>::new(
                1000,
                4,
                KllConfig {
                    k: 200,
                    m: 8,
                    seed: Some(0x5EED_CAFE),
                },
                6,
            )
        };
        // Two independent managers, as if on two hosts/processes.
        let mut tw_a = make();
        let mut tw_b = make();

        let values = sample_uniform_f64(0.0, 1_000_000.0, 20_000, 0x5EED_0001);
        for (i, &v) in values.iter().enumerate() {
            let t = i as u64;
            tw_a.update_weighted(t, &DataInput::F64(v), 1);
            tw_b.update_weighted(t, &DataInput::F64(v), 1);
        }

        let bytes_a = tw_a.query_all().to_asapv1().unwrap();
        let bytes_b = tw_b.query_all().to_asapv1().unwrap();
        assert_eq!(
            bytes_a, bytes_b,
            "same KllConfig seed must give byte-identical tumbling state"
        );

        // A different seed must not silently alias onto the same coin stream.
        let mut tw_c: TumblingWindow<Kll> = TumblingWindow::new(
            1000,
            4,
            KllConfig {
                k: 200,
                m: 8,
                seed: Some(0x5EED_CAFE + 1),
            },
            6,
        );
        for (i, &v) in values.iter().enumerate() {
            tw_c.update_weighted(i as u64, &DataInput::F64(v), 1);
        }
        let bytes_c = tw_c.query_all().to_asapv1().unwrap();
        assert_ne!(
            bytes_a, bytes_c,
            "different KllConfig seeds must produce different state"
        );
    }

    /// Every seeded window, recycled from the pool or fresh, opens with the
    /// coin of `index_seed(seed, window_id)`, so no two windows share coins.
    #[test]
    fn kll_tumbling_windows_toss_their_own_coins() {
        const SEED: u64 = 0x5EED_CAFE;
        let config = KllConfig {
            k: 200,
            m: 8,
            seed: Some(SEED),
        };
        let mut tw = TumblingWindow::<Kll>::new(10, 1, config, 2);
        let mut opened = Vec::new();
        for window in 0..6u64 {
            let want = Kll::<f64>::with_seed(200, 8, index_seed(SEED, window)).coin_state();
            assert_eq!(tw.active_sketch().coin_state(), want, "window {window}");
            opened.push(want);
            for t in window * 10..(window + 1) * 10 {
                tw.update_weighted(t, &DataInput::F64(t as f64), 1);
            }
            tw.flush(window * 10);
        }
        assert!(tw.pool_total_allocated() < 6, "pool sketches were recycled");
        opened.sort_unstable();
        opened.dedup();
        assert_eq!(opened.len(), 6, "two windows share a coin");
    }

    /// Every gap leaves the state that closing its windows one at a time
    /// leaves: window ids, contents, coins and pool.
    #[test]
    fn a_gap_equals_closing_its_windows_one_by_one() {
        const SIZE: u64 = 10;
        let state = |tw: &TumblingWindow<Kll>| {
            let windows: Vec<_> = tw
                .closed
                .iter()
                .map(|w| (w._window_id, &w.sketch))
                .chain([(tw.active_window_id, &tw.active)])
                .map(|(id, s)| (id, s.count(), s.rank(f64::MAX), s.coin_state()))
                .collect();
            (
                windows,
                tw.active_start,
                tw.pool_available(),
                tw.pool_total_allocated(),
            )
        };
        for max_windows in 0..=4usize {
            for pool in 0..=7usize {
                for before in 0..=6u64 {
                    for gap in 0..=9u64 {
                        let open = || {
                            let config = KllConfig {
                                k: 8,
                                m: 2,
                                seed: Some(7),
                            };
                            let mut tw =
                                TumblingWindow::<Kll>::new(SIZE, max_windows, config, pool);
                            for t in 0..=before * SIZE {
                                tw.update_weighted(t, &DataInput::F64(t as f64), 1);
                            }
                            tw
                        };
                        let (mut jumped, mut walked) = (open(), open());
                        let time = (before + gap) * SIZE + 3;
                        jumped.update_weighted(time, &DataInput::F64(0.5), 1);
                        for _ in 0..gap {
                            walked.close_active();
                        }
                        walked.update_weighted(time, &DataInput::F64(0.5), 1);
                        assert_eq!(
                            state(&jumped),
                            state(&walked),
                            "max_windows {max_windows}, pool {pool}, before {before}, gap {gap}"
                        );
                    }
                }
            }
        }
    }

    /// The cost of a gap does not grow with its length: windows of one time
    /// unit reach the last timestamp.
    #[test]
    fn the_last_timestamp_is_reached_at_once() {
        let config = KllConfig {
            k: 8,
            m: 2,
            seed: Some(7),
        };
        let mut tw = TumblingWindow::<Kll>::new(1, 3, config, 2);
        tw.update_weighted(0, &DataInput::F64(1.0), 1);
        tw.update_weighted(u64::MAX, &DataInput::F64(2.0), 1);
        assert_eq!(tw.closed_count(), 3);
        assert_eq!(tw.active_start, u64::MAX);
        assert_eq!(tw.query_all().count(), 1);
    }

    #[test]
    fn tumbling_eviction_correctness() {
        let rows = 3;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 5000;
        let exponent = 1.1;
        let max_windows = 4;
        let total_windows = 8;
        let samples_per_window = 10_000;

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            max_windows,
            config,
            max_windows + 2,
        );

        let stream = sample_zipf_u64(
            domain,
            exponent,
            samples_per_window * total_windows,
            0xE01C_0100,
        );

        // Track per-window truth to identify retained windows.
        let mut per_window_truth: Vec<HashMap<u64, i64>> = Vec::new();
        for w in 0..total_windows {
            let mut window_truth = HashMap::<u64, i64>::new();
            let start = w * samples_per_window;
            let end = start + samples_per_window;
            for (i, &value) in stream.iter().enumerate().take(end).skip(start) {
                tw.update_weighted(i as u64, &DataInput::U64(value), 1);
                *window_truth.entry(value).or_insert(0) += 1;
            }
            per_window_truth.push(window_truth);
        }

        // The last insert is at time (total_windows * samples_per_window - 1),
        // which falls in window (total_windows - 1). After all inserts:
        // - Windows 0..(total_windows-2) are closed.
        // - Window (total_windows-1) is active.
        // - With max_windows=4, only the 4 most recent closed windows are kept
        //   plus the active window.
        //
        // Retained: the most recent max_windows closed + active.
        // Closed windows are windows 0..6 (7 closed). Retain the last 4: 3,4,5,6.
        // Active window: 7.
        // So retained = windows 3,4,5,6,7.
        let retained_start = total_windows.saturating_sub(max_windows + 1);

        // Build ground truth for retained windows only.
        let mut retained_truth = HashMap::<u64, i64>::new();
        for w in per_window_truth
            .iter()
            .take(total_windows)
            .skip(retained_start)
        {
            for (&key, &count) in w {
                *retained_truth.entry(key).or_insert(0) += count;
            }
        }

        // Build ground truth for evicted windows only.
        let mut evicted_only = HashMap::<u64, i64>::new();
        for w in per_window_truth.iter().take(retained_start) {
            for (&key, &count) in w {
                *evicted_only.entry(key).or_insert(0) += count;
            }
        }

        let merged = tw.query_all();

        // CMS error bound for the retained data.
        let epsilon = std::f64::consts::E / full_cols as f64;
        let retained_l1: f64 = retained_truth.values().map(|&c| c as f64).sum();
        let error_bound = epsilon * retained_l1;

        // Retained keys: estimates should be close to retained truth.
        let mut within = 0usize;
        for (&key, &true_count) in &retained_truth {
            let est = merged.estimate(&DataInput::U64(key));
            if ((est - true_count).abs() as f64) <= error_bound {
                within += 1;
            }
        }
        let pct = within as f64 / retained_truth.len() as f64 * 100.0;
        assert!(
            pct > 90.0,
            "only {pct:.1}% of retained keys within bound (expected > 90%)"
        );

        // Keys that appear ONLY in evicted windows should have small estimates.
        // CMS has inherent false positives (hash collisions), so we check that
        // evicted-only key estimates are within the CMS error bound rather than
        // demanding exact zero.
        for &key in evicted_only.keys() {
            if retained_truth.contains_key(&key) {
                continue; // key also appears in retained windows
            }
            let est = merged.estimate(&DataInput::U64(key));
            assert!(
                (est as f64) <= error_bound,
                "evicted-only key {key} estimate {est} exceeds error bound {error_bound:.2}"
            );
        }
    }

    #[test]
    fn tumbling_query_recent_accuracy() {
        let rows = 3;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 5000;
        let exponent = 1.1;
        let total_windows = 6;
        let recent_n = 3;
        let samples_per_window = 10_000;

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            total_windows, // keep all closed
            config,
            total_windows + 2,
        );

        let stream = sample_zipf_u64(
            domain,
            exponent,
            samples_per_window * total_windows,
            0xBEC3_0A00,
        );

        let mut per_window_truth: Vec<HashMap<u64, i64>> = Vec::new();
        for w in 0..total_windows {
            let mut window_truth = HashMap::<u64, i64>::new();
            let start = w * samples_per_window;
            let end = start + samples_per_window;
            for (i, &value) in stream.iter().enumerate().take(end).skip(start) {
                tw.update_weighted(i as u64, &DataInput::U64(value), 1);
                *window_truth.entry(value).or_insert(0) += 1;
            }
            per_window_truth.push(window_truth);
        }

        // query_recent(3) returns: 3 most recent closed + active.
        // After 6 windows of data: windows 0..4 are closed, window 5 is active.
        // recent(3) → closed[2,3,4] + active(5) = windows 2,3,4,5.
        let recent_start = total_windows - recent_n - 1;
        let mut recent_truth = HashMap::<u64, i64>::new();
        for w in per_window_truth
            .iter()
            .take(total_windows)
            .skip(recent_start)
        {
            for (&key, &count) in w {
                *recent_truth.entry(key).or_insert(0) += count;
            }
        }

        let merged = tw.query_recent(recent_n);

        let epsilon = std::f64::consts::E / full_cols as f64;
        let recent_l1: f64 = recent_truth.values().map(|&c| c as f64).sum();
        let error_bound = epsilon * recent_l1;

        let mut within = 0usize;
        for (&key, &true_count) in &recent_truth {
            let est = merged.estimate(&DataInput::U64(key));
            if ((est - true_count).abs() as f64) <= error_bound {
                within += 1;
            }
        }
        let pct = within as f64 / recent_truth.len() as f64 * 100.0;
        assert!(
            pct > 90.0,
            "only {pct:.1}% of recent keys within bound (expected > 90%)"
        );

        // Keys only in excluded windows (0, 1) should have small estimates.
        // CMS has inherent false positives from hash collisions, so we check
        // estimates are within the error bound rather than demanding exact zero.
        let mut excluded_truth = HashMap::<u64, i64>::new();
        for w in per_window_truth.iter().take(recent_start) {
            for (&key, &count) in w {
                *excluded_truth.entry(key).or_insert(0) += count;
            }
        }
        for &key in excluded_truth.keys() {
            if recent_truth.contains_key(&key) {
                continue;
            }
            let est = merged.estimate(&DataInput::U64(key));
            assert!(
                (est as f64) <= error_bound,
                "excluded key {key} estimate {est} exceeds error bound {error_bound:.2}"
            );
        }
    }

    #[test]
    fn count_min_sketch_fold_tumbling_heap_correctness() {
        let rows = 3;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 10_000;
        let exponent = 1.3; // heavier skew → clearer heavy hitters
        let total_samples = 200_000;
        let num_windows = 8;
        let samples_per_window = total_samples / num_windows;

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let stream = sample_zipf_u64(domain, exponent, total_samples, 0xBEAF_C0DE);
        let mut truth = HashMap::<u64, i64>::new();

        for (i, &value) in stream.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::U64(value), 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged = tw.query_all();

        // Ground truth top-k sorted by frequency (descending).
        let mut truth_sorted: Vec<(u64, i64)> = truth.iter().map(|(k, v)| (*k, *v)).collect();
        truth_sorted.sort_by_key(|b| std::cmp::Reverse(b.1));
        let true_top_k: Vec<u64> = truth_sorted.iter().take(top_k).map(|&(k, _)| k).collect();

        // Heap entries from merged sketch.
        let heap_entries = merged.heap().heap();
        assert_eq!(
            heap_entries.len(),
            top_k,
            "merging {num_windows} windows fills the heap"
        );

        // The counts the heap reports, not just the keys it holds. A resident's
        // count is the merged estimate taken when it was reconciled in, so it
        // trails the final estimate but never exceeds it, and Count-Min's
        // one-sided error puts that estimate at or above the truth.
        let mut smallest = i64::MAX;
        for item in heap_entries {
            let crate::OwnedDataInput::U64(key) = item.key else {
                panic!("a U64 stream seats U64 keys, got {:?}", item.key);
            };
            let estimate = merged.estimate(&DataInput::U64(key));
            assert!(item.count > 0, "resident {key} carries a count of zero");
            assert!(
                item.count <= estimate,
                "resident {key}'s count {} exceeds the merged estimate {estimate}",
                item.count
            );
            if let Some(&exact) = truth.get(&key) {
                assert!(
                    estimate >= exact,
                    "Count-Min undercounted {key}: {estimate} < {exact}"
                );
            }
            smallest = smallest.min(item.count);
        }

        // The bounded min-heap keeps its smallest resident at the root; that is
        // what the next eviction compares against.
        assert_eq!(
            heap_entries[0].count, smallest,
            "the root is not the smallest resident"
        );

        // Every key in the true top-k should appear in the heap.
        let mut found_in_heap = 0usize;
        for &true_key in &true_top_k {
            let in_heap = heap_entries
                .iter()
                .any(|item| item.key == crate::OwnedDataInput::U64(true_key));
            if in_heap {
                found_in_heap += 1;
            }
        }

        // With Zipf(1.3) and 200k samples, the top-k should be well-separated.
        // Require at least 80% of the true top-k to be present in the heap.
        let recall_pct = found_in_heap as f64 / top_k as f64 * 100.0;
        eprintln!(
            "[count_min_sketch_fold_tumbling_heap_correctness] heap_size={}, \
             true_top_k_recall={found_in_heap}/{top_k} ({recall_pct:.0}%)",
            heap_entries.len()
        );
        assert!(
            recall_pct >= 80.0,
            "only {recall_pct:.0}% of true top-{top_k} found in heap (expected >= 80%)"
        );
    }

    // -- Gap 1: CountSketchFold query_recent accuracy ---------------------------------

    #[test]
    fn count_sketch_fold_tumbling_query_recent_accuracy() {
        let rows = 5;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 5000;
        let exponent = 1.1;
        let total_windows = 6;
        let recent_n = 3;
        let samples_per_window = 10_000;

        let config = CountSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            total_windows,
            config,
            total_windows + 2,
        );

        let stream = sample_zipf_u64(
            domain,
            exponent,
            samples_per_window * total_windows,
            0xC5_0A01,
        );

        let mut per_window_truth: Vec<HashMap<u64, i64>> = Vec::new();
        for w in 0..total_windows {
            let mut window_truth = HashMap::<u64, i64>::new();
            let start = w * samples_per_window;
            let end = start + samples_per_window;
            for (i, &value) in stream.iter().enumerate().take(end).skip(start) {
                tw.update_weighted(i as u64, &DataInput::U64(value), 1);
                *window_truth.entry(value).or_insert(0) += 1;
            }
            per_window_truth.push(window_truth);
        }

        // query_recent(3) → 3 most recent closed + active.
        // After 6 windows: windows 0..4 closed, window 5 active.
        // recent(3) → closed[2,3,4] + active(5) = windows 2,3,4,5.
        let recent_start = total_windows - recent_n - 1;
        let mut recent_truth = HashMap::<u64, i64>::new();
        for w in per_window_truth
            .iter()
            .take(total_windows)
            .skip(recent_start)
        {
            for (&key, &count) in w {
                *recent_truth.entry(key).or_insert(0) += count;
            }
        }

        let merged = tw.query_recent(recent_n);

        // CS error bound: epsilon = sqrt(e / cols), bound = epsilon * L2
        let epsilon = (std::f64::consts::E / full_cols as f64).sqrt();
        let l2_norm: f64 = recent_truth
            .values()
            .map(|&c| (c as f64) * (c as f64))
            .sum::<f64>()
            .sqrt();
        let error_bound = epsilon * l2_norm;

        let mut within = 0usize;
        for (&key, &true_count) in &recent_truth {
            let est = merged.estimate(&DataInput::U64(key));
            if ((est - true_count).abs() as f64) <= error_bound {
                within += 1;
            }
        }
        let pct = within as f64 / recent_truth.len() as f64 * 100.0;
        eprintln!(
            "[count_sketch_fold_tumbling_query_recent_accuracy] pct_within_bound={pct:.1}%, \
             error_bound={error_bound:.2}"
        );
        assert!(
            pct > 90.0,
            "only {pct:.1}% of recent keys within CS bound (expected > 90%)"
        );

        // Keys only in excluded windows should have small estimates.
        let mut excluded_truth = HashMap::<u64, i64>::new();
        for w in per_window_truth.iter().take(recent_start) {
            for (&key, &count) in w {
                *excluded_truth.entry(key).or_insert(0) += count;
            }
        }
        for &key in excluded_truth.keys() {
            if recent_truth.contains_key(&key) {
                continue;
            }
            let est = merged.estimate(&DataInput::U64(key));
            assert!(
                (est.abs() as f64) <= error_bound,
                "excluded key {key} estimate {est} exceeds error bound {error_bound:.2}"
            );
        }
    }

    // -- Gap 2: KLL query_recent accuracy ------------------------------------

    #[test]
    fn kll_tumbling_query_recent_accuracy() {
        let config = KllConfig {
            k: 200,
            m: 8,
            seed: None,
        };
        let total_samples = 100_000;
        let num_windows = 8;
        let recent_n = 3;
        let samples_per_window = total_samples / num_windows;

        let mut tw: TumblingWindow<Kll> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let values = sample_uniform_f64(0.0, 10_000_000.0, total_samples, 0xA11_0072);

        let mut per_window: Vec<Vec<f64>> = Vec::new();
        for w in 0..num_windows {
            let start = w * samples_per_window;
            let end = start + samples_per_window;
            let window_values: Vec<f64> = values[start..end].to_vec();
            for (j, &v) in window_values.iter().enumerate() {
                tw.update_weighted((start + j) as u64, &DataInput::F64(v), 1);
            }
            per_window.push(window_values);
        }

        // query_recent(3) → 3 most recent closed + active.
        // After 8 windows: windows 0..6 closed, window 7 active.
        // recent(3) → closed[4,5,6] + active(7) = windows 4,5,6,7.
        let recent_start = num_windows - recent_n - 1;
        let mut recent_values: Vec<f64> = Vec::new();
        for w in per_window.iter().take(num_windows).skip(recent_start) {
            recent_values.extend_from_slice(w);
        }
        recent_values.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = recent_values.len();

        let merged = tw.query_recent(recent_n);
        let cdf = merged.cdf();

        let quantiles = [0.10, 0.25, 0.50, 0.75, 0.90];
        let tolerance = 0.03;

        for &q in &quantiles {
            let est = cdf.value_at(q);
            let lo_idx = (((q - tolerance).max(0.0) * n as f64).ceil() as usize).min(n - 1);
            let hi_idx = (((q + tolerance).min(1.0) * n as f64).ceil() as usize).min(n - 1);
            assert!(
                est >= recent_values[lo_idx] && est <= recent_values[hi_idx],
                "quantile {q} estimate {est} outside [{}, {}] (rank tolerance {tolerance})",
                recent_values[lo_idx],
                recent_values[hi_idx]
            );
        }
    }

    // -- Gap 3: CountSketchFold heap correctness --------------------------------------

    #[test]
    fn count_sketch_fold_tumbling_heap_correctness() {
        let rows = 5;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 10_000;
        let exponent = 1.3;
        let total_samples = 200_000;
        let num_windows = 8;
        let samples_per_window = total_samples / num_windows;

        let config = CountSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let stream = sample_zipf_u64(domain, exponent, total_samples, 0xC5_4EA9);
        let mut truth = HashMap::<u64, i64>::new();

        for (i, &value) in stream.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::U64(value), 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged = tw.query_all();

        let mut truth_sorted: Vec<(u64, i64)> = truth.iter().map(|(k, v)| (*k, *v)).collect();
        truth_sorted.sort_by_key(|b| std::cmp::Reverse(b.1));
        let true_top_k: Vec<u64> = truth_sorted.iter().take(top_k).map(|&(k, _)| k).collect();

        let heap_entries = merged.heap().heap();
        assert_eq!(
            heap_entries.len(),
            top_k,
            "merging {num_windows} windows fills the heap"
        );

        // The counts the heap reports, not just the keys it holds. Count
        // Sketch's error is two-sided, so a resident's count is checked
        // against the truth as a relative band rather than as a floor.
        let mut smallest = i64::MAX;
        for item in heap_entries {
            let crate::OwnedDataInput::U64(key) = item.key else {
                panic!("a U64 stream seats U64 keys, got {:?}", item.key);
            };
            assert!(item.count > 0, "resident {key} carries a count of zero");
            if let Some(&exact) = truth.get(&key) {
                let estimate = merged.estimate(&DataInput::U64(key));
                let error = (estimate - exact).abs() as f64 / exact as f64;
                assert!(
                    error < 0.02,
                    "resident {key}: estimate {estimate} is {:.0}% off the exact {exact}",
                    error * 100.0
                );
            }
            smallest = smallest.min(item.count);
        }

        // The bounded min-heap keeps its smallest resident at the root; that is
        // what the next eviction compares against.
        assert_eq!(
            heap_entries[0].count, smallest,
            "the root is not the smallest resident"
        );

        let mut found_in_heap = 0usize;
        for &true_key in &true_top_k {
            let in_heap = heap_entries
                .iter()
                .any(|item| item.key == crate::OwnedDataInput::U64(true_key));
            if in_heap {
                found_in_heap += 1;
            }
        }

        let recall_pct = found_in_heap as f64 / top_k as f64 * 100.0;
        eprintln!(
            "[count_sketch_fold_tumbling_heap_correctness] heap_size={}, \
             true_top_k_recall={found_in_heap}/{top_k} ({recall_pct:.0}%)",
            heap_entries.len()
        );
        assert!(
            recall_pct >= 80.0,
            "only {recall_pct:.0}% of true top-{top_k} found in heap (expected >= 80%)"
        );
    }

    // -- Gap 4: Tumbling vs monolithic degradation ---------------------------

    #[test]
    fn count_min_sketch_fold_tumbling_vs_monolithic() {
        let rows = 3;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 10_000;
        let exponent = 1.1;
        let total_samples = 200_000;
        let num_windows = 8;
        let samples_per_window = total_samples / num_windows;

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config.clone(),
            num_windows + 2,
        );
        let mut mono: CountMinSketchFold =
            CountMinSketchFold::new(rows, full_cols, fold_level, top_k);

        let stream = sample_zipf_u64(domain, exponent, total_samples, 0xDE_AD01);
        let mut truth = HashMap::<u64, i64>::new();

        for (i, &value) in stream.iter().enumerate() {
            let key = DataInput::U64(value);
            tw.update_weighted(i as u64, &key, 1);
            mono.update_weighted(&key, 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged = tw.query_all();

        let mut tumbling_total_err = 0i64;
        let mut mono_total_err = 0i64;
        for (&key, &true_count) in &truth {
            let sk = DataInput::U64(key);
            tumbling_total_err += (merged.estimate(&sk) - true_count).abs();
            mono_total_err += (mono.estimate(&sk) - true_count).abs();
        }

        let tumbling_mae = tumbling_total_err as f64 / truth.len() as f64;
        let mono_mae = mono_total_err as f64 / truth.len() as f64;
        eprintln!(
            "[count_min_sketch_fold_tumbling_vs_monolithic] tumbling_mae={tumbling_mae:.2}, \
             mono_mae={mono_mae:.2}, ratio={:.2}",
            tumbling_mae / mono_mae.max(1.0)
        );
        assert!(
            tumbling_mae <= mono_mae * 1.5,
            "tumbling MAE ({tumbling_mae:.2}) > 1.5x monolithic ({mono_mae:.2})"
        );
    }

    #[test]
    fn count_sketch_fold_tumbling_vs_monolithic() {
        let rows = 5;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let domain = 10_000;
        let exponent = 1.1;
        let total_samples = 200_000;
        let num_windows = 8;
        let samples_per_window = total_samples / num_windows;

        let config = CountSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config.clone(),
            num_windows + 2,
        );
        let mut mono: CountSketchFold = CountSketchFold::new(rows, full_cols, fold_level, top_k);

        let stream = sample_zipf_u64(domain, exponent, total_samples, 0xDE_AD02);
        let mut truth = HashMap::<u64, i64>::new();

        for (i, &value) in stream.iter().enumerate() {
            let key = DataInput::U64(value);
            tw.update_weighted(i as u64, &key, 1);
            mono.update_weighted(&key, 1);
            *truth.entry(value).or_insert(0) += 1;
        }

        let merged = tw.query_all();

        let mut tumbling_total_err = 0i64;
        let mut mono_total_err = 0i64;
        for (&key, &true_count) in &truth {
            let sk = DataInput::U64(key);
            tumbling_total_err += (merged.estimate(&sk) - true_count).abs();
            mono_total_err += (mono.estimate(&sk) - true_count).abs();
        }

        let tumbling_mae = tumbling_total_err as f64 / truth.len() as f64;
        let mono_mae = mono_total_err as f64 / truth.len() as f64;
        eprintln!(
            "[count_sketch_fold_tumbling_vs_monolithic] tumbling_mae={tumbling_mae:.2}, \
             mono_mae={mono_mae:.2}, ratio={:.2}",
            tumbling_mae / mono_mae.max(1.0)
        );
        assert!(
            tumbling_mae <= mono_mae * 1.5,
            "tumbling MAE ({tumbling_mae:.2}) > 1.5x monolithic ({mono_mae:.2})"
        );
    }

    #[test]
    fn kll_tumbling_vs_monolithic() {
        let config = KllConfig {
            k: 200,
            m: 8,
            seed: None,
        };
        let total_samples = 100_000;
        let num_windows = 8;
        let samples_per_window = total_samples / num_windows;

        let mut tw: TumblingWindow<Kll> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config.clone(),
            num_windows + 2,
        );
        let mut mono = Kll::new(config.k, config.m);

        let values = sample_uniform_f64(0.0, 10_000_000.0, total_samples, 0xDE_AD03);

        for (i, &v) in values.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::F64(v), 1);
            mono.update_data_input(&DataInput::F64(v)).unwrap();
        }

        let merged = tw.query_all();
        let tw_cdf = merged.cdf();
        let mono_cdf = mono.cdf();

        let mut sorted = values.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = sorted.len();

        let quantiles = [0.10, 0.25, 0.50, 0.75, 0.90];
        let mut tw_max_rank_err = 0.0f64;
        let mut mono_max_rank_err = 0.0f64;

        for &q in &quantiles {
            let tw_est = tw_cdf.value_at(q);
            let mono_est = mono_cdf.value_at(q);

            // Compute rank error: how far off is the rank of the estimated value?
            let tw_rank = sorted.partition_point(|&x| x <= tw_est) as f64 / n as f64;
            let mono_rank = sorted.partition_point(|&x| x <= mono_est) as f64 / n as f64;

            tw_max_rank_err = tw_max_rank_err.max((tw_rank - q).abs());
            mono_max_rank_err = mono_max_rank_err.max((mono_rank - q).abs());
        }

        eprintln!(
            "[kll_tumbling_vs_monolithic] tw_max_rank_err={tw_max_rank_err:.4}, \
             mono_max_rank_err={mono_max_rank_err:.4}"
        );
        assert!(
            tw_max_rank_err <= mono_max_rank_err + 0.02,
            "tumbling rank error ({tw_max_rank_err:.4}) > monolithic ({mono_max_rank_err:.4}) + 0.02"
        );
    }

    // -- Gap 5: Edge cases ---------------------------------------------------

    #[test]
    fn tumbling_single_window_accuracy() {
        // All data fits in one window (no window closes).
        let total_samples = 50_000;

        // --- CountMinSketchFold subsection ---
        {
            let config = CountMinSketchFoldConfig {
                rows: 3,
                full_cols: 4096,
                fold_level: 4,
                heap_size: 20,
            };
            let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
                total_samples as u64 + 1, // window_size > total_samples → never closes
                10,
                config,
                4,
            );

            let stream = sample_zipf_u64(5000, 1.1, total_samples, 0x51_0001);
            let mut truth = HashMap::<u64, i64>::new();
            for (i, &value) in stream.iter().enumerate() {
                tw.update_weighted(i as u64, &DataInput::U64(value), 1);
                *truth.entry(value).or_insert(0) += 1;
            }

            assert_eq!(tw.closed_count(), 0, "no windows should have closed");

            let merged = tw.query_all();
            let epsilon = std::f64::consts::E / 4096.0;
            let l1: f64 = truth.values().map(|&c| c as f64).sum();
            let bound = epsilon * l1;

            let mut within = 0usize;
            for (&key, &true_count) in &truth {
                let est = merged.estimate(&DataInput::U64(key));
                if ((est - true_count).abs() as f64) <= bound {
                    within += 1;
                }
            }
            let pct = within as f64 / truth.len() as f64 * 100.0;
            assert!(
                pct > 90.0,
                "CountMinSketchFold single-window: only {pct:.1}% within bound"
            );
        }

        // --- CountSketchFold subsection ---
        {
            let config = CountSketchFoldConfig {
                rows: 5,
                full_cols: 4096,
                fold_level: 4,
                heap_size: 20,
            };
            let mut tw: TumblingWindow<CountSketchFold> =
                TumblingWindow::new(total_samples as u64 + 1, 10, config, 4);

            let stream = sample_zipf_u64(5000, 1.1, total_samples, 0x51_0002);
            let mut truth = HashMap::<u64, i64>::new();
            for (i, &value) in stream.iter().enumerate() {
                tw.update_weighted(i as u64, &DataInput::U64(value), 1);
                *truth.entry(value).or_insert(0) += 1;
            }

            assert_eq!(tw.closed_count(), 0, "no windows should have closed");

            let merged = tw.query_all();
            let epsilon = (std::f64::consts::E / 4096.0f64).sqrt();
            let l2: f64 = truth
                .values()
                .map(|&c| (c as f64) * (c as f64))
                .sum::<f64>()
                .sqrt();
            let bound = epsilon * l2;

            let mut within = 0usize;
            for (&key, &true_count) in &truth {
                let est = merged.estimate(&DataInput::U64(key));
                if ((est - true_count).abs() as f64) <= bound {
                    within += 1;
                }
            }
            let pct = within as f64 / truth.len() as f64 * 100.0;
            assert!(
                pct > 90.0,
                "CountSketchFold single-window: only {pct:.1}% within bound"
            );
        }

        // --- KLL subsection ---
        {
            let config = KllConfig {
                k: 200,
                m: 8,
                seed: None,
            };
            let mut tw: TumblingWindow<Kll> =
                TumblingWindow::new(total_samples as u64 + 1, 10, config, 4);

            let values = sample_uniform_f64(0.0, 1_000_000.0, total_samples, 0x51_0003);
            for (i, &v) in values.iter().enumerate() {
                tw.update_weighted(i as u64, &DataInput::F64(v), 1);
            }

            assert_eq!(tw.closed_count(), 0, "no windows should have closed");

            let merged = tw.query_all();
            let cdf = merged.cdf();

            let mut sorted = values.clone();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let n = sorted.len();

            for &q in &[0.25, 0.50, 0.75] {
                let est = cdf.value_at(q);
                let lo = (((q - 0.02).max(0.0) * n as f64).ceil() as usize).min(n - 1);
                let hi = (((q + 0.02).min(1.0) * n as f64).ceil() as usize).min(n - 1);
                assert!(
                    est >= sorted[lo] && est <= sorted[hi],
                    "KLL single-window: quantile {q} est {est} outside [{}, {}]",
                    sorted[lo],
                    sorted[hi]
                );
            }
        }
    }

    #[test]
    fn tumbling_very_small_windows() {
        let window_size = 10u64;
        let total_samples = 5000;
        let max_windows = 50;

        // CountMinSketchFold with tiny windows — many rotations.
        let config = CountMinSketchFoldConfig {
            rows: 3,
            full_cols: 1024,
            fold_level: 3,
            heap_size: 10,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> =
            TumblingWindow::new(window_size, max_windows, config, max_windows + 2);

        let stream = sample_zipf_u64(500, 1.2, total_samples, 0x77_1100);

        for (i, &value) in stream.iter().enumerate() {
            tw.update_weighted(i as u64, &DataInput::U64(value), 1);
        }

        // With 5000 samples and window_size=10, there are 500 windows total.
        // max_windows=50, so only the last ~50 closed + active are retained.
        // Just verify the system didn't crash and produces reasonable estimates.
        let merged = tw.query_all();

        // Build truth for what the tumbling window actually retains.
        // The retained windows cover the most recent portion of the stream.
        let total_windows_created = total_samples / window_size as usize;
        let retained_start_window = total_windows_created.saturating_sub(max_windows);
        let retained_start_sample = retained_start_window * window_size as usize;

        let mut retained_truth = HashMap::<u64, i64>::new();
        for &k in stream
            .iter()
            .take(total_samples)
            .skip(retained_start_sample)
        {
            *retained_truth.entry(k).or_insert(0) += 1;
        }

        let epsilon = std::f64::consts::E / 1024.0;
        let l1: f64 = retained_truth.values().map(|&c| c as f64).sum();
        let bound = epsilon * l1;

        let mut within = 0usize;
        for (&key, &true_count) in &retained_truth {
            let est = merged.estimate(&DataInput::U64(key));
            if ((est - true_count).abs() as f64) <= bound {
                within += 1;
            }
        }
        let pct = within as f64 / retained_truth.len() as f64 * 100.0;
        eprintln!(
            "[tumbling_very_small_windows] retained_windows={max_windows}, \
             pct_within_bound={pct:.1}%, bound={bound:.2}"
        );
        assert!(
            pct > 85.0,
            "only {pct:.1}% within CMS bound with tiny windows (expected > 85%)"
        );
    }

    #[test]
    fn tumbling_skewed_load() {
        // 5 windows where window 2 gets 90% of data.
        let rows = 3;
        let full_cols = 4096;
        let fold_level = 4;
        let top_k = 20;
        let num_windows = 5;
        let light_samples = 1_000;
        let heavy_samples = 36_000; // window 2 gets ~90% of 40k total
        let samples_per_window = 10_000; // large enough that light samples fit in one window

        let config = CountMinSketchFoldConfig {
            rows,
            full_cols,
            fold_level,
            heap_size: top_k,
        };
        let mut tw: TumblingWindow<CountMinSketchFold> = TumblingWindow::new(
            samples_per_window as u64,
            num_windows,
            config,
            num_windows + 2,
        );

        let domain = 5000;
        let exponent = 1.1;
        let mut truth = HashMap::<u64, i64>::new();
        let mut time = 0u64;

        for w in 0..num_windows {
            let n_samples = if w == 2 { heavy_samples } else { light_samples };
            let stream = sample_zipf_u64(domain, exponent, n_samples, 0xBE_EF00 + w as u64);
            for &value in &stream {
                tw.update_weighted(time, &DataInput::U64(value), 1);
                *truth.entry(value).or_insert(0) += 1;
                time += 1;
            }
            // Advance time to next window boundary.
            let next_boundary =
                ((time / samples_per_window as u64) + 1) * samples_per_window as u64;
            time = next_boundary;
        }

        let merged = tw.query_all();

        let epsilon = std::f64::consts::E / full_cols as f64;
        let l1: f64 = truth.values().map(|&c| c as f64).sum();
        let bound = epsilon * l1;

        let mut within = 0usize;
        for (&key, &true_count) in &truth {
            let est = merged.estimate(&DataInput::U64(key));
            if ((est - true_count).abs() as f64) <= bound {
                within += 1;
            }
        }
        let pct = within as f64 / truth.len() as f64 * 100.0;
        eprintln!("[tumbling_skewed_load] pct_within_bound={pct:.1}%, bound={bound:.2}");
        assert!(
            pct > 90.0,
            "only {pct:.1}% within CMS bound with skewed load (expected > 90%)"
        );
    }
}
