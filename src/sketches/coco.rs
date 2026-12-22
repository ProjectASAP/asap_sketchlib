//! # CocoSketch (SIGCOMM '21)
//!
//! A Rust implementation of the CocoSketch algorithm for high-performance
//! network measurement over arbitrary key spaces.
//!
//! ## Key Features
//! * **Arbitrary Keys**: Supports variable-length strings via `full_key` storage.
//! * **Subset Queries**: Enables prefix and UDF-based matching through table scans.
//! * **Biased Replacement**: Uses a probabilistic strategy to retain Heavy Hitters.
//!
//! ## Reference
//! * "CocoSketch: High-Performance Sketch-based Measurement over Arbitrary
//!   Partial Key Query"
//! * <https://dl.acm.org/doi/10.1145/3452296.3472892>

use crate::{DataInput, DefaultXxHasher, SketchHasher, Vector2D};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use std::collections::HashMap;
use std::marker::PhantomData;

mod wire;

/// One table slot: the key it currently represents and the mass attributed to it.
#[derive(Clone, Debug)]
pub struct CocoBucket {
    pub full_key: Option<String>,
    pub val: u64,
}

#[derive(Clone, Debug)]
pub struct CocoSketch<H: SketchHasher = DefaultXxHasher> {
    pub cols: usize,
    pub rows: usize,
    pub table: Vector2D<CocoBucket>,
    /// Source of the tie-break and election draws. Not serialized: a decoded
    /// sketch draws from the thread generator.
    rng: CocoRng,
    _hasher: PhantomData<H>,
}

/// The thread generator when unseeded; an owned `SmallRng` when seeded, which
/// a clone copies along with its state.
#[derive(Clone, Debug, Default)]
pub(crate) struct CocoRng(Option<SmallRng>);

impl CocoRng {
    pub(crate) fn seeded(seed: u64) -> Self {
        Self(Some(SmallRng::seed_from_u64(seed)))
    }

    /// A seed for another generator drawn from this one; `None` when unseeded.
    pub(crate) fn split(&mut self) -> Option<u64> {
        self.0.as_mut().map(|rng| rng.random::<u64>())
    }

    /// Uniform in `0..n`.
    pub(crate) fn below(&mut self, n: u32) -> u32 {
        match &mut self.0 {
            Some(rng) => rng.random_range(0..n),
            None => rand::rng().random_range(0..n),
        }
    }

    /// Uniform in `0.0..=1.0`.
    pub(crate) fn unit(&mut self) -> f64 {
        match &mut self.0 {
            Some(rng) => rng.random_range(0.0..=1.0),
            None => rand::rng().random_range(0.0..=1.0),
        }
    }
}

/// Buckets per array in a default `CocoSketch`. Width sets the collision rate, and
/// `rows * cols` buckets at 32 bytes each set the table footprint.
pub(crate) const DEFAULT_WIDTH: usize = 1024;

/// Arrays in a default `CocoSketch`, inside the paper's recommended 2..=4. Every
/// update scans the `rows` buckets its key maps to.
pub(crate) const DEFAULT_DEPTH: usize = 4;

impl Default for CocoBucket {
    fn default() -> Self {
        Self::new()
    }
}

impl CocoBucket {
    pub fn new() -> Self {
        CocoBucket {
            full_key: None,
            val: 0,
        }
    }

    pub fn update_key(&mut self, key: &str) {
        self.full_key = Some(key.to_string());
    }

    /// Checks if partial_key is a substring of the stored full key.
    pub fn is_partial_key(&self, partial_key: &str) -> bool {
        match &self.full_key {
            Some(full) => full.contains(partial_key),
            None => false,
        }
    }
    /// the function should take in full key first, then partial key
    pub fn is_partial_key_with_udf<F>(&self, partial_key: &str, udf: F) -> bool
    where
        F: Fn(&str, &str) -> bool,
    {
        match &self.full_key {
            Some(k) => udf(k.as_str(), partial_key),
            None => false,
        }
    }

    pub fn debug(&self) {
        match &self.full_key {
            Some(k) => print!(" <String::{}, {}> ", k, self.val),
            None => print!(" <None, {}> ", self.val),
        }
    }

    pub fn add(&mut self, weight: u64) {
        self.val += weight;
    }
}

impl Default for CocoSketch {
    fn default() -> Self {
        Self::new()
    }
}

impl<H: SketchHasher> CocoSketch<H> {
    pub fn new() -> Self {
        CocoSketch::with_dimensions(DEFAULT_DEPTH, DEFAULT_WIDTH)
    }

    pub fn debug(&self) {
        println!("cols: {}", self.cols);
        println!("rows: {}", self.rows);
        for i in 0..self.rows {
            print!("[ ");
            for cell in self.table.row_slice(i) {
                cell.debug();
            }
            println!(" ]");
        }
    }

    /// A `rows` x `cols` table whose draws come from the thread generator.
    pub fn with_dimensions(rows: usize, cols: usize) -> Self {
        Self::with_rng(rows, cols, CocoRng::default())
    }

    /// A `rows` x `cols` table whose draws come from `seed`. Two sketches built
    /// with the same seed and fed the same updates hold identical tables.
    pub fn with_dimensions_and_seed(rows: usize, cols: usize, seed: u64) -> Self {
        Self::with_rng(rows, cols, CocoRng::seeded(seed))
    }

    fn with_rng(rows: usize, cols: usize, rng: CocoRng) -> Self {
        CocoSketch {
            cols,
            rows,
            table: Vector2D::from_fn(rows, cols, |_, _| CocoBucket::default()),
            rng,
            _hasher: PhantomData,
        }
    }

    /// Bytes this sketch holds: the struct, the bucket table and the stored
    /// keys' owned bytes.
    pub fn memory_bytes(&self) -> usize {
        let keys: usize = self
            .table
            .as_slice()
            .iter()
            .filter_map(|b| b.full_key.as_ref().map(String::capacity))
            .sum();
        size_of::<Self>() + size_of_val(self.table.as_slice()) + keys
    }

    /// Adds `v` to `key` using the paper's stochastic variance-optimized update.
    ///
    /// The `rows` mapped buckets are scanned for `key` first; a match absorbs `v`
    /// directly. Otherwise the whole increment lands in the smallest of them,
    /// drawn uniformly at random when several share that smallest value, and
    /// that bucket's key is replaced with `key` with probability `v / val`.
    pub fn update_weighted(&mut self, key: &str, weight: u64) {
        if self.rows == 0 || self.cols == 0 {
            return;
        }
        let key_input = DataInput::Str(key);
        let mut victim = (0usize, 0usize);
        let mut victim_val = u64::MAX;
        let mut tied = 0u32;

        for i in 0..self.rows {
            let idx = H::hash64_seeded(i, &key_input) as usize % self.cols;
            crate::analytics::ops::add(1);
            let bucket = &self.table[i][idx];
            if bucket.full_key.as_deref() == Some(key) {
                self.table[i][idx].val += weight;
                return;
            }
            if bucket.val < victim_val {
                victim_val = bucket.val;
                victim = (i, idx);
                tied = 1;
            } else if bucket.val == victim_val {
                // reservoir sampling: the n-th tie takes the slot with probability 1/n.
                // The paper randomizes ties; yindazhang/CocoSketch keeps the first.
                tied += 1;
                if self.rng.below(tied) == 0 {
                    victim = (i, idx);
                }
            }
        }

        crate::analytics::ops::add(1);
        let bucket = &mut self.table[victim.0][victim.1];
        bucket.val += weight;
        let elected = match bucket.full_key {
            None => true,
            Some(_) => {
                let draw = self.rng.unit();
                weight as f64 > draw * bucket.val as f64
            }
        };
        if elected {
            bucket.update_key(key);
        }
    }

    /// Frequency estimate for `key` as defined by the paper: the sum of the `rows`
    /// mapped buckets that currently hold `key`.
    pub fn estimate(&self, key: &str) -> u64 {
        if self.rows == 0 || self.cols == 0 {
            return 0;
        }
        let key_input = DataInput::Str(key);
        let mut total = 0;
        for i in 0..self.rows {
            let idx = H::hash64_seeded(i, &key_input) as usize % self.cols;
            crate::analytics::ops::add(1);
            if self.table[i][idx].full_key.as_deref() == Some(key) {
                total += self.table[i][idx].val;
            }
        }
        total
    }

    /// Every recorded flow as a `(full key, estimated size)` pair, which is the
    /// paper's query front-end table. An insert leaves a key in at most one
    /// bucket, so no key is yielded twice.
    pub fn recorded_flows(&self) -> impl Iterator<Item = (&str, u64)> {
        (0..self.rows).flat_map(move |i| {
            (0..self.cols).filter_map(move |j| {
                crate::analytics::ops::add(1);
                let bucket = &self.table[i][j];
                bucket.full_key.as_deref().map(|key| (key, bucket.val))
            })
        })
    }

    /// The paper's `SELECT g(k_F), SUM(Size) ... GROUP BY g(k_F)`: every
    /// recorded flow folded onto its partial key in one pass over the table.
    pub fn group_by<F>(&self, project: F) -> HashMap<String, u64>
    where
        F: for<'a> Fn(&'a str) -> &'a str,
    {
        let mut groups: HashMap<String, u64> = HashMap::new();
        for (full, val) in self.recorded_flows() {
            *groups.entry(project(full).to_string()).or_insert(0) += val;
        }
        groups
    }

    /// the udf parameter takes in full key first, and then partial key
    pub fn estimate_with_udf<F>(&self, partial_key: &str, udf: F) -> u64
    where
        F: Fn(&str, &str) -> bool,
    {
        self.recorded_flows()
            .filter(|&(full, _)| udf(full, partial_key))
            .map(|(_, val)| val)
            .sum()
    }

    /// Partial-key query in the shape of the paper's `GROUP BY g(k_F)`: sums
    /// every occupied bucket whose stored full key projects to `partial_key`.
    pub fn estimate_projected<F>(&self, partial_key: &str, project: F) -> u64
    where
        F: for<'a> Fn(&'a str) -> &'a str,
    {
        self.recorded_flows()
            .filter(|&(full, _)| project(full) == partial_key)
            .map(|(_, val)| val)
            .sum()
    }

    /// Sums every bucket whose stored key contains `partial_key` anywhere.
    /// Containment is not a key projection: `"k1"` also collects `k10` and
    /// `k100`. Use [`Self::estimate_projected`] or [`Self::estimate`].
    pub fn estimate_substring(&self, partial_key: &str) -> u64 {
        self.recorded_flows()
            .filter(|&(full, _)| full.contains(partial_key))
            .map(|(_, val)| val)
            .sum()
    }

    /// A seed for another sketch drawn from this one's generator; `None` when
    /// unseeded, whose draws already come from the thread generator.
    pub(crate) fn split_seed(&mut self) -> Option<u64> {
        self.rng.split()
    }

    /// Restarts the generator at `seed`.
    pub(crate) fn reseed(&mut self, seed: u64) {
        self.rng = CocoRng::seeded(seed);
    }

    pub fn merge(&mut self, other: &CocoSketch<H>) {
        assert_eq!(self.rows, other.rows, "Different rows, do nothing");
        assert_eq!(self.cols, other.cols, "Different cols, do nothing");
        for i in 0..self.rows {
            for cell in other.table.row_slice(i) {
                crate::analytics::ops::add(1);
                if let Some(k) = &cell.full_key {
                    self.update_weighted(k.as_str(), cell.val);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    const TEST_W: usize = 32;
    const TEST_D: usize = 4;

    /// Projection used by the grouping tests: the field before the `|`.
    fn before_pipe(full: &str) -> &str {
        full.split('|').next().unwrap_or(full)
    }

    #[test]
    fn update_then_estimate_matches_full_value_for_partial_key() {
        // cover end-to-end flow of inserting a key and querying with a substring
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        let key = "user:1234";

        coco.update_weighted(key, 3);
        coco.update_weighted(key, 2);

        let estimate = coco.estimate_substring("user");
        assert_eq!(estimate, 5);
        assert_eq!(coco.estimate(key), 5);
    }

    #[test]
    fn estimate_with_udf_allows_custom_partial_matching() {
        // ensure custom UDF matching logic aggregates only intended buckets
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        coco.update_weighted("region=us|id=1", 4);
        coco.update_weighted("region=eu|id=2", 6);

        fn matcher(full: &str, partial: &str) -> bool {
            full.contains(partial)
        }

        let total_us = coco.estimate_with_udf("us", matcher);
        assert_eq!(total_us, 4);

        let total_all = coco.estimate_with_udf("region", matcher);
        assert_eq!(total_all, 10);
    }

    fn table_of(coco: &CocoSketch) -> Vec<(Option<String>, u64)> {
        (0..coco.rows)
            .flat_map(|i| (0..coco.cols).map(move |j| (i, j)))
            .map(|(i, j)| (coco.table[i][j].full_key.clone(), coco.table[i][j].val))
            .collect()
    }

    #[test]
    fn equal_seeds_build_identical_tables() {
        let build = |seed: u64| {
            let mut left: CocoSketch = CocoSketch::with_dimensions_and_seed(2, 64, seed);
            let mut right: CocoSketch = CocoSketch::with_dimensions_and_seed(2, 64, seed + 1);
            for i in 0..20_000u64 {
                let key = format!("flow::{}", (i * i + 7 * i) % 512);
                if i % 2 == 0 {
                    left.update_weighted(&key, 1);
                } else {
                    right.update_weighted(&key, 1);
                }
            }
            left.merge(&right);
            table_of(&left)
        };

        assert_eq!(build(7), build(7));
        assert_ne!(build(7), build(9));
    }

    #[test]
    fn tied_minimum_buckets_are_chosen_uniformly_at_random() {
        // every mapped bucket of a fresh table holds 0, so all TEST_D of them tie
        const TRIALS: usize = 2_000;
        let mut landings = [0usize; TEST_D];

        for trial in 0..TRIALS {
            let mut coco: CocoSketch =
                CocoSketch::with_dimensions_and_seed(TEST_D, TEST_W, trial as u64);
            coco.update_weighted("flow::tie-probe", 1);
            let row = (0..TEST_D)
                .find(|i| {
                    (0..TEST_W)
                        .any(|j| coco.table[*i][j].full_key.as_deref() == Some("flow::tie-probe"))
                })
                .expect("the probe key must land somewhere");
            landings[row] += 1;
        }

        // uniform over 4 rows puts 500 in each; the band is ~15 sigma wide either way
        for (row, count) in landings.iter().enumerate() {
            assert!(
                *count > TRIALS / 10 && *count < TRIALS * 2 / 5,
                "row {row} took {count} of {TRIALS} landings, expected 200..800"
            );
        }
    }

    #[test]
    fn the_three_queries_disagree_on_a_key_that_prefixes_another() {
        // substring containment is not a key projection: "k1" also matches "k10"
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        coco.update_weighted("k1", 7);
        coco.update_weighted("k10", 5);

        assert_eq!(coco.estimate_substring("k1"), 12);
        assert_eq!(coco.estimate("k1"), 7);
        assert_eq!(coco.estimate_projected("k1", |full| full), 7);
    }

    #[test]
    fn estimate_projected_aggregates_full_keys_sharing_a_partial_key() {
        // the paper's figure 7: two full keys on one srcip sum to that srcip
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        coco.update_weighted("19.98.10.26|80", 521);
        coco.update_weighted("19.98.10.26|443", 520);
        coco.update_weighted("34.52.73.17|118", 856);

        fn srcip(full: &str) -> &str {
            full.split('|').next().unwrap_or(full)
        }

        assert_eq!(coco.estimate_projected("19.98.10.26", srcip), 1041);
        assert_eq!(coco.estimate_projected("34.52.73.17", srcip), 856);
    }

    #[test]
    fn recorded_flows_yields_each_occupied_bucket_once() {
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        for i in 0..20u64 {
            coco.update_weighted(&format!("flow::{i}"), i + 1);
        }

        let occupied = (0..TEST_D)
            .flat_map(|i| (0..TEST_W).map(move |j| (i, j)))
            .filter(|(i, j)| coco.table[*i][*j].full_key.is_some())
            .count();

        let listed: Vec<(&str, u64)> = coco.recorded_flows().collect();
        assert_eq!(listed.len(), occupied, "one entry per occupied bucket");

        let unique: HashSet<&str> = listed.iter().map(|(key, _)| *key).collect();
        assert_eq!(unique.len(), listed.len(), "no key may be listed twice");
    }

    #[test]
    fn group_by_agrees_with_per_key_projected_queries() {
        // the one-pass grouping and the per-key scan must never disagree
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        for i in 0..60u64 {
            coco.update_weighted(&format!("fam{}|item{i}", i % 5), i % 7 + 1);
        }

        let grouped = coco.group_by(before_pipe);
        assert!(!grouped.is_empty(), "the workload must record something");
        for (partial, total) in &grouped {
            assert_eq!(
                *total,
                coco.estimate_projected(partial, before_pipe),
                "group_by and estimate_projected disagree on {partial}"
            );
        }
    }

    #[test]
    fn group_by_preserves_the_inserted_mass() {
        // an 8x2 table against far more keys forces eviction; mass still holds
        let mut coco: CocoSketch = CocoSketch::with_dimensions(2, 8);
        let mut total = 0u64;
        for i in 0..400u64 {
            coco.update_weighted(&format!("fam{}|item{}", i % 6, i % 37), 3);
            total += 3;
        }

        assert_eq!(total, 1_200);
        assert_eq!(coco.group_by(before_pipe).values().sum::<u64>(), total);
    }

    #[test]
    fn group_by_reproduces_the_papers_figure_seven() {
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        coco.update_weighted("19.98.10.26|80", 521);
        coco.update_weighted("19.98.10.26|443", 520);
        coco.update_weighted("34.52.73.17|118", 856);

        let grouped = coco.group_by(before_pipe);
        assert_eq!(grouped.len(), 2, "two distinct srcips");
        assert_eq!(grouped["19.98.10.26"], 1_041);
        assert_eq!(grouped["34.52.73.17"], 856);
    }

    #[test]
    fn a_key_occupies_at_most_one_bucket_per_row() {
        // the match scan covers every row before a victim is chosen, so a key
        // already resident in a later row never gains a second home
        let mut coco: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        let key = "flow::single-home";

        for _ in 0..64 {
            coco.update_weighted(key, 1);
        }

        let homes = (0..TEST_D)
            .flat_map(|i| (0..TEST_W).map(move |j| (i, j)))
            .filter(|(i, j)| coco.table[*i][*j].full_key.as_deref() == Some(key))
            .count();
        assert_eq!(homes, 1, "key must live in exactly one bucket");
        assert_eq!(coco.estimate(key), 64);
    }

    #[test]
    fn estimate_never_exceeds_the_inserted_mass() {
        // biased replacement is unbiased in expectation but never invents mass
        // beyond what the whole table holds
        let mut coco: CocoSketch = CocoSketch::with_dimensions(2, 8);
        let mut total = 0u64;
        for i in 0..500u64 {
            coco.update_weighted(&format!("k{}", i % 40), 3);
            total += 3;
        }

        let table_mass: u64 = (0..2)
            .flat_map(|i| (0..8).map(move |j| (i, j)))
            .map(|(i, j)| coco.table[i][j].val)
            .sum();
        assert_eq!(table_mass, total, "the table conserves the inserted mass");
        for i in 0..40u64 {
            assert!(coco.estimate(&format!("k{i}")) <= total);
        }
    }

    #[test]
    fn merge_combines_tables_without_losing_counts() {
        // verify merging replays entries so both sketches contribute to totals
        let mut left: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);
        let mut right: CocoSketch = CocoSketch::with_dimensions(TEST_D, TEST_W);

        left.update_weighted("alpha:key", 7);
        right.update_weighted("beta:key", 11);

        left.merge(&right);

        assert_eq!(left.estimate_substring("alpha"), 7);
        assert_eq!(left.estimate_substring("beta"), 11);
    }
}
