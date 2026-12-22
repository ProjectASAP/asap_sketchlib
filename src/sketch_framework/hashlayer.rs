//! Hash-layer: group sketches that share a compatible hash so the hash is
//! computed once per insert and fanned out to every sketch in the layer.
//!
//! # Motivation
//!
//! If you have two Count-Min Sketches of the same shape, inserting a key into
//! both normally requires hashing the key twice — producing identical results.
//! `HashSketchEnsemble` eliminates that redundancy: it hashes each input once and
//! forwards the result to every sketch it manages.
//!
//! # Which sketches can live in a `HashSketchEnsemble`
//!
//! Only sketches with a true prehashed insertion path are accepted:
//!
//! * `CountMinSketch<_, FastPath, _>` — Count-Min Sketch (fast path)
//! * `CountSketch<_, FastPath, _>` — Count Sketch (fast path)
//! * `HyperLogLog<Ertl>` / `HyperLogLog<Classic>` / `HyperLogLogHip`
//!
//! All matrix-backed sketches (CMS / Count) in one layer must agree on the
//! same hash layout (determined by rows × cols dimensions). HLL sketches read
//! the canonical hash a standalone HLL reads, computed once per insert beside
//! the matrix hash, so an HLL holds the same registers inside an ensemble or
//! out of it.
//!
//! # Querying
//!
//! Because frequency sketches (CMS, Count) and cardinality sketches (HLL)
//! answer fundamentally different questions, the query API is split:
//!
//! * [`HashSketchEnsemble::estimate`] / [`HashSketchEnsemble::estimate_with_hash`] — frequency
//!   estimate for a key (CMS / Count only).
//! * [`HashSketchEnsemble::cardinality`] — distinct-count estimate (HLL only).

use crate::{
    Classic, CountMinSketch, CountSketch, DEFAULT_CANONICAL_SEED_INDEX, DataInput, DefaultXxHasher,
    Ertl, FastPath, HyperLogLog, HyperLogLogHip, MatrixHash, MatrixHashLayout, SketchHasher,
    Vector1D, hash_for_matrix_seeded_with_layout_generic, hash_layout_for_matrix, hash64_seeded,
    sketch_framework::sketch_catalog::{CountMinFastOps, CountSketchFastOps},
};
use std::marker::PhantomData;

// Pre-computed hash configuration derived from matrix dimensions.
// Stored once so `hash_input` can avoid recomputing the layout on every call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct HashConfig {
    layout: MatrixHashLayout,
    rows: usize,
}

impl HashConfig {
    fn from_dimensions(rows: usize, cols: usize) -> Self {
        HashConfig {
            layout: hash_layout_for_matrix(rows, cols),
            rows,
        }
    }

    fn hash_for_input<H>(&self, input: &DataInput) -> MatrixHash
    where
        H: SketchHasher<HashType = MatrixHash>,
    {
        hash_for_matrix_seeded_with_layout_generic::<H>(0, self.layout, self.rows, input)
    }
}

/// One input's hashes for an ensemble: the matrix hash its matrix sketches
/// read, present when it holds one, and the canonical hash its HyperLogLogs
/// read, present when it holds one.
#[derive(Clone, Debug)]
pub struct EnsembleHash {
    /// The shared matrix hash.
    pub matrix: Option<MatrixHash>,
    /// The canonical-seed 64-bit hash a standalone HyperLogLog reads.
    pub canonical: Option<u64>,
}

impl EnsembleHash {
    fn matrix(&self) -> &MatrixHash {
        self.matrix
            .as_ref()
            .expect("a matrix sketch needs the hash of an ensemble holding one")
    }

    fn canonical(&self) -> u64 {
        self.canonical
            .expect("a HyperLogLog needs the hash of an ensemble holding one")
    }
}

/// Type-erased sketch variants that can share one hash computation.
pub enum EnsembleSketch {
    /// Fast-path Count-Min sketch.
    CountMinFast(Box<dyn CountMinFastOps>),
    /// Fast-path Count Sketch.
    CountSketchFast(Box<dyn CountSketchFastOps>),
    /// Ertl-MLE HyperLogLog.
    HllErtl(HyperLogLog<Ertl>),
    /// Classic HyperLogLog.
    HllClassic(HyperLogLog<Classic>),
    /// HIP HyperLogLog.
    HllHip(HyperLogLogHip),
}

impl EnsembleSketch {
    /// Returns a short sketch family label.
    pub fn sketch_type(&self) -> &'static str {
        match self {
            EnsembleSketch::CountMinFast(_) => "CountMinSketch",
            EnsembleSketch::CountSketchFast(_) => "CountSketch",
            EnsembleSketch::HllErtl(_)
            | EnsembleSketch::HllClassic(_)
            | EnsembleSketch::HllHip(_) => "HLL",
        }
    }

    fn is_hll(&self) -> bool {
        matches!(
            self,
            EnsembleSketch::HllErtl(_) | EnsembleSketch::HllClassic(_) | EnsembleSketch::HllHip(_)
        )
    }

    fn hash_config(&self) -> Option<HashConfig> {
        match self {
            EnsembleSketch::CountMinFast(s) => {
                Some(HashConfig::from_dimensions(s.rows(), s.cols()))
            }
            EnsembleSketch::CountSketchFast(s) => {
                Some(HashConfig::from_dimensions(s.rows(), s.cols()))
            }
            EnsembleSketch::HllErtl(_)
            | EnsembleSketch::HllClassic(_)
            | EnsembleSketch::HllHip(_) => None,
        }
    }

    /// Inserts a precomputed hash into the sketch. Panics when `hash` lacks
    /// the part this sketch reads.
    pub fn update_with_hash(&mut self, hash: &EnsembleHash) {
        match self {
            EnsembleSketch::CountMinFast(sketch) => sketch.update_with_hash(hash.matrix()),
            EnsembleSketch::CountSketchFast(sketch) => sketch.update_with_hash(hash.matrix()),
            EnsembleSketch::HllErtl(hll) => hll.update_with_hash(hash.canonical()),
            EnsembleSketch::HllClassic(hll) => hll.update_with_hash(hash.canonical()),
            EnsembleSketch::HllHip(hll) => hll.update_with_hash(hash.canonical()),
        }
    }

    /// Bytes this sketch holds: the enum, and a boxed sketch's whole
    /// allocation or an inline sketch's heap.
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                EnsembleSketch::CountMinFast(sketch) => sketch.memory_bytes(),
                EnsembleSketch::CountSketchFast(sketch) => sketch.memory_bytes(),
                EnsembleSketch::HllErtl(hll) => hll.memory_bytes() - size_of_val(hll),
                EnsembleSketch::HllClassic(hll) => hll.memory_bytes() - size_of_val(hll),
                EnsembleSketch::HllHip(hll) => hll.memory_bytes() - size_of_val(hll),
            }
    }

    /// Returns the frequency estimate for a key.
    /// `Some(f64)` for CMS / Count, `None` for HLL.
    pub fn estimate_with_hash(&self, hash: &EnsembleHash) -> Option<f64> {
        match self {
            EnsembleSketch::CountMinFast(sketch) => Some(sketch.estimate_with_hash(hash.matrix())),
            EnsembleSketch::CountSketchFast(sketch) => {
                Some(sketch.estimate_with_hash(hash.matrix()))
            }
            EnsembleSketch::HllErtl(_)
            | EnsembleSketch::HllClassic(_)
            | EnsembleSketch::HllHip(_) => None,
        }
    }

    /// Returns the cardinality (distinct-count) estimate.
    /// `Some(f64)` for HLL, `None` for CMS / Count.
    pub fn cardinality(&self) -> Option<f64> {
        match self {
            EnsembleSketch::HllErtl(hll) => Some(hll.estimate() as f64),
            EnsembleSketch::HllClassic(hll) => Some(hll.estimate() as f64),
            EnsembleSketch::HllHip(hll) => Some(hll.estimate() as f64),
            EnsembleSketch::CountMinFast(_) | EnsembleSketch::CountSketchFast(_) => None,
        }
    }
}

impl<S, H> From<CountMinSketch<S, FastPath, H>> for EnsembleSketch
where
    H: SketchHasher<HashType = MatrixHash> + 'static,
    S: crate::MatrixStorage + crate::FastPathHasher<H> + 'static,
    S::Counter: Copy
        + PartialOrd
        + From<i32>
        + std::ops::AddAssign
        + crate::common::structure_utils::ToF64
        + 'static,
{
    fn from(value: CountMinSketch<S, FastPath, H>) -> Self {
        EnsembleSketch::CountMinFast(Box::new(value))
    }
}

impl<S, H> From<CountSketch<S, FastPath, H>> for EnsembleSketch
where
    H: SketchHasher<HashType = MatrixHash> + 'static,
    S: crate::MatrixStorage + crate::FastPathHasher<H> + 'static,
    S::Counter: crate::sketches::countsketch::CountSketchCounter + 'static,
{
    fn from(value: CountSketch<S, FastPath, H>) -> Self {
        EnsembleSketch::CountSketchFast(Box::new(value))
    }
}

impl From<HyperLogLog<Ertl>> for EnsembleSketch {
    fn from(value: HyperLogLog<Ertl>) -> Self {
        EnsembleSketch::HllErtl(value)
    }
}

impl From<HyperLogLog<Classic>> for EnsembleSketch {
    fn from(value: HyperLogLog<Classic>) -> Self {
        EnsembleSketch::HllClassic(value)
    }
}

impl From<HyperLogLogHip> for EnsembleSketch {
    fn from(value: HyperLogLogHip) -> Self {
        EnsembleSketch::HllHip(value)
    }
}

/// A group of sketches that reuse one shared hash per insert.
pub struct HashSketchEnsemble<H = DefaultXxHasher>
where
    H: SketchHasher<HashType = MatrixHash> + 'static,
{
    sketches: Vector1D<EnsembleSketch>,
    hash_config: Option<HashConfig>,
    holds_hll: bool,
    _hasher: PhantomData<H>,
}

impl<H> HashSketchEnsemble<H>
where
    H: SketchHasher<HashType = MatrixHash> + 'static,
{
    /// Creates an ensemble from a list of compatible sketches.
    pub fn new(sketches: Vec<EnsembleSketch>) -> Result<Self, &'static str> {
        let hash_config = Self::validate_sketches(&sketches)?;
        let holds_hll = sketches.iter().any(EnsembleSketch::is_hll);
        Ok(HashSketchEnsemble {
            sketches: Vector1D::from_vec(sketches),
            hash_config,
            holds_hll,
            _hasher: PhantomData,
        })
    }

    /// Adds one compatible sketch to the ensemble.
    pub fn push(&mut self, sketch: EnsembleSketch) -> Result<(), &'static str> {
        let sketch_cfg = sketch.hash_config();
        match (self.hash_config, sketch_cfg) {
            (Some(layer_cfg), Some(sketch_cfg)) if layer_cfg != sketch_cfg => {
                return Err(
                    "all matrix sketches in a HashSketchEnsemble must share the same dimensions",
                );
            }
            (None, Some(sketch_cfg)) => {
                self.hash_config = Some(sketch_cfg);
            }
            _ => {}
        }
        self.holds_hll |= sketch.is_hll();
        self.sketches.push(sketch);
        Ok(())
    }

    fn validate_sketches(sketches: &[EnsembleSketch]) -> Result<Option<HashConfig>, &'static str> {
        let mut layer_cfg = None;
        for sketch in sketches {
            if let Some(cfg) = sketch.hash_config() {
                match layer_cfg {
                    Some(existing) if existing != cfg => {
                        return Err(
                            "all matrix sketches in a HashSketchEnsemble must share the same dimensions",
                        );
                    }
                    None => layer_cfg = Some(cfg),
                    _ => {}
                }
            }
        }
        Ok(layer_cfg)
    }

    // -- Hashing --------------------------------------------------------------

    /// Compute the shared hash for an input using this layer's hash
    /// configuration and hasher `H`.
    pub fn hash_input(&self, input: &DataInput) -> EnsembleHash {
        EnsembleHash {
            matrix: self.matrix_hash(input),
            canonical: self
                .holds_hll
                .then(|| hash64_seeded(DEFAULT_CANONICAL_SEED_INDEX, input)),
        }
    }

    fn matrix_hash(&self, input: &DataInput) -> Option<MatrixHash> {
        self.hash_config.map(|cfg| cfg.hash_for_input::<H>(input))
    }

    // -- Insertion -------------------------------------------------------------

    /// Hash `val` once and insert into every sketch in the layer.
    pub fn update(&mut self, val: &DataInput) {
        let hash = self.hash_input(val);
        crate::analytics::ops::add(self.sketches.len());
        for i in 0..self.sketches.len() {
            self.sketches[i].update_with_hash(&hash);
        }
    }

    /// Insert a pre-computed hash into every sketch in the layer.
    pub fn update_with_hash(&mut self, hash: &EnsembleHash) {
        crate::analytics::ops::add(self.sketches.len());
        for i in 0..self.sketches.len() {
            self.sketches[i].update_with_hash(hash);
        }
    }

    /// Hash `val` once and insert into the sketches at `indices` only.
    pub fn update_at(&mut self, indices: &[usize], val: &DataInput) {
        let hash = self.hash_input(val);
        for &idx in indices {
            if idx < self.sketches.len() {
                crate::analytics::ops::add(1);
                self.sketches[idx].update_with_hash(&hash);
            }
        }
    }

    /// Insert a pre-computed hash into the sketches at `indices` only.
    pub fn update_at_with_hash(&mut self, indices: &[usize], hash: &EnsembleHash) {
        for &idx in indices {
            if idx < self.sketches.len() {
                crate::analytics::ops::add(1);
                self.sketches[idx].update_with_hash(hash);
            }
        }
    }

    /// Insert a batch of inputs into every sketch in the layer.
    pub fn update_batch(&mut self, values: &[DataInput]) {
        for value in values {
            self.update(value);
        }
    }

    /// Insert a batch of pre-computed hashes into every sketch in the layer.
    pub fn update_batch_with_hashes(&mut self, hashes: &[EnsembleHash]) {
        for hash in hashes {
            self.update_with_hash(hash);
        }
    }

    /// Insert a batch of inputs into the sketches at `indices` only.
    pub fn update_batch_at(&mut self, indices: &[usize], values: &[DataInput]) {
        for value in values {
            self.update_at(indices, value);
        }
    }

    /// Insert a batch of pre-computed hashes into the sketches at `indices` only.
    pub fn update_batch_at_with_hashes(&mut self, indices: &[usize], hashes: &[EnsembleHash]) {
        for hash in hashes {
            self.update_at_with_hash(indices, hash);
        }
    }

    // -- Querying: frequency --------------------------------------------------

    /// Frequency estimate for a key at the given sketch index.
    ///
    /// Returns an error if the index is out of bounds or the sketch is not a
    /// frequency sketch (CMS / Count).
    pub fn estimate(&self, index: usize, val: &DataInput) -> Result<f64, &'static str> {
        if index >= self.sketches.len() {
            return Err("index out of bounds");
        }
        // Only matrix sketches answer a frequency query.
        let hash = EnsembleHash {
            matrix: self.matrix_hash(val),
            canonical: None,
        };
        crate::analytics::ops::add(1);
        self.sketches[index]
            .estimate_with_hash(&hash)
            .ok_or("sketch at this index is not a frequency sketch")
    }

    /// Frequency estimate using a pre-computed hash.
    pub fn estimate_with_hash(
        &self,
        index: usize,
        hash: &EnsembleHash,
    ) -> Result<f64, &'static str> {
        if index >= self.sketches.len() {
            return Err("index out of bounds");
        }
        crate::analytics::ops::add(1);
        self.sketches[index]
            .estimate_with_hash(hash)
            .ok_or("sketch at this index is not a frequency sketch")
    }

    // -- Querying: cardinality ------------------------------------------------

    /// Cardinality (distinct-count) estimate at the given sketch index.
    ///
    /// Returns an error if the index is out of bounds or the sketch is not an
    /// HLL variant.
    pub fn cardinality(&self, index: usize) -> Result<f64, &'static str> {
        if index >= self.sketches.len() {
            return Err("index out of bounds");
        }
        crate::analytics::ops::add(1);
        self.sketches[index]
            .cardinality()
            .ok_or("sketch at this index is not a cardinality sketch")
    }

    // -- Accessors ------------------------------------------------------------

    /// Bytes this ensemble holds: the struct, its sketch slots and each
    /// sketch's own bytes ([`EnsembleSketch::memory_bytes`]).
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.sketches.capacity() * size_of::<EnsembleSketch>()
            + self
                .sketches
                .iter()
                .map(|s| s.memory_bytes() - size_of::<EnsembleSketch>())
                .sum::<usize>()
    }

    /// Returns the number of sketches in the ensemble.
    pub fn len(&self) -> usize {
        self.sketches.len()
    }

    /// Returns `true` when the ensemble is empty.
    pub fn is_empty(&self) -> bool {
        self.sketches.is_empty()
    }

    /// Returns one sketch by index.
    pub fn get(&self, index: usize) -> Option<&EnsembleSketch> {
        if index < self.sketches.len() {
            Some(&self.sketches[index])
        } else {
            None
        }
    }

    /// Returns one sketch by index mutably.
    pub fn get_mut(&mut self, index: usize) -> Option<&mut EnsembleSketch> {
        if index < self.sketches.len() {
            Some(&mut self.sketches[index])
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::sample_zipf_u64;
    use crate::{Ertl, HyperLogLog, Vector2D};
    use std::collections::HashMap;

    const SAMPLE_SIZE: usize = 10_000;
    const ZIPF_DOMAIN: usize = 1_000;
    const ZIPF_EXPONENT: f64 = 1.5;
    const SEED: u64 = 42;
    const ERROR_TOLERANCE: f64 = 0.1;

    fn create_baseline(data: &[u64]) -> HashMap<u64, i64> {
        let mut baseline = HashMap::new();
        for &value in data {
            *baseline.entry(value).or_insert(0) += 1;
        }
        baseline
    }

    fn relative_error(estimate: f64, truth: i64) -> f64 {
        if truth == 0 {
            if estimate == 0.0 { 0.0 } else { 1.0 }
        } else {
            ((estimate - truth as f64).abs()) / (truth as f64)
        }
    }

    fn default_layer() -> HashSketchEnsemble<DefaultXxHasher> {
        HashSketchEnsemble::new(vec![
            CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
            CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
        ])
        .expect("compatible sketches")
    }

    #[test]
    fn test_update_and_estimate() {
        let data = sample_zipf_u64(ZIPF_DOMAIN, ZIPF_EXPONENT, SAMPLE_SIZE, SEED);
        let baseline = create_baseline(&data);

        let mut layer = default_layer();
        assert_eq!(layer.len(), 2);

        for &value in &data {
            layer.update(&DataInput::U64(value));
        }

        let mut cms_errors = Vec::new();
        let mut cs_errors = Vec::new();

        for (&key, &true_count) in baseline.iter().take(100) {
            let input = DataInput::U64(key);

            let cms_est = layer.estimate(0, &input).expect("CMS estimate");
            cms_errors.push(relative_error(cms_est, true_count));

            let cs_est = layer.estimate(1, &input).expect("CS estimate");
            cs_errors.push(relative_error(cs_est, true_count));
        }

        let avg_cms = cms_errors.iter().sum::<f64>() / cms_errors.len() as f64;
        let avg_cs = cs_errors.iter().sum::<f64>() / cs_errors.len() as f64;

        assert!(avg_cms < ERROR_TOLERANCE, "CMS avg error {avg_cms:.4}");
        assert!(avg_cs < ERROR_TOLERANCE, "CS avg error {avg_cs:.4}");
    }

    #[test]
    fn test_update_at_indices() {
        let data = sample_zipf_u64(ZIPF_DOMAIN, ZIPF_EXPONENT, SAMPLE_SIZE, SEED);
        let baseline = create_baseline(&data);

        let mut layer = default_layer();

        for &value in &data {
            layer.update_at(&[0], &DataInput::U64(value));
        }

        let sample_key = *baseline.keys().next().unwrap();
        let input = DataInput::U64(sample_key);

        let cms_est = layer.estimate(0, &input).expect("CMS estimate");
        assert!(cms_est > 0.0, "CMS at index 0 should have data");

        let cs_est = layer.estimate(1, &input).expect("CS estimate");
        assert_eq!(cs_est, 0.0, "CS at index 1 should be empty");
    }

    #[test]
    fn test_update_with_hash_matches_update() {
        let data = sample_zipf_u64(ZIPF_DOMAIN, ZIPF_EXPONENT, SAMPLE_SIZE, SEED);

        let mut layer_a = default_layer();
        let mut layer_b = default_layer();

        for &value in &data {
            let input = DataInput::U64(value);
            layer_a.update(&input);

            let hash = layer_b.hash_input(&input);
            layer_b.update_with_hash(&hash);
        }

        let probe = DataInput::U64(data[0]);
        let hash = layer_a.hash_input(&probe);

        let est_a = layer_a.estimate(0, &probe).unwrap();
        let est_b = layer_b.estimate_with_hash(0, &hash).unwrap();
        assert_eq!(est_a, est_b);
    }

    #[test]
    fn test_hll_cardinality() {
        let data = sample_zipf_u64(ZIPF_DOMAIN, ZIPF_EXPONENT, SAMPLE_SIZE, SEED);
        let baseline = create_baseline(&data);
        let true_cardinality = baseline.len();

        let mut layer: HashSketchEnsemble<DefaultXxHasher> =
            HashSketchEnsemble::new(vec![HyperLogLog::<Ertl>::default().into()])
                .expect("HLL-only layer");

        for &value in &data {
            layer.update(&DataInput::U64(value));
        }

        let hll_est = layer.cardinality(0).expect("HLL cardinality");
        let err = relative_error(hll_est, true_cardinality as i64);

        assert!(
            err < 0.02,
            "HLL cardinality error {err:.4} too high \
             (true: {true_cardinality}, estimate: {hll_est:.0})"
        );
    }

    #[test]
    fn test_estimate_on_hll_returns_error() {
        let layer: HashSketchEnsemble<DefaultXxHasher> =
            HashSketchEnsemble::new(vec![HyperLogLog::<Ertl>::default().into()])
                .expect("HLL-only layer");

        let result = layer.estimate(0, &DataInput::U64(42));
        assert!(result.is_err());
    }

    #[test]
    fn test_cardinality_on_cms_returns_error() {
        let layer = default_layer();
        let result = layer.cardinality(0);
        assert!(result.is_err());
    }

    #[test]
    fn test_direct_access() {
        let mut layer = default_layer();

        assert!(layer.get(0).is_some());
        assert!(layer.get(1).is_some());
        assert!(layer.get(2).is_none());

        let sketch = layer.get_mut(0).expect("mutable ref");
        assert_eq!(sketch.sketch_type(), "CountMinSketch");
    }

    #[test]
    fn test_bounds_checking() {
        let layer = default_layer();

        assert!(layer.estimate(999, &DataInput::U64(0)).is_err());
        assert!(layer.cardinality(999).is_err());

        let hash = layer.hash_input(&DataInput::U64(0));
        assert!(layer.estimate_with_hash(999, &hash).is_err());
    }

    #[test]
    fn test_custom_dimensions() {
        let mut layer: HashSketchEnsemble<DefaultXxHasher> = HashSketchEnsemble::new(vec![
            CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(5, 2048).into(),
            CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(5, 2048).into(),
        ])
        .expect("compatible sketches");
        assert_eq!(layer.len(), 2);
        assert!(!layer.is_empty());

        let data = sample_zipf_u64(ZIPF_DOMAIN, ZIPF_EXPONENT, SAMPLE_SIZE, SEED);
        for &value in &data {
            layer.update(&DataInput::U64(value));
        }

        let input = DataInput::U64(data[0]);
        assert!(layer.estimate(0, &input).unwrap() > 0.0);
        assert!(layer.estimate(1, &input).unwrap() > 0.0);
    }

    #[test]
    fn test_mixed_matrix_and_hll() {
        let mut layer = HashSketchEnsemble::<DefaultXxHasher>::new(vec![
            CountMinSketch::<Vector2D<i32>, FastPath>::default().into(),
            HyperLogLog::<Ertl>::default().into(),
        ])
        .expect("CMS + HLL layer");

        let data = sample_zipf_u64(ZIPF_DOMAIN, ZIPF_EXPONENT, SAMPLE_SIZE, SEED);
        let baseline = create_baseline(&data);

        for &value in &data {
            layer.update(&DataInput::U64(value));
        }

        let cms_est = layer
            .estimate(0, &DataInput::U64(data[0]))
            .expect("CMS estimate");
        assert!(cms_est > 0.0);

        let card = layer.cardinality(1).expect("HLL cardinality");
        let err = relative_error(card, baseline.len() as i64);
        assert!(err < 0.05, "HLL error {err:.4}");
    }

    #[test]
    fn test_push_compatible() {
        let mut layer: HashSketchEnsemble<DefaultXxHasher> = HashSketchEnsemble::new(vec![
            CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
        ])
        .expect("single CMS");

        let result =
            layer.push(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into());
        assert!(result.is_ok());
        assert_eq!(layer.len(), 2);
    }

    #[test]
    fn test_push_incompatible_rejected() {
        let mut layer: HashSketchEnsemble<DefaultXxHasher> = HashSketchEnsemble::new(vec![
            CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
        ])
        .expect("single CMS");

        let result =
            layer.push(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(5, 2048).into());
        assert!(result.is_err());
    }
}
