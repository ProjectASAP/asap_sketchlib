# API: HashSketchEnsemble

Status: `Ready`

## Purpose

Group multiple compatible sketches that share a hash layout so the hash is
computed once per insert and fanned out to every sketch in the ensemble.
Supports both frequency sketches (CountMinSketch, CountSketch) and cardinality sketches
(HyperLogLog variants).

### Quick Example

```rust
use asap_sketchlib::*;
use asap_sketchlib::HashSketchEnsemble;

// Two CMS + one HLL sharing one hash per insert
let mut ensemble = HashSketchEnsemble::<DefaultXxHasher>::new(vec![
    CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
    CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
    HyperLogLog::<Ertl>::default().into(),
]).unwrap();

// Insert — hashes once, updates all 3 sketches
ensemble.update(&DataInput::U64(42));

// Query frequency (CMS at index 0)
let freq = ensemble.estimate(0, &DataInput::U64(42)).unwrap();

// Query cardinality (HLL at index 2)
let card = ensemble.cardinality(2).unwrap();

// Pre-computed hash path for hot loops
let hash = ensemble.hash_input(&DataInput::U64(42));
ensemble.update_with_hash(&hash);
let freq = ensemble.estimate_with_hash(0, &hash).unwrap();
```

### Motivation

Without an ensemble, sharing a hash across sketches requires manual
coordination:

```rust
let hash = hash_for_matrix_seeded_generic::<MyHasher>(0, rows, cols, &input);
cms_a.update_with_hash(&hash);
cms_b.update_with_hash(&hash);
hll.update_with_hash(HyperLogLog::<Classic>::canonical_hash(&input));
```

`HashSketchEnsemble` wraps this pattern into a single structure that manages
the hash configuration, validates dimensional compatibility, and exposes a
uniform insert/query API.

## Types

- `HashSketchEnsemble<H = DefaultXxHasher>` — the ensemble container, generic over the hasher.
- `EnsembleSketch` — enum wrapping the sketch variants that can live inside an ensemble: `CountMinFast`, `CountSketchFast`, `HllErtl`, `HllClassic`, `HllHip`.
- `EnsembleHash` — one input's hashes: `matrix`, the shared matrix hash, present when the ensemble holds a matrix sketch, and `canonical`, the hash a standalone HyperLogLog reads, present when it holds an HLL.

## Compatible Sketches

Only sketches with a prehashed insertion path are accepted:

- `CountMinSketch<_, FastPath, _>` — Count-Min Sketch (fast path)
- `CountSketch<_, FastPath, _>` — Count (Count Sketch, fast path)
- `HyperLogLog<Ertl>` / `HyperLogLog<Classic>` / `HyperLogLogHip`

All matrix-backed sketches (CMS / `CountSketch`) in one ensemble must share the same hash layout (rows × cols dimensions). HLL sketches read the canonical hash a standalone HLL reads, computed once per insert beside the matrix hash, so an HLL in an ensemble holds the registers a standalone HLL fed the same keys holds, and the two merge.

## Construction

```rust
fn new(sketches: Vec<EnsembleSketch>) -> Result<Self, &'static str>
fn push(&mut self, sketch: EnsembleSketch) -> Result<(), &'static str>
```

Sketches are converted into `EnsembleSketch` via `From` impls, so you can use `.into()`:

```rust
use asap_sketchlib::{
    CountMinSketch, CountSketch, FastPath, Vector2D, DefaultXxHasher,
    HyperLogLog, Ertl,
};
use asap_sketchlib::sketch_framework::hashlayer::{EnsembleSketch, HashSketchEnsemble};

let ensemble = HashSketchEnsemble::<DefaultXxHasher>::new(vec![
    CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
    CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 4096).into(),
    HyperLogLog::<Ertl>::default().into(),
]).expect("compatible sketches");
```

## Hashing

```rust
fn hash_input(&self, input: &DataInput) -> EnsembleHash
```

Computes the hashes the ensemble's members read: the matrix hash under its layout and hasher `H` when it holds a matrix sketch, and the canonical hash when it holds an HLL. A hash computed before a `push` may lack the part a pushed sketch reads, and inserting it panics.

## Insertion

```rust
fn update(&mut self, val: &DataInput)
fn update_with_hash(&mut self, hash: &EnsembleHash)
fn update_at(&mut self, indices: &[usize], val: &DataInput)
fn update_at_with_hash(&mut self, indices: &[usize], hash: &EnsembleHash)
fn update_batch(&mut self, values: &[DataInput])
fn update_batch_with_hashes(&mut self, hashes: &[EnsembleHash])
fn update_batch_at(&mut self, indices: &[usize], values: &[DataInput])
fn update_batch_at_with_hashes(&mut self, indices: &[usize], hashes: &[EnsembleHash])
```

`update` hashes once and fans out to all sketches. The `_at` variants target specific sketch indices. The `bulk_` variants accept slices for batch processing.

## Query

Frequency and cardinality queries are split because CMS/`CountSketch` and HLL answer fundamentally different questions.

### Frequency (CMS / Count only)

```rust
fn estimate(&self, index: usize, val: &DataInput) -> Result<f64, &'static str>
fn estimate_with_hash(&self, index: usize, hash: &EnsembleHash) -> Result<f64, &'static str>
```

Returns an error if the index is out of bounds or the sketch is not a frequency sketch.

### Cardinality (HLL only)

```rust
fn cardinality(&self, index: usize) -> Result<f64, &'static str>
```

Returns an error if the index is out of bounds or the sketch is not an HLL variant.

### Accessors

```rust
fn len(&self) -> usize
fn is_empty(&self) -> bool
fn get(&self, index: usize) -> Option<&EnsembleSketch>
fn get_mut(&mut self, index: usize) -> Option<&mut EnsembleSketch>
```

## Merge

No ensemble-level merge API.

## Serialization

No dedicated serialization API.

## Caveats

- All matrix-backed sketches in one ensemble must have identical dimensions.
- Calling `estimate` on an HLL sketch returns an error; use `cardinality` instead (and vice versa).

## Status

Core optimization layer; actively used and tested.
