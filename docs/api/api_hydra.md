# API: Hydra

Status: `Ready`

## Purpose

Subpopulation sketching over a fixed schema of labelled key columns; an update
fans its row out into all `2^D - 1` non-empty subpopulations.

## Type/Struct

- `Hydra`

## Constructors

```rust
fn with_schema<S, I>(rows: usize, cols: usize, schema: I, prototype: HydraCounter) -> Result<Self, String>
fn with_standard_update(self) -> Result<Self, String>
```

UnivMon cells take the paper's one-layer update (§5) by default: each
`(Q, m)` pair updates only the deepest layer it is sampled into
(`UnivMon::update_weighted_terminal`), one Count Sketch and heap per cell
instead of two on average, and queries rebuild the sampled layers.

- While the heaps are incomplete this layout reads entropy off: one 64-key
  cell of a 300-value Zipf(1.1) stream reads 6.14 against an exact 5.71, and
  is exact with 256-key heaps. Size `heap_size` for the distinct values a
  cell holds when entropy matters.
- UnivMon's distinct-count proof ([UnivMon](./api_univmon.md#distinct-count-standard-mode))
  covers the standard update only.

`with_standard_update` opts into the standard update, which updates every
layer a pair is sampled into. `Err` for other counters, and for a grid whose
cells already hold data (a cell cannot change layout). The layout is carried
in the ASAPv1 metadata (`cell_one_layer_update`), so a decoded grid, an empty
one included, keeps it.

## Insert/Update

```rust
fn update(&mut self, key: &[&str], value: &DataInput, count: Option<i32>) -> Result<(), String>
```

UnivMon, Count-Min and Count Sketch cells count the pair `(Q, m)` of the
subpopulation and the value, the paper's accuracy-improving heuristic (§5), so
a subpopulation's item frequency reads only its own counts of `m`: colliding
subpopulations add counter noise, never their counts of `m`. KLL and
HyperLogLog cells count `m`, since they rank or count the values themselves.
The pair
is one `bytes` key: the subkey's length (`u32`, little-endian), the subkey, a
tag naming the value's `DataInput` variant and its little-endian bytes. The
value's type is part of the key (`I64(5)` and `U64(5)` are different values);
`Str` and `String` share a tag.

Every Hydra row hashes a pair independently, so two pairs of one
subpopulation that share a counter in one row's cell share one in another row
only by chance, and the median over rows removes such a collision as it
removes a colliding subpopulation:

- Count-Min and Count Sketch cells store no keys. Following the paper's §5
  ("One Large Hash per (Q_i, m_j) Pair"), the pair is hashed once, with the
  128-bit hash at seed index 0, and the hash is cut into one substring per
  Hydra row, from the low bits up. Each substring is the cell's column bits
  (`⌈log2 cols⌉` per cell row) followed, for a Count Sketch, by its sign bits
  (one per cell row); a Count-Min reads no sign, so it takes none. The bits
  are packed in the layout the cell reads (`hash_layout_for_matrix`). The
  paper relies on prior analyses showing that different substrings of one long
  hash are independent enough. A grid needing more than 128 bits hashes the
  pair again with the word index (`u32`, little-endian, from 1) appended for
  each further 128 bits; a cell row's column bits never straddle two words.
  The cut is worked out once per grid, when it is built or decoded.
  `cargo run --release --example hydra_update_cost` measures the update cost
  per cell update (best of 5 runs) for Count-Min, Count Sketch and UnivMon
  cells on a fixed workload, on any version of the crate.
- UnivMon cells keep their keys in heaps and re-hash them at query time, so
  row `i`'s cell counts the pair followed by `i` (`u32`, little-endian). Each
  heap key is therefore the pair plus 4 bytes; `query_top_k` strips the
  suffix.

## Query

```rust
fn query_key(&self, key: &[Option<&str>], query: &HydraQuery) -> Result<f64, String>
fn query_frequency(&self, key: &[Option<&str>], value: &DataInput) -> Result<f64, String>
fn query_cdf(&self, key: &[Option<&str>], threshold: f64) -> Result<f64, String>
fn query_group_total(&self, key: &[Option<&str>]) -> Result<f64, String>
fn query_top_k(&self, key: &[Option<&str>], k: usize) -> Result<Vec<(OwnedDataInput, f64)>, String>
fn schema(&self) -> &[String]
```

UnivMon cells (Hydra-sketch, §4.4):

- `query_frequency` returns the median over rows of the `(Q, m)` counter: the
  Count Sketch estimate of layer 0 (of the pair's own layer under the
  one-layer update). Colliding subpopulations add only Count Sketch noise,
  never their own counts of `m`.
- `query_top_k` collects the heap keys of the subpopulation from every layer
  of its `r` cells, estimates each as `query_frequency` does, and returns the
  `k` largest (positive estimates only, ties broken on the encoded key),
  values decoded back to `OwnedDataInput`. Other counters return an error.
- `query_key_from_heaps` answers `L1Norm`, `L2Norm`, `Cardinality` and
  `Entropy` from the queried subpopulation's own heap keys, as the paper's
  prototype does: each cell runs UnivMon's recurrence on those keys alone,
  and the median over rows is returned.
  Colliding subpopulations add nothing, but the heaps are shared by every
  subpopulation of the cell and the keys they evicted are missing. **No
  guarantee; it can under-count.** On the unit tests' fixed-seed stream
  (20 subpopulations, `w = 64`, 64-key heaps) the worst relative errors were
  all under-counts: standard update L1 −4.7%, L2 −1.0%, distinct −20.8%,
  entropy −6.0%; one-layer update L1 −37.2%, L2 −13.9%, distinct −16.7%,
  entropy −15.5%.
- The G-sums of `query_key` (`L1Norm`, `L2Norm`, `Cardinality`) are read
  from the whole cell. Over `(Q, m)` keys a cell's G-sum is the queried
  subpopulation's `G_i` plus each colliding subpopulation's own G-sum, the
  noise term of the paper's Theorem 2, so with probability `1 − δ`
  `G_i(1 − ε_US) ≤ Ĝ_i ≤ G_i(1 + ε_US) + ε·G_S`, where `G_S` is the G-sum
  over every subpopulation of the stream (the post-fan-out mass).
  `Entropy` is read from the whole cell as well, but it is not a G-sum (it
  divides `Σ f·log f` by `L1`), so Theorem 2 gives it no bound.

A key is positional and full width: one value per column on `update`, and on a
query `Some(v)` to constrain a column or `None` to leave it free, with at least
one constrained. `query_cdf` dispatches `HydraQuery::Cdf`.

`query_group_total` returns a subpopulation's total mass (`count by (g)`): the
minimum over rows of the subkey's cell `HydraCounter::total_mass()`. A Count-Min
cell's mass is its inner row sum, exact while each `i32` counter stays below
`2^31`; a KLL cell's is its retained weight, which is approximate once the KLL
compacts. Other counters return an error. The total is read from existing cell
state, so the wire format carries it unchanged.

Error bound (Count-Min cells). The statement uses an ideal uniform hash model in
which each row's column is independent of the other rows'. Let `n_Q` be the
subpopulation's true total, `N` the total inserted mass, `D` the number of key
columns, `w = cols` and `r = rows`. With non-negative counts a row's cell holds
`n_Q` plus the mass of every other subkey hashed to it. A column is a hash
slice of `ceil(log2 w)` bits taken modulo `w`, so two subkeys share a column
with probability `q = 1/w` when `w` is a power of two and `q <= 9/(8w)`
otherwise, and the expected excess
is at most `q M` for the post-fan-out mass `M = N (2^D - 1)`. By Markov a row
exceeds `n_Q + 4M/w` with probability at most `qw/4`, and the minimum exceeds it
only if every row does:

`n_Q <= estimate <= n_Q + 4 N (2^D - 1) / w` with probability at least
`1 - (9/32)^r`, and at least `1 - (1/4)^r` when `w` is a power of two.

Negative counts void the bound.

Grids written before cells counted `(Q, m)` pairs carry bare-value keys
(UnivMon `cell_key_type` `"u64"`, `"string"`, …; Count-Min and Count Sketch
counters carry no keys, so nothing on the wire tells them apart) and no layout
field, so UnivMon grids decode with the standard update. What still works on
such a grid:

- it can be read: `query_key`'s whole-cell G-sums (L1, L2, distinct count)
  and `query_group_total` are correct;
- `query_top_k` and `query_key_from_heaps` find nothing, and
  `query_frequency` reads about 0 on all three counters, since no cell holds
  the `(Q, m)` keys they look up;
- a UnivMon grid cannot be updated and re-encoded: a new update adds `bytes`
  keys to heaps that hold the old variant, and `to_asapv1` then fails ("cells
  mix key variants"); Count-Min and Count Sketch grids take new updates, but
  their old counts stay unreachable by `query_frequency`;
- merging one with a newer grid is allowed and mixes the two key schemes,
  except that an old UnivMon grid merges only with a grid built with
  `with_standard_update()`: against the default one-layer layout it returns
  the layout-mismatch `Err` ("Hydra one-layer and standard UnivMon cells
  cannot merge").

## Merge

```rust
fn merge(&mut self, other: &Hydra) -> Result<(), String>
```

`Err` when KLL cells differ in `k` or `m`, and when one grid takes the
one-layer update and the other the standard one.

UnivMon cells merge their counters and rebuild each heap from both inputs'
candidates, so frequencies, L1 and L2 equal one grid built over the union.
The paper's heap-only merge (§5) is not offered: it leaves the Count Sketch
counters holding one input's data, so L2, frequency estimates and every later
update would read partial counters.

## Serialization

```rust
fn to_asapv1(&self) -> Result<Vec<u8>, rmp_serde::encode::Error>
fn from_asapv1(bytes: &[u8]) -> Result<Self, rmp_serde::decode::Error>
```

ASAPv1 MessagePack, one kind_id per counter variant: `0x07 0x00` KLL,
`0x07 0x01` Count-Min, `0x07 0x02` Count Sketch, `0x07 0x03` HyperLogLog,
`0x07 0x05` UnivMon. `from_asapv1` routes on the kind_id and rejects
any other one, except the retired UnivMon counter `0x07 0x04`, whose cells also
carried each layer's `l2`: it still decodes, `l2` dropped and recomputed, and
is never written.

The metadata carries the hash spec (Hydra hashes its subkeys, so it is present
even for the KLL counter), the grid `rows` / `cols`, the key-column `schema`,
and the counter's own structural params — `cell_rows`, `cell_cols`,
`cell_counter_type` (`"i32"`) and `cell_mode` (`"fast"`) for the two matrix
counters; `cell_precision` for HyperLogLog; `cell_k`, `cell_m` and
`cell_item_type` (`"f64"`) for KLL; `cell_layers`, `cell_rows`, `cell_cols`,
`cell_heap_size`, `cell_key_type` and, for a one-layer grid,
`cell_one_layer_update` for UnivMon.

The payload is the counters' raw state, row-major over the grid: `[counts]` for
the matrix counters, `[registers]` for HyperLogLog, `[cells]` for KLL and
UnivMon. Counters are inlined, not nested in their own envelopes, and every
cell shares the prototype's geometry, so it is carried once.

The grid and the matrix counters are both hashed per row, so each carries the
same bound: `1 <= rows <= 20` and `1 <= cell_rows <= 20` (`MATRIX_MAX_ROWS`,
the seed list length).

A grid mixing counter variants, UnivMon cells mixing key variants, a cell whose
geometry differs from the prototype's, a `prototype` holding data, a
declared grid the storage does not match, a row count past `MATRIX_MAX_ROWS`,
and a payload length that disagrees with the declared geometry are all rejected
on both sides.

## Examples

```rust
use asap_sketchlib::{DataInput, Hydra, input::HydraCounter};

let counter = HydraCounter::CountMinSketch(Default::default());
let mut hydra = Hydra::with_schema(4, 4096, ["region", "service"], counter).unwrap();
hydra.update(&["us", "api"], &DataInput::Str("err"), None).unwrap();
let est = hydra.query_frequency(&[Some("us"), None], &DataInput::Str("err")).unwrap();
assert!(est >= 1.0);
```

## Caveats

- Canonical enum/query/input definitions are in [Common Input Types](./api_common_input.md).
- Query compatibility depends on `HydraCounter` variant.

## Status

Primary subpopulation framework with broad test coverage.
