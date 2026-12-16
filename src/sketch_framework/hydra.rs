//! Hydra sketch framework.
//!
//! A Hydra is an `r x w` grid of counters over a fixed set of named *key
//! columns*. Each incoming record supplies one value per column and fans out
//! into the `2^D - 1` non-empty subpopulations it belongs to; each subpopulation
//! is hashed to one column per row, and a query takes the **median** of the `r`
//! row estimates.
//!
//! Following the paper, a subpopulation is a *set of attribute-value
//! equalities*, `Q_i = {D_i1 = d_i1 AND ... AND D_il = d_il}`, so the column
//! identity is part of the subpopulation's identity and is therefore part of the
//! hashed subkey. See [`KeySchema`] for the canonical encoding.
//!
//! Accuracy note: every record writes `2^D - 1` subkeys into the *same* grid, so
//! the collision noise a cell sees is drawn from `N * (2^D - 1)` units of mass,
//! not from `N`. Theorem 2's additive `eps * G_s` term should be read against
//! that post-fan-out mass; the `2^D` factor lives inside its `O(1/eps)` columns.
//!
//! # `(Q, m)` keys
//!
//! UnivMon, Count-Min and Count Sketch cells count the pair `(Q_i, m_j)` of
//! the subpopulation and the value, not `m_j` alone, so a subpopulation's
//! item frequency reads only its own counts of `m`: colliding
//! subpopulations add counter noise, never their own counts of `m`. KLL and
//! HyperLogLog cells keep counting `m`, since they rank or count the values
//! themselves. Each Hydra row hashes a pair independently: Count-Min and
//! Count Sketch cells read their own substrings of one 128-bit hash of the
//! pair (§5, [`PairHashSplit`]), and UnivMon cells count the pair under the
//! row's index ([`row_keys_into`]).
//!
//! # Hydra-sketch: universal-sketch cells
//!
//! With [`HydraCounter::UnivMon`] cells this is the paper's Hydra-sketch
//! (§4.4): each cell is a universal sketch, `L` layers of Count Sketch, each
//! with a top-`k` heavy-hitter heap. Following the paper's accuracy-improving
//! heuristic (§5), a cell counts the pair `(Q_i, m_j)` rather than the metric
//! value `m_j` alone, so the heaps keep per-subpopulation counts and two
//! subpopulations sharing a cell stay apart:
//!
//! - [`Hydra::query_frequency`] estimates `m`'s frequency inside `Q` from the
//!   `(Q, m)` counter of each row's cell, and returns the median. Row `i`'s
//!   cell counts the pair under its own key, the pair followed by `i`
//!   (`row_keys_into`), so the rows hash it independently and the median
//!   also removes a collision between two pairs of one subpopulation;
//! - [`Hydra::query_top_k`] takes the heap keys of the `r` cells that belong
//!   to `Q` as candidates, estimates each the same way, and returns the `k`
//!   largest;
//! - the G-sums ([`HydraQuery::L1Norm`], `L2Norm`, `Cardinality`) are read
//!   from the whole cell, as before. Over `(Q, m)` keys the cell's G-sum is
//!   `G_i` plus each colliding subpopulation's own G-sum, the quantity
//!   Theorem 2's proof bounds, so `G_i(1 − ε_US) ≤ Ĝ_i ≤ G_i(1 + ε_US) + ε·G_S`
//!   holds as stated. [`HydraQuery::Entropy`] is read from the whole cell too,
//!   but entropy is not a G-sum (it divides `Σ f·log f` by `L1`), so Theorem 2
//!   gives it no bound;
//! - [`Hydra::query_key_from_heaps`] reads the same statistics from the
//!   queried subpopulation's heap keys alone, as the prototype does:
//!   colliding subpopulations add nothing, but keys the heaps evicted are
//!   lost, so it has no guarantee and can under-count.
//!
//! UnivMon cells take §5's one-layer update by default: each pair updates
//! only the deepest layer it is sampled into
//! ([`UnivMon::update_weighted_terminal`](crate::UnivMon::update_weighted_terminal)),
//! and queries rebuild the sampled layers. While the heaps are incomplete
//! that layout reads entropy high (one 64-key cell of a 300-value Zipf
//! stream: 6.14 against an exact 5.71; exact with 256-key heaps), and
//! UnivMon's distinct-count proof covers the standard update only.
//! [`Hydra::with_standard_update`] opts into the standard update, which
//! updates every layer the pair is sampled into. §5's single large hash per pair is
//! the matrix hash itself, which cuts every row's column from one 64- or
//! 128-bit hash. §5's heap-only merge is not offered: merging only the heaps
//! leaves each cell's Count Sketch counters holding one input's data, so the
//! L2 norm, the frequency estimates and every later update read partial
//! counters. [`Hydra::merge`] adds the counters and rebuilds the heaps.
//!
//! References:
//! - Manousis et al., "Enabling Efficient and General Subpopulation
//!   Analytics in Multidimensional Data Streams", VLDB 2022.
//!   <https://vldb.org/pvldb/vol15/p3249-manousis.pdf>
//! - The paper's Spark prototype (Clear BSD License),
//!   <https://github.com/antonis-m/HYDRA_VLDB>: the `Q + ":" + m` cell key and
//!   the per-`Q` grouping of heap keys at query time. Its code is not copied;
//!   the key here is length-prefixed so that any label or value round-trips.

use crate::input::{HydraCounter, HydraQuery};
use crate::sketch_framework::univmon::UnivMonUpdateMode;
use crate::{
    DataInput, HYDRA_SEED_INDEX, MatrixHash, MatrixHashLayout, OwnedDataInput, Vector2D,
    hash_for_matrix_seeded, hash_layout_for_matrix, hash128_seeded,
};
use smallvec::SmallVec;

mod wire;

/// Maximum number of key columns. Each record fans out into `2^D - 1` subkeys,
/// so `D` is small by construction.
pub const MAX_KEY_COLUMNS: usize = 16;

/// Appends `s` to `out`, escaping the structural characters (`:` and `;`) and
/// the escape character itself, so that the subkey encoding stays injective for
/// labels and values that contain them.
fn push_escaped(out: &mut Vec<u8>, s: &str) {
    // The escaped characters are ASCII, so working on bytes keeps UTF-8;
    // runs between them are copied whole.
    let bytes = s.as_bytes();
    let mut run_start = 0;
    for (i, &byte) in bytes.iter().enumerate() {
        if matches!(byte, b'\\' | b':' | b';') {
            out.extend_from_slice(&bytes[run_start..i]);
            out.push(b'\\');
            run_start = i;
        }
    }
    out.extend_from_slice(&bytes[run_start..]);
}

/// The key columns of a Hydra, plus the pre-escaped label forms used to build
/// canonical subkeys.
///
/// A subpopulation over the constrained column set `M` encodes, in **declaration
/// order**, as `label_i ":" value_i` joined by `";"` — e.g. `region:us;os:ios`.
/// Labels and values are escaped (`\` -> `\\`, `:` -> `\:`, `;` -> `\;`), so the
/// encoding is injective: `("x;y", "z")` and `("x", "y;z")` produce
/// `a:x\;y;b:z` and `a:x;b:y\;z` respectively.
///
/// Because the column is named in the subkey, two columns sharing a value domain
/// no longer collide, and a projection of a wide row can no longer alias the full
/// key of a narrow one.
///
/// `TryFrom<Vec<String>>` validates the labels and builds the escaped cache.
#[derive(Clone, Debug)]
pub struct KeySchema {
    labels: Vec<String>,
    escaped_labels: Vec<String>,
}

impl TryFrom<Vec<String>> for KeySchema {
    type Error = String;

    fn try_from(labels: Vec<String>) -> Result<Self, Self::Error> {
        if labels.is_empty() {
            return Err("Hydra schema must declare at least one key column".to_string());
        }
        if labels.len() > MAX_KEY_COLUMNS {
            return Err(format!(
                "Hydra schema supports at most {MAX_KEY_COLUMNS} key columns, got {}",
                labels.len()
            ));
        }
        let mut sorted: Vec<&str> = labels.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        if let Some(pair) = sorted.windows(2).find(|w| w[0] == w[1]) {
            return Err(format!(
                "Hydra schema contains duplicate column label '{}'",
                pair[0]
            ));
        }

        let escaped_labels = labels
            .iter()
            .map(|label| {
                let mut escaped = Vec::with_capacity(label.len());
                push_escaped(&mut escaped, label);
                escaped.shrink_to_fit();
                String::from_utf8(escaped).expect("escaping ASCII keeps UTF-8")
            })
            .collect();

        Ok(KeySchema {
            labels,
            escaped_labels,
        })
    }
}

impl From<KeySchema> for Vec<String> {
    fn from(schema: KeySchema) -> Self {
        schema.labels
    }
}

impl KeySchema {
    /// Number of key columns.
    #[inline]
    pub fn arity(&self) -> usize {
        self.labels.len()
    }

    /// Key-column labels, in declaration order.
    #[inline]
    pub fn labels(&self) -> &[String] {
        &self.labels
    }

    /// Rejects a key whose width does not match the schema.
    #[inline]
    fn check_arity(&self, got: usize) -> Result<(), String> {
        if got != self.arity() {
            return Err(format!(
                "Hydra key arity mismatch: schema declares {} columns, got {got}",
                self.arity()
            ));
        }
        Ok(())
    }

    /// Validates a positional query key and folds it into `(mask, values)`.
    /// Unconstrained columns are excluded by the mask, so their slot is unused.
    fn resolve_query<'a>(&self, key: &[Option<&'a str>]) -> Result<(u32, Vec<&'a str>), String> {
        self.check_arity(key.len())?;
        let mut mask = 0u32;
        let mut values = vec![""; key.len()];
        for (col, slot) in key.iter().enumerate() {
            if let Some(value) = slot {
                mask |= 1 << col;
                values[col] = value;
            }
        }
        if mask == 0 {
            return Err("Hydra query must constrain at least one column".to_string());
        }
        Ok((mask, values))
    }

    /// Appends the canonical encoding of the subpopulation
    /// `{ labels[i] = values[i] : bit i of mask is set }` to `buf`.
    #[inline]
    fn encode_subkey_into(&self, values: &[&str], mask: u32, buf: &mut Vec<u8>) {
        debug_assert_eq!(values.len(), self.labels.len());
        let mut first = true;
        for (col, label) in self.escaped_labels.iter().enumerate() {
            if (mask >> col) & 1 == 1 {
                if !first {
                    buf.push(b';');
                }
                buf.extend_from_slice(label.as_bytes());
                buf.push(b':');
                push_escaped(buf, values[col]);
                first = false;
            }
        }
    }
}

/// A `(Q, m)` key's value tail, or a grid's row keys for one, held inline: an
/// update builds them per record or per subkey, and a heap allocation each
/// would cost more than the hashing it feeds.
type PairKey = SmallVec<[u8; 256]>;

/// The seed index of the one 128-bit hash a Count-Min or Count Sketch cell's
/// `(Q, m)` pair is hashed with ([`PairHashSplit`]).
const PAIR_HASH_SEED_INDEX: usize = 0;

/// Writes the key a cell counts for the value `value` of the subpopulation
/// `subkey` (§5's `(Q_i, m_j)`): the subkey's length as a little-endian
/// `u32`, the subkey, a tag naming the value's variant and the value's
/// little-endian bytes. The length prefix makes `[len, subkey]` a prefix
/// exactly the keys of that subpopulation share.
fn cell_key_into(subkey: &[u8], value: &DataInput, out: &mut PairKey) {
    subkey_prefix_into(subkey, out);
    value_tail_into(value, out);
}

/// Appends the tail of a `(Q, m)` key, the tag naming the value's variant and
/// the value's little-endian bytes. `Str` and `String` share a tag, and
/// `isize`/`usize` are widened to 64 bits, so the encoding does not depend on
/// the platform. An update writes it once per record, for every subkey.
fn value_tail_into(value: &DataInput, out: &mut PairKey) {
    macro_rules! tagged {
        ($tag:expr, $bytes:expr) => {{
            out.push($tag);
            out.extend_from_slice($bytes);
        }};
    }
    match value {
        DataInput::I8(v) => tagged!(0, &v.to_le_bytes()),
        DataInput::I16(v) => tagged!(1, &v.to_le_bytes()),
        DataInput::I32(v) => tagged!(2, &v.to_le_bytes()),
        DataInput::I64(v) => tagged!(3, &v.to_le_bytes()),
        DataInput::I128(v) => tagged!(4, &v.to_le_bytes()),
        DataInput::Isize(v) => tagged!(5, &(*v as i64).to_le_bytes()),
        DataInput::U8(v) => tagged!(6, &v.to_le_bytes()),
        DataInput::U16(v) => tagged!(7, &v.to_le_bytes()),
        DataInput::U32(v) => tagged!(8, &v.to_le_bytes()),
        DataInput::U64(v) => tagged!(9, &v.to_le_bytes()),
        DataInput::U128(v) => tagged!(10, &v.to_le_bytes()),
        DataInput::Usize(v) => tagged!(11, &(*v as u64).to_le_bytes()),
        DataInput::F32(v) => tagged!(12, &v.to_le_bytes()),
        DataInput::F64(v) => tagged!(13, &v.to_le_bytes()),
        DataInput::Str(v) => tagged!(14, v.as_bytes()),
        DataInput::String(v) => tagged!(14, v.as_bytes()),
        DataInput::Bytes(v) => tagged!(15, v),
    }
}

/// Writes the prefix every `(Q, m)` key of the subpopulation `subkey` starts
/// with: the subkey's length as a little-endian `u32`, then the subkey.
fn subkey_prefix_into(subkey: &[u8], out: &mut PairKey) {
    out.clear();
    out.extend_from_slice(&(subkey.len() as u32).to_le_bytes());
    out.extend_from_slice(subkey);
}

/// How a Count-Min or Count Sketch cell's `(Q, m)` pair hash is cut into
/// one hash per Hydra row, worked out once per grid (`Hydra::pair_split`,
/// set when the grid is built or decoded): every cell has the
/// prototype's shape.
///
/// Following the paper's §5 ("One Large Hash per (Q_i, m_j) Pair"), the
/// pair is hashed once, to 128 bits, and the hash is cut into one substring
/// per Hydra row, taken from the low bits up: the cell's column bits
/// (`⌈log2 cols⌉` per cell row, cell row by cell row), then, for a Count
/// Sketch, its sign bits (one per cell row; a Count-Min reads none), packed
/// in the layout the cell reads ([`hash_layout_for_matrix`]). The paper
/// relies on prior analyses showing that different substrings of one long
/// hash are independent enough, so the `r` rows hash a pair independently:
/// two pairs of one subpopulation that share a counter in one row's cell
/// share one in another row only by chance, and the median over rows
/// removes such a collision. A grid needing more than 128 bits hashes the
/// pair again with a 4-byte word index (from 1) appended for each further
/// 128 bits; a cell row's column bits never straddle two words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PairHashSplit {
    cell_rows: usize,
    /// `⌈log2 cols⌉`, the column bits of one cell row.
    col_bits: u32,
    /// The cell's sign bits: one per cell row for a Count Sketch, none for
    /// a Count-Min.
    sign_bits: u32,
    layout: MatrixHashLayout,
}

impl PairHashSplit {
    /// The split for a Count-Min or Count Sketch cell; `None` for others.
    fn new(cell: &HydraCounter) -> Option<Self> {
        let (cell_rows, cell_cols, signed) = match cell {
            HydraCounter::CountMinSketch(cell) => (cell.rows(), cell.cols(), false),
            HydraCounter::CountSketch(cell) => (cell.rows(), cell.cols(), true),
            _ => return None,
        };
        Some(PairHashSplit {
            cell_rows,
            col_bits: if cell_cols.is_power_of_two() {
                cell_cols.ilog2()
            } else {
                cell_cols.ilog2() + 1
            },
            sign_bits: if signed { cell_rows as u32 } else { 0 },
            layout: hash_layout_for_matrix(cell_rows, cell_cols),
        })
    }

    /// Bits one Hydra row's substring takes.
    fn bits_per_row(&self) -> u32 {
        self.cell_rows as u32 * self.col_bits + self.sign_bits
    }

    /// Whether `rows` Hydra rows fit one 128-bit hash and a packed layout,
    /// so [`Self::row_hash`] can cut each row's word directly.
    fn fits_one_word(&self, rows: usize) -> bool {
        self.layout != MatrixHashLayout::Rows && rows as u32 * self.bits_per_row() <= u128::BITS
    }

    /// Row `row`'s hash cut from the pair's 128-bit hash `word`, when
    /// [`Self::fits_one_word`]: the substring is already the cell's columns,
    /// low, and its signs, which `reverse_bits` moves to the top bits
    /// (`63 − j` packed in 64 bits, `127 − j` in 128).
    #[inline]
    fn row_hash(&self, word: u128, row: usize) -> MatrixHash {
        let cols_width = self.cell_rows as u32 * self.col_bits;
        let substring = word >> (row as u32 * self.bits_per_row());
        if self.layout == MatrixHashLayout::Packed64 {
            // A 64-bit layout's substring fits 64 bits: stay in `u64`.
            let substring = substring as u64;
            let cols = substring & ((1u64 << cols_width) - 1);
            let signs = (substring >> cols_width) & ((1u64 << self.sign_bits) - 1);
            MatrixHash::Packed64(cols | signs.reverse_bits())
        } else {
            let cols = substring & ((1u128 << cols_width) - 1);
            let signs = (substring >> cols_width) & ((1u128 << self.sign_bits) - 1);
            MatrixHash::Packed128(cols | signs.reverse_bits())
        }
    }

    /// Every row's hash of `pair`, written to `out`, for any shape: the
    /// substrings read as a bit stream.
    fn row_hashes(&self, pair: &[u8], rows: usize, out: &mut Vec<MatrixHash>) {
        let mut word = hash128_seeded(PAIR_HASH_SEED_INDEX, &DataInput::Bytes(pair));
        let mut left = u128::BITS;
        let mut next_word = 1u32;
        let mut extended = Vec::new();
        // `n ≤ 33` bits of the stream.
        let mut take = |n: u32| -> u64 {
            if left < n {
                extended.clear();
                extended.extend_from_slice(pair);
                extended.extend_from_slice(&next_word.to_le_bytes());
                word = hash128_seeded(PAIR_HASH_SEED_INDEX, &DataInput::Bytes(&extended));
                left = u128::BITS;
                next_word += 1;
            }
            let bits = (word & ((1u128 << n) - 1)) as u64;
            word >>= n;
            left -= n;
            bits
        };
        let cell_rows = self.cell_rows;
        out.clear();
        for _ in 0..rows {
            let cols: SmallVec<[u64; 8]> = (0..cell_rows).map(|_| take(self.col_bits)).collect();
            let signs: SmallVec<[u64; 8]> = (0..cell_rows)
                .map(|_| if self.sign_bits > 0 { take(1) } else { 0 })
                .collect();
            out.push(match self.layout {
                MatrixHashLayout::Packed64 => MatrixHash::Packed64(
                    (0..cell_rows)
                        .map(|row| {
                            cols[row] << (self.col_bits as usize * row) | signs[row] << (63 - row)
                        })
                        .fold(0, |packed, bits| packed | bits),
                ),
                MatrixHashLayout::Packed128 => MatrixHash::Packed128(
                    (0..cell_rows)
                        .map(|row| {
                            u128::from(cols[row]) << (self.col_bits as usize * row)
                                | u128::from(signs[row]) << (127 - row)
                        })
                        .fold(0, |packed, bits| packed | bits),
                ),
                MatrixHashLayout::Rows => MatrixHash::Rows(
                    (0..cell_rows)
                        .map(|row| cols[row] | signs[row] << 63)
                        .collect(),
                ),
            });
        }
    }
}

/// Adds `weight` to a Count-Min or Count Sketch cell at the row hash `hash`.
/// Called directly rather than through [`HydraCounter::update_with_hash`], so
/// the row's hash, built in registers by [`PairHashSplit::row_hash`], is
/// inlined into the counter update: about 13 ns less per cell update.
#[inline(always)]
fn add_to_matrix_cell(cell: &mut HydraCounter, hash: &MatrixHash, weight: i32) {
    match cell {
        HydraCounter::CountMinSketch(cell) => cell.update_weighted_with_hash(hash, weight),
        HydraCounter::CountSketch(cell) => cell.update_weighted_with_hash(hash, weight),
        _ => unreachable!("PairHashSplit exists for Count-Min and Count Sketch cells only"),
    }
}

/// Bytes the row suffix adds to a UnivMon cell's heap key.
const ROW_SUFFIX_BYTES: usize = size_of::<u32>();

/// Writes, for each of `rows` Hydra rows, the key that row's UnivMon cell
/// counts for the pair `pair`: `pair` followed by the row index as a
/// little-endian `u32`, all `rows` keys back to back, each
/// `pair.len() + 4` bytes. The cells hash a key alike, so without the
/// suffix two pairs of one subpopulation colliding in one row's cell would
/// collide in all of them, and the median over rows could not remove it.
fn row_keys_into(pair: &[u8], rows: usize, out: &mut PairKey) {
    out.clear();
    for row in 0..rows {
        out.extend_from_slice(pair);
        out.extend_from_slice(&(row as u32).to_le_bytes());
    }
}

/// Row `row`'s key among those [`row_keys_into`] wrote.
fn row_key(row_keys: &[u8], rows: usize, row: usize) -> &[u8] {
    let len = row_keys.len() / rows;
    &row_keys[row * len..(row + 1) * len]
}

/// The value [`cell_key_into`] wrote after a subkey prefix: `tagged` is the
/// tag and bytes. `None` for bytes it cannot have written.
fn cell_key_value(tagged: &[u8]) -> Option<OwnedDataInput> {
    let (&tag, bytes) = tagged.split_first()?;
    macro_rules! read {
        ($variant:ident, $ty:ty) => {
            OwnedDataInput::$variant(<$ty>::from_le_bytes(bytes.try_into().ok()?))
        };
    }
    Some(match tag {
        0 => read!(I8, i8),
        1 => read!(I16, i16),
        2 => read!(I32, i32),
        3 => read!(I64, i64),
        4 => read!(I128, i128),
        5 => OwnedDataInput::Isize(i64::from_le_bytes(bytes.try_into().ok()?) as isize),
        6 => read!(U8, u8),
        7 => read!(U16, u16),
        8 => read!(U32, u32),
        9 => read!(U64, u64),
        10 => read!(U128, u128),
        11 => OwnedDataInput::Usize(u64::from_le_bytes(bytes.try_into().ok()?) as usize),
        12 => read!(F32, f32),
        13 => read!(F64, f64),
        14 => OwnedDataInput::String(String::from_utf8(bytes.to_vec()).ok()?),
        15 => OwnedDataInput::Bytes(bytes.to_vec()),
        _ => return None,
    })
}

#[derive(Clone, Debug)]
/// Sketch grid for subpopulation queries.
pub struct Hydra {
    /// Number of rows in the sketch grid.
    pub rows: usize,
    /// Number of columns in the sketch grid.
    pub cols: usize,
    /// Backing grid of per-cell sketches.
    pub cells: Vector2D<HydraCounter>,
    /// Prototype sketch cloned for new cells.
    pub prototype: HydraCounter,
    /// Key columns. Private because changing it would invalidate every subkey
    /// already hashed into the grid.
    schema: KeySchema,
    /// Whether UnivMon cells take §5's one-layer update, the default for
    /// them; false for other counters. Fixed once cells hold data, since a
    /// cell cannot mix the two layouts.
    one_layer_update: bool,
    /// How a Count-Min or Count Sketch cell's pair hash is cut per row,
    /// worked out from `prototype` when the grid is built or decoded; `None`
    /// for other cells.
    pair_split: Option<PairHashSplit>,
}

impl Hydra {
    /// Creates a Hydra grid over the named key columns.
    ///
    /// Every [`update`](Hydra::update) supplies one value per column,
    /// positionally; every query constrains a subset of those columns.
    pub fn with_schema<S, I>(
        rows: usize,
        cols: usize,
        schema: I,
        prototype: HydraCounter,
    ) -> Result<Self, String>
    where
        S: Into<String>,
        I: IntoIterator<Item = S>,
    {
        let labels: Vec<String> = schema.into_iter().map(Into::into).collect();
        let schema = KeySchema::try_from(labels)?;
        let one_layer_update = matches!(prototype, HydraCounter::UnivMon(_));
        let mut cells = Vector2D::unfilled(rows, cols);
        cells.fill(prototype.clone());
        Ok(Hydra::from_parts(
            rows,
            cols,
            cells,
            prototype,
            schema,
            one_layer_update,
        ))
    }

    /// A grid from its parts, the pair-hash split worked out from
    /// `prototype` once here, for construction and decode alike.
    fn from_parts(
        rows: usize,
        cols: usize,
        cells: Vector2D<HydraCounter>,
        prototype: HydraCounter,
        schema: KeySchema,
        one_layer_update: bool,
    ) -> Self {
        Hydra {
            rows,
            cols,
            cells,
            pair_split: PairHashSplit::new(&prototype),
            prototype,
            schema,
            one_layer_update,
        }
    }

    /// Makes UnivMon cells take the standard update instead of the default
    /// one-layer update: each `(Q, m)` pair updates every layer it is
    /// sampled into, two Count Sketches and heaps per cell on average
    /// instead of one. UnivMon's distinct-count bound and unbiased entropy
    /// under incomplete heaps hold for this layout. `Err` for any other cell
    /// counter, and for a grid whose cells already hold data: a cell cannot
    /// change layout.
    pub fn with_standard_update(mut self) -> Result<Self, String> {
        if !matches!(self.prototype, HydraCounter::UnivMon(_)) {
            return Err(format!(
                "Hydra standard update needs UnivMon cells, not {}",
                self.prototype
            ));
        }
        if self.cells.as_slice().iter().any(|cell| {
            matches!(cell, HydraCounter::UnivMon(u) if u.update_mode() != UnivMonUpdateMode::Unset)
        }) {
            return Err("Hydra update layout is chosen on an empty grid; its cells hold data".to_string());
        }
        self.one_layer_update = false;
        Ok(self)
    }

    /// Key-column labels, in declaration order.
    pub fn schema(&self) -> &[String] {
        self.schema.labels()
    }

    /// Records one row of the stream.
    ///
    /// `key` supplies one value per schema column, positionally. The row fans
    /// out into all `2^D - 1` non-empty subpopulations it belongs to, each
    /// hashed with its column labels attached. UnivMon, Count-Min and Count
    /// Sketch cells count the `(subpopulation, value)` pair; KLL and
    /// HyperLogLog cells count `value`.
    pub fn update(
        &mut self,
        key: &[&str],
        value: &DataInput,
        count: Option<i32>,
    ) -> Result<(), String> {
        self.schema.check_arity(key.len())?;

        let keyed_by_pair = self.counts_pairs();
        let split = self.pair_split;
        let one_word = split.is_some_and(|split| split.fits_one_word(self.rows));
        // The value's part of every `(Q, m)` key, written once per record.
        let mut value_tail = PairKey::new();
        if keyed_by_pair {
            value_tail_into(value, &mut value_tail);
        }
        // `[subkey length, subkey, value tail]`: the subkey is encoded once,
        // straight after a 4-byte slot its length is written into. A plain
        // `Vec`, allocated once per record: byte-by-byte encoding into an
        // inline buffer costs more than the allocation.
        let mut cell_key = Vec::with_capacity(256);
        let mut row_keys = PairKey::new();
        let mut row_hashes = Vec::new();
        let one_layer = self.one_layer_update;
        let update = |cell: &mut HydraCounter, input: &DataInput| match cell {
            HydraCounter::UnivMon(u) if one_layer => {
                u.update_weighted_terminal(input, i64::from(count.unwrap_or(1)))
            }
            cell => cell.update(input, count),
        };

        for mask in 1u32..(1u32 << key.len()) {
            cell_key.clear();
            cell_key.extend_from_slice(&[0; size_of::<u32>()]);
            self.schema.encode_subkey_into(key, mask, &mut cell_key);
            let subkey_len = cell_key.len() - size_of::<u32>();
            // The grid hash of the subkey alone (a `Bytes` input hashes its
            // bytes as a `Str` of them would).
            let hash = hash_for_matrix_seeded(
                HYDRA_SEED_INDEX,
                self.rows,
                self.cols,
                &DataInput::Bytes(&cell_key[size_of::<u32>()..]),
            );
            if keyed_by_pair {
                cell_key[..size_of::<u32>()].copy_from_slice(&(subkey_len as u32).to_le_bytes());
                cell_key.extend_from_slice(&value_tail);
            }
            if let Some(split) = split {
                let weight = count.unwrap_or(1);
                if one_word {
                    let word = hash128_seeded(PAIR_HASH_SEED_INDEX, &DataInput::Bytes(&cell_key));
                    self.cells.fast_insert(
                        |cell, _, row| add_to_matrix_cell(cell, &split.row_hash(word, row), weight),
                        (),
                        &hash,
                    );
                } else {
                    split.row_hashes(&cell_key, self.rows, &mut row_hashes);
                    self.cells.fast_insert(
                        |cell, _, row| add_to_matrix_cell(cell, &row_hashes[row], weight),
                        (),
                        &hash,
                    );
                }
            } else if keyed_by_pair {
                row_keys_into(&cell_key, self.rows, &mut row_keys);
                let rows = self.rows;
                self.cells.fast_insert(
                    |cell, row_keys, row| {
                        update(cell, &DataInput::Bytes(row_key(row_keys, rows, row)))
                    },
                    row_keys.as_slice(),
                    &hash,
                );
            } else {
                self.cells
                    .fast_insert(|cell, input, _| update(cell, input), value, &hash);
            }
        }
        Ok(())
    }

    /// Merge another Hydra sketch into this one.
    pub fn merge(&mut self, other: &Hydra) -> Result<(), String> {
        if self.rows != other.rows || self.cols != other.cols {
            return Err("Hydra dimension mismatch while merging".to_string());
        }
        if std::mem::discriminant(&self.prototype) != std::mem::discriminant(&other.prototype) {
            return Err("Hydra counter type mismatch while merging".to_string());
        }
        // Declaration order matters, not just the label set: the encoding is
        // positional, so after a permuted merge there would be no unambiguous
        // positional order for the result. Do not relax this to a set compare.
        if self.schema.labels() != other.schema.labels() {
            return Err(format!(
                "Hydra schema mismatch while merging: {:?} vs {:?}",
                self.schema.labels(),
                other.schema.labels()
            ));
        }
        if self.one_layer_update != other.one_layer_update {
            return Err("Hydra one-layer and standard UnivMon cells cannot merge".to_string());
        }
        let self_cells = self.cells.as_mut_slice();
        let other_cells = other.cells.as_slice();
        if self_cells.len() != other_cells.len() {
            return Err("Hydra storage length mismatch while merging".to_string());
        }
        crate::analytics::ops::add(2 * self_cells.len());
        for (self_counter, other_counter) in self_cells.iter_mut().zip(other_cells.iter()) {
            self_counter.merge(other_counter)?;
        }
        Ok(())
    }

    /// Query the Hydra sketch for a specific subpopulation.
    ///
    /// # Arguments
    /// * `key` - Positional and full width, one entry per schema column, in
    ///   schema order. `Some(v)` constrains that column to `v`; `None` leaves it
    ///   unconstrained. At least one column must be constrained.
    /// * `query` - The query type (Frequency, Quantile, Cardinality, etc.)
    ///
    /// # Returns
    /// The estimated statistic (median of r row estimates)
    pub fn query_key(&self, key: &[Option<&str>], query: &HydraQuery) -> Result<f64, String> {
        let (subkey, hashed_val) = self.subkey_hash(key)?;
        // Probe the pristine template so an incompatible counter/query pair is a
        // clean error rather than a panic once per row inside the median closure.
        self.prototype.query(query)?;

        if let HydraQuery::Frequency(value) = query {
            let mut cell_key = PairKey::new();
            cell_key_into(&subkey, value, &mut cell_key);
            if let Some(split) = self.pair_split {
                let mut row_hashes = Vec::with_capacity(self.rows);
                split.row_hashes(&cell_key, self.rows, &mut row_hashes);
                return Ok(self.cells.fast_query_median_with_key(
                    &hashed_val,
                    &row_hashes,
                    |counter, row_hashes, row, _| match counter {
                        HydraCounter::CountMinSketch(cell) => {
                            f64::from(cell.estimate_with_hash(&row_hashes[row]))
                        }
                        HydraCounter::CountSketch(cell) => {
                            cell.estimate_with_hash(&row_hashes[row])
                        }
                        _ => 0.0,
                    },
                ));
            }
            if matches!(self.prototype, HydraCounter::UnivMon(_)) {
                return Ok(self.pair_frequency(&hashed_val, &cell_key, &mut PairKey::new()));
            }
        }
        Ok(self
            .cells
            .fast_query_median_with_key(&hashed_val, query, |counter, q, _, _| {
                counter.query(q).unwrap_or(0.0)
            }))
    }

    /// `L1Norm`, `L2Norm`, `Cardinality` or `Entropy` of a subpopulation read
    /// from its own heap keys, `key` as for [`query_key`](Hydra::query_key),
    /// UnivMon cells only, median over rows.
    ///
    /// Each cell runs UnivMon's recurrence on the heap keys of that
    /// subpopulation alone, so colliding subpopulations add nothing.
    /// **No guarantee:** the heaps
    /// are shared by every subpopulation of the cell, and the keys they
    /// evicted are missing, so the estimate can under-count. For a bound
    /// use [`query_key`](Hydra::query_key), the whole-cell G-sum of Theorem 2.
    pub fn query_key_from_heaps(
        &self,
        key: &[Option<&str>],
        query: &HydraQuery,
    ) -> Result<f64, String> {
        if !matches!(self.prototype, HydraCounter::UnivMon(_)) {
            return Err(format!(
                "Hydra heap G-sums need UnivMon cells, not {}",
                self.prototype
            ));
        }
        if !matches!(
            query,
            HydraQuery::L1Norm | HydraQuery::L2Norm | HydraQuery::Cardinality | HydraQuery::Entropy
        ) {
            return Err(format!("Hydra heap G-sums do not answer {query}"));
        }
        let (subkey, hashed_val) = self.subkey_hash(key)?;
        let mut prefix = PairKey::new();
        subkey_prefix_into(&subkey, &mut prefix);
        let own = |key: &OwnedDataInput| matches!(key, OwnedDataInput::Bytes(b) if b.starts_with(&prefix));
        Ok(self
            .cells
            .fast_query_median_with_key(&hashed_val, query, |counter, q, _, _| {
                let HydraCounter::UnivMon(cell) = counter else {
                    return 0.0;
                };
                let g_sum =
                    |g: &dyn Fn(f64) -> f64, every| cell.estimate_g_sum_of_keys(g, every, own);
                match q {
                    HydraQuery::L1Norm => g_sum(&|f| f, false),
                    HydraQuery::L2Norm => g_sum(&|f| f * f, false).max(0.0).sqrt(),
                    HydraQuery::Cardinality => g_sum(&|_| 1.0, true),
                    _ => {
                        let l1 = g_sum(&|f| f, false);
                        if l1 <= 0.0 {
                            return 0.0;
                        }
                        let f_log_f = g_sum(&|f| if f > 0.0 { f * f.log2() } else { 0.0 }, false);
                        l1.log2() - f_log_f / l1
                    }
                }
            }))
    }

    /// The `k` most frequent values of a subpopulation, `key` as for
    /// [`query_key`](Hydra::query_key), with their estimated frequencies,
    /// largest first. UnivMon cells only.
    ///
    /// The candidates are the keys of that subpopulation in any layer's
    /// heap of any of its `r` cells; each is estimated as
    /// [`query_frequency`](Hydra::query_frequency) does, the median over rows
    /// of its `(Q, m)` counter. Candidates estimated at zero or below are
    /// dropped, so fewer than `k` may return. Ties break on the encoded key,
    /// so the order is deterministic.
    pub fn query_top_k(
        &self,
        key: &[Option<&str>],
        k: usize,
    ) -> Result<Vec<(OwnedDataInput, f64)>, String> {
        if !matches!(self.prototype, HydraCounter::UnivMon(_)) {
            return Err(format!(
                "Hydra top-k needs UnivMon cells, not {}",
                self.prototype
            ));
        }
        let (subkey, hashed_val) = self.subkey_hash(key)?;
        let mut prefix = PairKey::new();
        subkey_prefix_into(&subkey, &mut prefix);

        let mut candidates = std::collections::HashSet::new();
        for row in 0..self.rows {
            let col = self.cells.col_for_row(&hashed_val, row);
            let HydraCounter::UnivMon(cell) = &self.cells[row][col] else {
                continue;
            };
            for heap in cell.layer_heaps.iter() {
                for entry in heap.heap() {
                    if let OwnedDataInput::Bytes(bytes) = &entry.key
                        && bytes.starts_with(&prefix)
                        && bytes.len() > prefix.len() + ROW_SUFFIX_BYTES
                    {
                        candidates.insert(&bytes[..bytes.len() - ROW_SUFFIX_BYTES]);
                    }
                }
            }
        }

        let mut row_keys = PairKey::new();
        let mut estimated: Vec<(&[u8], f64)> = candidates
            .into_iter()
            .map(|pair| (pair, self.pair_frequency(&hashed_val, pair, &mut row_keys)))
            .filter(|&(_, estimate)| estimate > 0.0)
            .collect();
        estimated.sort_unstable_by(|l, r| r.1.total_cmp(&l.1).then_with(|| l.0.cmp(r.0)));
        estimated.truncate(k);
        estimated
            .into_iter()
            .map(|(bytes, estimate)| {
                cell_key_value(&bytes[prefix.len()..])
                    .map(|value| (value, estimate))
                    .ok_or_else(|| "Hydra cell holds a malformed (Q, m) key".to_string())
            })
            .collect()
    }

    /// Estimated total mass of a subpopulation (`count by (g)`), `key` as for
    /// [`query_key`](Hydra::query_key): the row minimum of the subkey's cell
    /// [`HydraCounter::total_mass`]. Count-Min and KLL only; see `docs/api/api_hydra.md`.
    pub fn query_group_total(&self, key: &[Option<&str>]) -> Result<f64, String> {
        let (_, hashed_val) = self.subkey_hash(key)?;
        self.prototype.total_mass()?;

        Ok(self.cells.fast_query_min(&hashed_val, |counter, _, _| {
            counter.total_mass().unwrap_or(0.0)
        }))
    }

    /// Whether the cells count `(Q, m)` pairs: UnivMon, Count-Min and Count
    /// Sketch cells do. KLL cells rank the value itself and HyperLogLog cells
    /// count distinct values, so they count `m`.
    fn counts_pairs(&self) -> bool {
        matches!(
            self.prototype,
            HydraCounter::UnivMon(_)
                | HydraCounter::CountMinSketch(_)
                | HydraCounter::CountSketch(_)
        )
    }

    /// The median over rows of each row's UnivMon estimate of its own key
    /// for `pair` ([`row_keys_into`]); `row_keys` is scratch.
    fn pair_frequency(&self, hashed_val: &MatrixHash, pair: &[u8], row_keys: &mut PairKey) -> f64 {
        row_keys_into(pair, self.rows, row_keys);
        let rows = self.rows;
        self.cells
            .fast_query_median_with_key(hashed_val, row_keys, |counter, row_keys, row, _| {
                match counter {
                    HydraCounter::UnivMon(cell) => {
                        cell.estimate_frequency(&DataInput::Bytes(row_key(row_keys, rows, row)))
                    }
                    _ => 0.0,
                }
            })
    }

    /// The encoded subkey of a positional query key and its grid hash.
    fn subkey_hash(&self, key: &[Option<&str>]) -> Result<(Vec<u8>, MatrixHash), String> {
        let (mask, values) = self.schema.resolve_query(key)?;
        let mut subkey = Vec::new();
        self.schema.encode_subkey_into(&values, mask, &mut subkey);
        let hash = hash_for_matrix_seeded(
            HYDRA_SEED_INDEX,
            self.rows,
            self.cols,
            &DataInput::Bytes(&subkey),
        );
        Ok((subkey, hash))
    }

    /// Bytes this Hydra holds: the struct, its cells
    /// ([`HydraCounter::memory_bytes`]), the prototype's heap and the schema's
    /// labels.
    pub fn memory_bytes(&self) -> usize {
        let heap = |cell: &HydraCounter| cell.memory_bytes() - size_of::<HydraCounter>();
        let labels = |labels: &Vec<String>| {
            labels.capacity() * size_of::<String>()
                + labels.iter().map(String::capacity).sum::<usize>()
        };
        size_of::<Self>()
            + size_of_val(self.cells.as_slice())
            + self.cells.as_slice().iter().map(heap).sum::<usize>()
            + heap(&self.prototype)
            + labels(&self.schema.labels)
            + labels(&self.schema.escaped_labels)
    }

    /// Convenience method for querying frequency (for CountMinSketch-based Hydra)
    /// This is a wrapper around query_key with HydraQuery::Frequency
    pub fn query_frequency(&self, key: &[Option<&str>], value: &DataInput) -> Result<f64, String> {
        self.query_key(key, &HydraQuery::Frequency(value.clone()))
    }

    /// Convenience method for querying cumulative distribution for a tracked metric
    /// This is a wrapper around query_key with HydraQuery::Cdf
    pub fn query_cdf(&self, key: &[Option<&str>], threshold: f64) -> Result<f64, String> {
        self.query_key(key, &HydraQuery::Cdf(threshold))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CountMinSketch, CountSketch, Ertl, FastPath, HyperLogLog, Kll, UnivMon, Vector2D};

    const EPSILON: f64 = 1e-6;

    /// Three generic key columns, matching the `keyN;keyM;keyP` fixtures below.
    const K3: [&str; 3] = ["c0", "c1", "c2"];

    fn query_cdf(hydra: &Hydra, key_parts: &[Option<&str>], threshold: f64) -> f64 {
        hydra
            .query_cdf(key_parts, threshold)
            .expect("well-formed quantile query")
    }

    fn build_kll_test_hydra() -> Hydra {
        let template = HydraCounter::Kll(Kll::default());
        let mut hydra = Hydra::with_schema(3, 1024, K3, template).expect("valid schema");

        let dataset = [
            (["key1", "key2", "key3"], 10.0),
            (["key1", "key2", "key3"], 20.0),
            (["key1", "key2", "key3"], 30.0),
            (["key4", "key5", "key6"], 40.0),
            (["key4", "key5", "key6"], 50.0),
            (["key4", "key5", "key6"], 60.0),
            (["key7", "key8", "key9"], 70.0),
            (["key7", "key8", "key9"], 80.0),
            (["key7", "key8", "key9"], 90.0),
        ];

        for (key, value) in dataset {
            let input = DataInput::F64(value);
            hydra.update(&key, &input, None).expect("schema arity");
        }

        hydra
    }

    #[test]
    fn hydra_updates_countmin_frequency() {
        let mut hydra = Hydra::with_schema(
            3,
            32,
            ["user", "session"],
            HydraCounter::CountMinSketch(CountMinSketch::<Vector2D<i32>, FastPath>::default()),
        )
        .expect("valid schema");
        let value = DataInput::String("event".to_string());

        for _ in 0..5 {
            hydra
                .update(&["alice", "s1"], &value, None)
                .expect("schema arity");
        }

        let combined = hydra
            .query_frequency(&[Some("alice"), Some("s1")], &value)
            .expect("well-formed query");
        assert!(
            combined >= 5.0,
            "expected frequency at least 5, got {combined}"
        );

        let unrelated = hydra
            .query_frequency(&[Some("other"), None], &value)
            .expect("well-formed query");
        assert_eq!(unrelated, 0.0);
    }

    #[test]
    fn hydra_updates_countmin_frequency_multiple_values() {
        let mut hydra = Hydra::with_schema(
            3,
            32,
            K3,
            HydraCounter::CountMinSketch(CountMinSketch::<Vector2D<i32>, FastPath>::default()),
        )
        .expect("valid schema");

        for i in 0..5 {
            for _ in 0..i {
                let value = DataInput::I64(i as i64);
                hydra
                    .update(&["key1", "key2", "key3"], &value, None)
                    .expect("schema arity");
            }
        }

        for i in 0..5 {
            let query_value = DataInput::I64(i as i64);
            let combined = hydra
                .query_frequency(&[Some("key1"), None, Some("key3")], &query_value)
                .expect("well-formed query");
            assert!(
                combined >= i as f64,
                "expected frequency at least {i}, got {combined}"
            );
        }

        let unrelated_value = DataInput::I64(0);
        let unrelated = hydra
            .query_frequency(&[Some("other"), None, None], &unrelated_value)
            .expect("well-formed query");
        assert_eq!(unrelated, 0.0);
    }

    #[test]
    fn hydra_round_trip_serialization() {
        let template = HydraCounter::CountMinSketch(
            CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 64),
        );
        let mut hydra = Hydra::with_schema(3, 64, ["city", "device", "country"], template)
            .expect("valid schema");

        let dataset = [
            (["nyc", "phone", "us"], "event_a"),
            (["nyc", "phone", "us"], "event_a"),
            (["nyc", "browser", "us"], "event_b"),
            (["sfo", "phone", "us"], "event_c"),
            (["nyc", "phone", "ca"], "event_a"),
        ];

        for (key, value) in dataset {
            hydra
                .update(&key, &DataInput::String(value.to_string()), None)
                .expect("schema arity");
        }

        let hot_value = DataInput::String("event_a".to_string());
        let cold_value = DataInput::String("event_c".to_string());

        let freq_before = hydra
            .query_frequency(&[Some("nyc"), Some("phone"), None], &hot_value)
            .expect("well-formed query");
        let region_before = hydra
            .query_frequency(&[Some("sfo"), None, None], &cold_value)
            .expect("well-formed query");

        let encoded = hydra
            .to_asapv1()
            .expect("serialize Hydra into an ASAPv1 envelope");
        assert!(encoded.starts_with(b"ASAPv1"));
        assert_eq!(&encoded[7..10], &[2u8, 0x07, 0x01]); // kind_id_len=2, Hydra over Count-Min
        let data = encoded.clone();

        let decoded = Hydra::from_asapv1(&data).expect("deserialize Hydra from an ASAPv1 envelope");

        assert_eq!(hydra.rows, decoded.rows);
        assert_eq!(hydra.cols, decoded.cols);
        assert_eq!(hydra.cells.rows(), decoded.cells.rows());
        assert_eq!(hydra.cells.cols(), decoded.cells.cols());
        // The key schema is part of the payload: without it the decoded sketch
        // could not reproduce a single subkey.
        assert_eq!(hydra.schema(), decoded.schema());
        match &decoded.prototype {
            HydraCounter::CountMinSketch(_) => {}
            other => panic!("expected CM template, got {other:?}"),
        }

        let freq_after = decoded
            .query_frequency(&[Some("nyc"), Some("phone"), None], &hot_value)
            .expect("well-formed query");
        let region_after = decoded
            .query_frequency(&[Some("sfo"), None, None], &cold_value)
            .expect("well-formed query");

        assert_eq!(freq_before, freq_after, "frequency changed after serde");
        assert_eq!(
            region_before, region_after,
            "region frequency changed after serde"
        );
        assert_eq!(
            decoded.to_asapv1().expect("re-serialize"),
            encoded,
            "a decoded Hydra re-serialized to different bytes"
        );
    }

    #[test]
    fn hydra_subpopulation_frequency_test() {
        // Build test dataset using CountMinSketch for frequency queries
        let mut hydra = Hydra::with_schema(
            3,
            64,
            K3,
            HydraCounter::CountMinSketch(CountMinSketch::<Vector2D<i32>, FastPath>::default()),
        )
        .expect("valid schema");

        let dataset = [
            (["key1", "key2", "key3"], 10.0),
            (["key1", "key2", "key4"], 10.0),
            (["key1", "key2", "key3"], 20.0),
            (["key1", "key2", "key3"], 30.0),
            (["key4", "key5", "key6"], 40.0),
            (["key4", "key5", "key6"], 50.0),
            (["key4", "key5", "key6"], 60.0),
            (["key7", "key8", "key9"], 70.0),
            (["key7", "key8", "key9"], 80.0),
            (["key7", "key8", "key9"], 90.0),
        ];

        // Insert all data points
        for (key, value) in dataset {
            let input = DataInput::F64(value);
            hydra.update(&key, &input, None).expect("schema arity");
        }

        let freq = |key: &[Option<&str>], value: f64| {
            hydra
                .query_frequency(key, &DataInput::F64(value))
                .expect("well-formed query")
        };

        // Test single label subpopulation queries
        // key1 appears in 3 entries with values 10.0, 20.0, 30.0
        let freq_10 = freq(&[Some("key1"), None, None], 10.0);
        assert_eq!(
            freq_10, 2.0,
            "expected frequency of 10.0 for key1 to be 2, got {freq_10}"
        );

        let freq_20 = freq(&[Some("key1"), None, None], 20.0);
        assert_eq!(
            freq_20, 1.0,
            "expected frequency of 20.0 for key1 to be 1, got {freq_20}"
        );

        let freq_30 = freq(&[Some("key1"), None, None], 30.0);
        assert_eq!(
            freq_30, 1.0,
            "expected frequency of 30.0 for key1 to be 1, got {freq_30}"
        );

        // key4 appears in 3 entries with values 40.0, 50.0, 60.0
        let freq_40 = freq(&[Some("key4"), None, None], 40.0);
        assert_eq!(
            freq_40, 1.0,
            "expected frequency of 40.0 for key4 to be 1, got {freq_40}"
        );

        // Test multi-label subpopulation queries
        let freq_multi = freq(&[Some("key1"), None, Some("key3")], 10.0);
        assert_eq!(
            freq_multi, 1.0,
            "expected frequency of 10.0 for c0=key1,c2=key3 to be 1, got {freq_multi}"
        );

        // (key1, key2, key3) is the full key appearing 3 times
        let freq_full = freq(&[Some("key1"), Some("key2"), Some("key3")], 20.0);
        assert_eq!(
            freq_full, 1.0,
            "expected frequency of 20.0 for the full key to be 1, got {freq_full}"
        );

        // Test cross-population queries (key1 in c0 and key8 in c1 never co-occur)
        let freq_cross = freq(&[Some("key1"), Some("key8"), None], 10.0);
        assert_eq!(
            freq_cross, 0.0,
            "expected frequency of 10.0 for c0=key1,c1=key8 to be 0/empty, got {freq_cross}"
        );
    }

    #[test]
    fn hydra_subpopulation_cardinality_test() {
        use crate::sketches::hll::{Ertl, HyperLogLog};

        // Build test dataset using HyperLogLog for cardinality queries
        let mut hydra =
            Hydra::with_schema(5, 128, K3, HydraCounter::Hll(HyperLogLog::<Ertl>::new()))
                .expect("valid schema");

        let dataset = [
            (["key1", "key2", "key3"], 10.0),
            (["key1", "key2", "key3"], 20.0),
            (["key1", "key2", "key3"], 30.0),
            (["key4", "key5", "key6"], 40.0),
            (["key4", "key5", "key6"], 50.0),
            (["key4", "key5", "key6"], 60.0),
            (["key7", "key8", "key9"], 70.0),
            (["key7", "key8", "key9"], 80.0),
            (["key7", "key8", "key9"], 90.0),
        ];

        // Insert all data points (HLL tracks distinct values)
        for (key, value) in dataset {
            let input = DataInput::F64(value);
            hydra.update(&key, &input, None).expect("schema arity");
        }

        let card = |key: &[Option<&str>]| {
            hydra
                .query_key(key, &HydraQuery::Cardinality)
                .expect("well-formed query")
        };

        // Test single label cardinality
        // key1 appears with 3 distinct values: 10.0, 20.0, 30.0
        let card_key1 = card(&[Some("key1"), None, None]);
        assert!(
            (card_key1 - 3.0).abs() < EPSILON,
            "expected cardinality near 3 for key1, got {card_key1}"
        );

        // key4 appears with 3 distinct values: 40.0, 50.0, 60.0
        let card_key4 = card(&[Some("key4"), None, None]);
        assert!(
            (card_key4 - 3.0).abs() < EPSILON,
            "expected cardinality near 3 for key4, got {card_key4}"
        );

        // key7 appears with 3 distinct values: 70.0, 80.0, 90.0
        let card_key7 = card(&[Some("key7"), None, None]);
        assert!(
            (card_key7 - 3.0).abs() < EPSILON,
            "expected cardinality near 3 for key7, got {card_key7}"
        );

        // Test multi-label cardinality
        // (c0=key1, c1=key2) appears together with 3 distinct values
        let card_multi = card(&[Some("key1"), Some("key2"), None]);
        assert!(
            (card_multi - 3.0).abs() < EPSILON,
            "expected cardinality near 3 for c0=key1,c1=key2, got {card_multi}"
        );

        // The full key has 3 distinct values
        let card_full = card(&[Some("key1"), Some("key2"), Some("key3")]);
        assert!(
            (card_full - 3.0).abs() < EPSILON,
            "expected cardinality near 3 for the full key, got {card_full}"
        );

        // Cross-population query. Note key1 and key7 are both c0 values, so under
        // a schema they are mutually exclusive by construction rather than merely
        // absent; the meaningful cross-population probe pairs distinct columns.
        let card_cross = card(&[Some("key1"), Some("key8"), None]);
        assert_eq!(
            card_cross, 0.0,
            "expected cardinality 0 for non-overlapping keys"
        );

        // Test unrelated key (never inserted)
        let card_unrelated = card(&[Some("unknown"), None, None]);
        assert_eq!(
            card_unrelated, 0.0,
            "expected cardinality 0 for unknown key"
        );
    }

    #[test]
    fn hydra_tracks_kll_quantiles() {
        let mut hydra = Hydra::with_schema(
            3,
            64,
            ["metric", "stage"],
            HydraCounter::Kll(Kll::default()),
        )
        .expect("valid schema");
        let samples = [
            DataInput::F64(10.0),
            DataInput::F64(20.0),
            DataInput::F64(30.0),
            DataInput::F64(40.0),
            DataInput::F64(50.0),
        ];

        for sample in &samples {
            hydra
                .update(&["metrics", "latency"], sample, None)
                .expect("schema arity");
        }

        let quantile = hydra
            .query_key(&[Some("metrics"), Some("latency")], &HydraQuery::Cdf(30.0))
            .expect("well-formed query");
        assert!(
            (quantile - 0.6).abs() < 1e-9,
            "expected CDF near 0.6, got {quantile}"
        );

        let empty_bucket = hydra
            .query_key(&[Some("other"), Some("key")], &HydraQuery::Cdf(50.0))
            .expect("well-formed query");
        assert_eq!(empty_bucket, 0.0);
    }

    #[test]
    fn hydra_kll_single_label_cdfs() {
        let hydra = build_kll_test_hydra();

        assert!(
            (query_cdf(&hydra, &[Some("key1"), None, None], 15.0) - (1.0 / 3.0)).abs() < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key1"), None, None], 25.0) - (2.0 / 3.0)).abs() < EPSILON
        );
        assert!((query_cdf(&hydra, &[Some("key1"), None, None], 35.0) - 1.0).abs() < EPSILON);

        assert!(
            (query_cdf(&hydra, &[Some("key4"), None, None], 45.0) - (1.0 / 3.0)).abs() < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key4"), None, None], 55.0) - (2.0 / 3.0)).abs() < EPSILON
        );
        assert!((query_cdf(&hydra, &[Some("key4"), None, None], 65.0) - 1.0).abs() < EPSILON);

        assert!(
            (query_cdf(&hydra, &[Some("key7"), None, None], 75.0) - (1.0 / 3.0)).abs() < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key7"), None, None], 85.0) - (2.0 / 3.0)).abs() < EPSILON
        );
        assert!((query_cdf(&hydra, &[Some("key7"), None, None], 95.0) - 1.0).abs() < EPSILON);
    }

    #[test]
    fn hydra_kll_multi_label_cdfs() {
        let hydra = build_kll_test_hydra();

        assert!(
            (query_cdf(&hydra, &[Some("key1"), None, Some("key3")], 25.0) - (2.0 / 3.0)).abs()
                < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key1"), Some("key2"), Some("key3")], 30.0) - 1.0).abs()
                < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key4"), Some("key5"), None], 55.0) - (2.0 / 3.0)).abs()
                < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key4"), Some("key5"), Some("key6")], 60.0) - 1.0).abs()
                < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key7"), Some("key8"), Some("key9")], 85.0) - (2.0 / 3.0))
                .abs()
                < EPSILON
        );
        // key1 and key7 are both c0 values, so pair distinct columns that never
        // co-occur instead: c0=key1 with c1=key5.
        assert!(
            (query_cdf(&hydra, &[Some("key1"), Some("key5"), None], 50.0) - 0.0).abs() < EPSILON
        );
    }

    #[test]
    fn hydra_kll_extreme_queries() {
        let hydra = build_kll_test_hydra();

        assert!((query_cdf(&hydra, &[Some("key1"), None, None], 0.0) - 0.0).abs() < EPSILON);
        assert!((query_cdf(&hydra, &[Some("key1"), None, None], 100.0) - 1.0).abs() < EPSILON);

        assert!(
            (query_cdf(&hydra, &[Some("key4"), Some("key5"), Some("key6")], 35.0) - 0.0).abs()
                < EPSILON
        );
        assert!(
            (query_cdf(&hydra, &[Some("key4"), Some("key5"), Some("key6")], 100.0) - 1.0).abs()
                < EPSILON
        );

        assert!((query_cdf(&hydra, &[Some("unknown"), None, None], 50.0) - 0.0).abs() < EPSILON);
    }

    // Helper to generate a default CountMinSketch counter
    fn cm_counter() -> HydraCounter {
        HydraCounter::CountMinSketch(CountMinSketch::<Vector2D<i32>, FastPath>::default())
    }

    /// A deliberately tiny per-cell counter. The default CountMinSketch is 3x4096 i32
    /// (~49 KB) *per grid cell*, which is fine for a 3x64 grid and ruinous for a
    /// large one.
    fn small_cm_counter() -> HydraCounter {
        HydraCounter::CountMinSketch(CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(
            2, 64,
        ))
    }

    /// The subkey `schema` encodes for `values` under `mask`, as text.
    fn encoded(schema: &KeySchema, values: &[&str], mask: u32) -> String {
        let mut buf = Vec::new();
        schema.encode_subkey_into(values, mask, &mut buf);
        String::from_utf8(buf).expect("subkeys are UTF-8")
    }

    #[test]
    fn key_schema_encoding_names_its_columns() {
        let s3 = KeySchema::try_from(vec!["a".to_string(), "b".to_string(), "c".to_string()])
            .expect("valid schema");
        let s2 = KeySchema::try_from(vec!["x".to_string(), "y".to_string()]).expect("valid schema");

        // The column is named in the subkey, so the same value in two different
        // columns can never share a cell.
        assert_eq!(encoded(&s3, &["p", "q", "r"], 0b001), "a:p");
        assert_eq!(encoded(&s3, &["p", "q", "r"], 0b010), "b:q");
        assert_eq!(encoded(&s3, &["p", "q", "r"], 0b101), "a:p;c:r");

        // Arity ambiguity: the {a,c} projection of a 3-column row no longer
        // aliases the full key of a 2-column row over the same values.
        let wide = encoded(&s3, &["p", "q", "r"], 0b101);
        let narrow = encoded(&s2, &["p", "r"], 0b11);
        assert_ne!(wide, narrow);

        // Separators inside values stay unambiguous.
        let first = encoded(&s2, &["x;y", "z"], 0b11);
        let second = encoded(&s2, &["x", "y;z"], 0b11);
        assert_eq!(first, "x:x\\;y;y:z");
        assert_eq!(second, "x:x;y:y\\;z");
        assert_ne!(first, second);

        // Colons and backslashes are escaped too.
        let colon = encoded(&s2, &["a:b", "c"], 0b11);
        assert_eq!(colon, "x:a\\:b;y:c");
        let backslash = encoded(&s2, &["a\\b", "c"], 0b11);
        assert_eq!(backslash, "x:a\\\\b;y:c");

        // Labels are escaped at construction.
        let odd =
            KeySchema::try_from(vec!["a;b".to_string(), "c:d".to_string()]).expect("valid schema");
        let odd_buf = encoded(&odd, &["p", "q"], 0b11);
        assert_eq!(odd_buf, "a\\;b:p;c\\:d:q");

        // An empty value is legal and distinct from an unconstrained column.
        let empty = encoded(&s2, &["", "c"], 0b11);
        assert_eq!(empty, "x:;y:c");
        let unconstrained = encoded(&s2, &["", "c"], 0b10);
        assert_eq!(unconstrained, "y:c");
        assert_ne!(empty, unconstrained);
    }

    #[test]
    fn key_schema_rejects_invalid_column_lists() {
        assert!(KeySchema::try_from(Vec::<String>::new()).is_err());
        assert!(KeySchema::try_from(vec!["a".to_string(), "a".to_string()]).is_err());
        let too_many: Vec<String> = (0..=MAX_KEY_COLUMNS).map(|i| format!("c{i}")).collect();
        assert!(KeySchema::try_from(too_many).is_err());
    }

    #[test]
    fn hydra_subkeys_are_labelled_by_column() {
        let value = DataInput::Str("pkt");
        let freq = |h: &Hydra, key: &[Option<&str>]| {
            h.query_frequency(key, &value).expect("well-formed query")
        };

        // 1. Cross-column collision: `alice` in `src` is not visible as a `dst`.
        let mut h =
            Hydra::with_schema(3, 512, ["src", "dst"], small_cm_counter()).expect("valid schema");
        for _ in 0..10 {
            h.update(&["alice", "bob"], &value, None).expect("arity");
        }
        assert_eq!(freq(&h, &[Some("alice"), None]), 10.0);
        assert_eq!(freq(&h, &[None, Some("alice")]), 0.0);
        assert_eq!(freq(&h, &[None, Some("bob")]), 10.0);
        assert_eq!(freq(&h, &[Some("bob"), None]), 0.0);

        // 2. Structural characters inside values are escaped, not conflated.
        let mut h2 =
            Hydra::with_schema(3, 512, ["a", "b"], small_cm_counter()).expect("valid schema");
        h2.update(&["x;y", "z"], &value, None).expect("arity");
        h2.update(&["x", "y;z"], &value, None).expect("arity");
        assert_eq!(freq(&h2, &[Some("x;y"), None]), 1.0);
        assert_eq!(freq(&h2, &[Some("x"), None]), 1.0);
        assert_eq!(freq(&h2, &[None, Some("y;z")]), 1.0);
        assert_eq!(freq(&h2, &[None, Some("z")]), 1.0);

        // 3. An interior column can be left unconstrained.
        let mut h3 = Hydra::with_schema(3, 512, K3, small_cm_counter()).expect("valid schema");
        h3.update(&["p", "q", "r"], &value, None).expect("arity");
        h3.update(&["p", "other", "r"], &value, None)
            .expect("arity");
        assert_eq!(freq(&h3, &[Some("p"), None, Some("r")]), 2.0);
        assert_eq!(freq(&h3, &[Some("p"), Some("q"), Some("r")]), 1.0);
        assert_eq!(freq(&h3, &[None, Some("q"), None]), 1.0);

        // 4. Misuse is rejected rather than silently coerced.
        assert!(h3.update(&["p", "q"], &value, None).is_err());
        assert!(
            h3.query_key(&[Some("p")], &HydraQuery::Frequency(value.clone()))
                .is_err()
        );
        assert!(
            h3.query_key(&[None, None, None], &HydraQuery::Frequency(value.clone()))
                .is_err()
        );
        // A counter/query mismatch is an error, not a panic.
        assert!(
            h3.query_key(&[Some("p"), None, None], &HydraQuery::Cardinality)
                .is_err()
        );
        assert!(Hydra::with_schema(3, 64, ["a", "a"], small_cm_counter()).is_err());
        assert!(Hydra::with_schema(3, 64, Vec::<String>::new(), small_cm_counter()).is_err());
    }

    /// Exact probability that a *median* of `rows` row-estimates violates the
    /// bound, given per-row failure probability `p_row`. The median fails only
    /// when a strict majority of rows fail.
    ///
    /// This is deliberately not the `e^-rows` used by the Count-Min bound tests:
    /// that is the *min*-estimator bound, where all rows must fail at once.
    /// Hydra combines rows by median, so reusing it would understate delta by
    /// more than an order of magnitude.
    fn median_failure_probability(rows: usize, p_row: f64) -> f64 {
        let need = rows / 2 + 1;
        let mut total = 0.0;
        for k in need..=rows {
            let mut binom = 1.0_f64;
            for t in 0..k {
                binom = binom * (rows - t) as f64 / (t + 1) as f64;
            }
            total += binom * p_row.powi(k as i32) * (1.0 - p_row).powi((rows - k) as i32);
        }
        total
    }

    #[test]
    fn median_failure_probability_matches_binomial_tail() {
        // P[Bin(5, 1/4) >= 3] = 10*(1/4)^3*(3/4)^2 + 5*(1/4)^4*(3/4) + (1/4)^5
        assert!((median_failure_probability(5, 0.25) - 0.103_515_625).abs() < 1e-12);
        // P[Bin(3, 1/4) >= 2] = 3*(1/4)^2*(3/4) + (1/4)^3
        assert!((median_failure_probability(3, 0.25) - 0.156_25).abs() < 1e-12);
        assert!((median_failure_probability(5, 0.0) - 0.0).abs() < 1e-12);
        assert!((median_failure_probability(5, 1.0) - 1.0).abs() < 1e-12);
    }

    /// Exact per-subpopulation totals of `(key, count)` rows over two columns.
    fn exact_group_totals(
        rows: &[([&str; 2], i32)],
    ) -> std::collections::HashMap<(Option<String>, Option<String>), f64> {
        let mut totals = std::collections::HashMap::new();
        for (key, count) in rows {
            let [a, b] = key.map(|s| Some(s.to_string()));
            for group in [(a.clone(), None), (None, b.clone()), (a, b)] {
                *totals.entry(group).or_insert(0.0) += f64::from(*count);
            }
        }
        totals
    }

    fn group_total(h: &Hydra, group: &(Option<String>, Option<String>)) -> f64 {
        h.query_group_total(&[group.0.as_deref(), group.1.as_deref()])
            .expect("well-formed group-total query")
    }

    #[test]
    fn hydra_group_total_matches_exact_totals() {
        let rows: [([&str; 2], i32); 6] = [
            (["us", "ios"], 1),
            (["us", "ios"], 4),
            (["us", "android"], 2),
            (["eu", "ios"], 7),
            (["eu", "web"], 1),
            (["ap", "android"], 3),
        ];
        let exact = exact_group_totals(&rows);

        let mut cm = Hydra::with_schema(3, 4096, ["region", "os"], small_cm_counter())
            .expect("valid schema");
        let mut kll =
            Hydra::with_schema(3, 4096, ["region", "os"], HydraCounter::Kll(Kll::default()))
                .expect("valid schema");
        for (i, (key, count)) in rows.iter().enumerate() {
            // Distinct items, so the total is not one item's frequency.
            cm.update(key, &DataInput::I64(i as i64), Some(*count))
                .expect("arity");
            kll.update(key, &DataInput::F64(i as f64), Some(*count))
                .expect("arity");
        }

        for (group, total) in &exact {
            assert_eq!(group_total(&cm, group), *total, "CM group {group:?}");
            assert_eq!(group_total(&kll, group), *total, "KLL group {group:?}");
        }
        assert_eq!(cm.query_group_total(&[Some("sa"), None]).unwrap(), 0.0);

        let mut doubled = cm.clone();
        doubled.merge(&cm).expect("same shape");
        for (group, total) in &exact {
            assert_eq!(group_total(&doubled, group), 2.0 * total);
        }
    }

    #[test]
    fn hydra_group_total_rejects_misuse() {
        let cm = Hydra::with_schema(3, 64, ["a", "b"], small_cm_counter()).expect("valid schema");
        assert!(cm.query_group_total(&[Some("x")]).is_err());
        assert!(cm.query_group_total(&[None, None]).is_err());

        for counter in [
            count_counter(),
            HydraCounter::Hll(HyperLogLog::<Ertl>::default()),
            univmon_counter(),
        ] {
            let h = Hydra::with_schema(3, 64, ["a", "b"], counter).expect("valid schema");
            assert!(h.query_group_total(&[Some("x"), None]).is_err());
        }
    }

    /// A 5 x 64 grid with D = 2 and weighted updates, so cells collide.
    /// Returns the grid, the exact group totals and the total mass `N`.
    #[allow(clippy::type_complexity)]
    fn narrow_weighted_grid() -> (
        Hydra,
        std::collections::HashMap<(Option<String>, Option<String>), f64>,
        f64,
    ) {
        let mut h =
            Hydra::with_schema(5, 64, ["g", "h"], small_cm_counter()).expect("valid schema");
        let regions: Vec<String> = (0..60).map(|i| format!("r{i}")).collect();
        let oses = ["ios", "android", "web"];
        let mut rows: Vec<([&str; 2], i32)> = Vec::new();
        for (i, region) in regions.iter().enumerate() {
            for (j, os) in oses.iter().enumerate() {
                rows.push(([region.as_str(), os], 1 + ((i * 7 + j * 13) % 11) as i32));
            }
        }
        for (k, (key, count)) in rows.iter().enumerate() {
            h.update(key, &DataInput::I64(k as i64), Some(*count))
                .expect("arity");
        }
        let n = rows.iter().map(|(_, c)| f64::from(*c)).sum();
        (h, exact_group_totals(&rows), n)
    }

    #[test]
    fn hydra_group_total_takes_min_over_rows() {
        let (h, exact, _) = narrow_weighted_grid();
        let mut median_above_min = 0usize;
        for (group, total) in &exact {
            let (_, hash) = h
                .subkey_hash(&[group.0.as_deref(), group.1.as_deref()])
                .expect("well-formed");
            let mass = |c: &HydraCounter, _: usize, _: &MatrixHash| {
                c.total_mass().expect("Count-Min cell")
            };
            let row_min: f64 = h.cells.fast_query_min(&hash, mass);
            let row_median = h.cells.fast_query_median(&hash, mass);
            assert_eq!(group_total(&h, group), row_min, "group {group:?}");
            if row_median > row_min && row_min > *total {
                median_above_min += 1;
            }
        }
        // The grid must separate the two estimators for the check to bite.
        assert!(median_above_min > 0, "no group has median > min > exact");
    }

    #[test]
    fn hydra_group_total_obeys_documented_bound() {
        let (h, exact, n) = narrow_weighted_grid();
        // M = N * (2^D - 1); the min exceeds n_Q + 4M/w with probability <= (1/4)^r.
        let bound = 4.0 * n * 3.0 / h.cols as f64;
        let delta = 0.25_f64.powi(h.rows as i32);

        let mut violations = 0usize;
        let mut overestimated = 0usize;
        for (group, total) in &exact {
            let est = group_total(&h, group);
            assert!(est >= *total, "group {group:?}: {est} < {total}");
            if est > *total {
                overestimated += 1;
            }
            if est > total + bound {
                violations += 1;
            }
        }
        assert!(overestimated > 0, "grid too wide to exercise collisions");
        let rate = violations as f64 / exact.len() as f64;
        assert!(rate <= delta, "violation rate {rate} > delta {delta}");
    }

    #[test]
    fn hydra_merge_rejects_schema_mismatch() {
        let value = DataInput::Str("pkt");

        let mut a =
            Hydra::with_schema(3, 64, ["src", "dst"], small_cm_counter()).expect("valid schema");
        let mut reordered =
            Hydra::with_schema(3, 64, ["dst", "src"], small_cm_counter()).expect("valid schema");
        let different =
            Hydra::with_schema(3, 64, ["src", "port"], small_cm_counter()).expect("valid schema");
        let narrower =
            Hydra::with_schema(3, 64, ["src"], small_cm_counter()).expect("valid schema");

        a.update(&["alice", "bob"], &value, None).expect("arity");
        reordered
            .update(&["bob", "alice"], &value, None)
            .expect("arity");

        // Same label *set*, different declaration order: the API is positional,
        // so the merged result would have no unambiguous column order.
        assert!(a.merge(&reordered).is_err());
        assert!(a.merge(&different).is_err());
        assert!(a.merge(&narrower).is_err());

        // Identical schemas still merge.
        let mut same =
            Hydra::with_schema(3, 64, ["src", "dst"], small_cm_counter()).expect("valid schema");
        same.update(&["alice", "bob"], &value, None).expect("arity");
        assert!(a.merge(&same).is_ok());
        assert_eq!(
            a.query_frequency(&[Some("alice"), None], &value)
                .expect("well-formed query"),
            2.0
        );
    }

    // Helper to generate a default Count Sketch counter
    fn count_counter() -> HydraCounter {
        HydraCounter::CountSketch(CountSketch::<Vector2D<i32>, FastPath>::default())
    }

    // Helper to generate a default UnivMon counter
    fn univmon_counter() -> HydraCounter {
        HydraCounter::UnivMon(UnivMon::default())
    }

    #[test]
    fn test_count_min_frequency_query() {
        let mut counter = cm_counter();
        let key = DataInput::I64(42);

        // 1. Insert data
        counter.update(&key, None);
        counter.update(&key, None);
        counter.update(&key, None);

        // 2. Query Frequency (Valid)
        let query = HydraQuery::Frequency(key);
        let result = counter.query(&query);

        assert!(result.is_ok());
        // CountMinSketch isn't always exact, but for small inputs/defaults it usually is
        assert_eq!(result.unwrap(), 3.0);
    }

    #[test]
    fn test_count_min_invalid_query_types() {
        let counter = cm_counter();

        // 1. Test Quantile query (Invalid for CM)
        let result = counter.query(&HydraQuery::Quantile(0.5));
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err(),
            "Count-Min Sketch Counter does not support Quantile Query"
        );

        // 2. Test Cardinality query (Invalid for CM)
        let result = counter.query(&HydraQuery::Cardinality);
        assert!(result.is_err());
    }

    #[test]
    fn test_hll_cardinality_query() {
        let mut counter = HydraCounter::Hll(HyperLogLog::<Ertl>::default());

        // 1. Insert unique items
        for i in 0..100 {
            counter.update(&DataInput::I64(i), None);
        }
        // Duplicate insertions shouldn't affect cardinality
        counter.update(&DataInput::I64(0), None);

        // 2. Query Cardinality (Valid)
        let result = counter.query(&HydraQuery::Cardinality);
        assert!(result.is_ok());

        // HLL is probabilistic, check for reasonable error margin (e.g., +/- 5%)
        let card = result.unwrap();
        assert!(
            card > 90.0 && card < 110.0,
            "Expected approx 100, got {card}"
        );
    }

    #[test]
    fn merge_refuses_kll_cells_of_a_different_k() {
        let mut a =
            Hydra::with_schema(2, 8, ["region"], HydraCounter::Kll(Kll::with_k(200))).unwrap();
        let b = Hydra::with_schema(2, 8, ["region"], HydraCounter::Kll(Kll::with_k(100))).unwrap();
        let problem = a.merge(&b).expect_err("different k must not merge");
        assert!(problem.contains("k/m mismatch"), "got {problem}");
        let same =
            Hydra::with_schema(2, 8, ["region"], HydraCounter::Kll(Kll::with_k(200))).unwrap();
        assert!(a.merge(&same).is_ok());
    }

    #[test]
    fn test_kll_quantile_query() {
        // Assuming KLL has a default implementation
        let mut counter = HydraCounter::Kll(Kll::default());

        // Insert numbers 1 to 100
        for i in 1..=100 {
            counter.update(&DataInput::F64(i as f64), None);
        }

        // Query Median (0.5)
        let result = counter.query(&HydraQuery::Quantile(0.5));
        assert!(result.is_ok());

        // Median of 1..100 is approx 50
        let median = result.unwrap();
        assert!(
            (median - 50.0).abs() < 5.0,
            "Expected approx 50, got {median}"
        );
    }

    #[test]
    fn test_univmon_universal_queries() {
        let mut counter = univmon_counter();

        // Insert distribution:
        // Item "A": 10 times
        // Item "B": 20 times
        let key_a = DataInput::Str("A");
        let key_b = DataInput::Str("B");

        for _ in 0..10 {
            counter.update(&key_a, None);
        }
        for _ in 0..20 {
            counter.update(&key_b, None);
        }

        // 1. Test L1 Norm (Total Sum of Weights)
        // Should be 10 + 20 = 30
        let l1 = counter.query(&HydraQuery::L1Norm).unwrap();
        assert_eq!(l1, 30.0);

        // 2. Test Cardinality
        // Should be 2 ("A" and "B")
        let card = counter.query(&HydraQuery::Cardinality).unwrap();
        assert!((card - 2.0).abs() < 0.5, "Cardinality should be approx 2");

        // 3. Test Entropy
        // UnivMon calculates entropy, should be > 0 for this distribution
        let entropy = counter.query(&HydraQuery::Entropy).unwrap();
        assert!(entropy > 0.0);
    }

    #[test]
    fn test_merge_counters() {
        // Test merging two Count-Min sketches via the Hydra wrapper
        let mut c1 = cm_counter();
        let mut c2 = cm_counter();

        c1.update(&DataInput::I64(1), None);
        c2.update(&DataInput::I64(1), None);

        // Valid merge
        assert!(c1.merge(&c2).is_ok());

        let count = c1.query(&HydraQuery::Frequency(DataInput::I64(1))).unwrap();
        assert_eq!(count, 2.0, "Merge should sum the counts");

        // Invalid merge (Different types)
        let hll = HydraCounter::Hll(HyperLogLog::<Ertl>::default());
        assert!(c1.merge(&hll).is_err());
    }

    #[test]
    fn test_count_frequency_query() {
        let mut counter = count_counter();
        let key = DataInput::I64(7);

        for _ in 0..4 {
            counter.update(&key, None);
        }

        let query = HydraQuery::Frequency(key);
        let result = counter.query(&query);
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap(),
            4.0,
            "Count Sketch should track all inserts"
        );
    }

    #[test]
    fn test_count_invalid_query_types() {
        let counter = count_counter();

        let quantile = counter.query(&HydraQuery::Quantile(0.5));
        assert!(quantile.is_err());
        assert_eq!(
            quantile.unwrap_err(),
            "Count Sketch Counter does not support Quantile Query"
        );

        let cardinality = counter.query(&HydraQuery::Cardinality);
        assert!(cardinality.is_err());
    }
}

/// `(Q, m)`-keyed cells: universal-sketch cells (the Hydra-sketch of the
/// paper) with per-subpopulation item frequency, top-k, G-sums, merge and the
/// one-layer update, and Count-Min / Count Sketch cells with item frequency.
/// Deterministic: fixed seeds, no wall-clock assertions.
#[cfg(test)]
mod pair_key_tests {
    use super::*;
    use crate::common::OwnedDataInput;
    use crate::test_utils::sample_zipf_u64;
    use crate::{CountMinSketch, CountSketch, FastPath, UnivMon};
    use std::collections::HashMap;

    /// Theorem 2, `G_i(1 − ε_US) ≤ Ĝ_i ≤ G_i(1 + ε_US) + ε·G_S`, at these
    /// constants. `G_S` is the G-sum over every subpopulation of the stream,
    /// the mass the cells see after the fan-out.
    const EPS_US: f64 = 0.1;
    const EPS: f64 = 0.01;
    /// UnivMon's distinct count with 64-key heaps has a standard error near
    /// `sqrt(1.35 / 64) ≈ 0.15` (`docs/api/api_univmon.md`), so its `ε_US`
    /// is wider.
    const EPS_US_DISTINCT: f64 = 0.3;

    const SCHEMA: [&str; 2] = ["a", "b"];
    const A_VALUES: u64 = 4;
    const B_VALUES: u64 = 4;

    fn univmon_hydra(cols: usize, one_layer: bool) -> Hydra {
        let cell = HydraCounter::UnivMon(UnivMon::new(64, 3, 512, 8));
        let hydra = Hydra::with_schema(3, cols, SCHEMA, cell).expect("valid schema");
        if one_layer {
            hydra
        } else {
            hydra.with_standard_update().expect("UnivMon cells")
        }
    }

    /// One record: `(a, b, m)`.
    type Record = (u64, u64, u64);

    /// Zipf(1.1) background over 300 values, plus planted heavy items: item
    /// `5000 + a` gets 400 extra records in `{a}` (spread over `b`), and item
    /// `6000 + 4a + b` gets 150 extra records in `{a, b}`.
    fn stream() -> Vec<Record> {
        let background = sample_zipf_u64(300, 1.1, 12_000, 0x5eed);
        let mut records: Vec<Record> = background
            .iter()
            .enumerate()
            .map(|(i, &m)| {
                let i = i as u64;
                (i % A_VALUES, (i / A_VALUES) % B_VALUES, m)
            })
            .collect();
        for a in 0..A_VALUES {
            for i in 0..400 {
                records.push((a, i % B_VALUES, 5000 + a));
            }
            for b in 0..B_VALUES {
                for _ in 0..150 {
                    records.push((a, b, 6000 + 4 * a + b));
                }
            }
        }
        records
    }

    fn feed(hydra: &mut Hydra, records: &[Record]) {
        for &(a, b, m) in records {
            let (a, b) = (a.to_string(), b.to_string());
            hydra
                .update(&[&a, &b], &DataInput::U64(m), None)
                .expect("schema arity");
        }
    }

    /// A subpopulation: `a` always constrained, `b` optionally.
    type Subpopulation = (u64, Option<u64>);

    fn subpopulations() -> Vec<Subpopulation> {
        let mut all = Vec::new();
        for a in 0..A_VALUES {
            all.push((a, None));
            for b in 0..B_VALUES {
                all.push((a, Some(b)));
            }
        }
        all
    }

    fn contains(q: Subpopulation, record: &Record) -> bool {
        record.0 == q.0 && q.1.is_none_or(|b| record.1 == b)
    }

    /// Exact item frequencies of one subpopulation.
    fn exact_frequencies(records: &[Record], q: Subpopulation) -> HashMap<u64, u64> {
        let mut freq = HashMap::new();
        for record in records.iter().filter(|r| contains(q, r)) {
            *freq.entry(record.2).or_insert(0) += 1;
        }
        freq
    }

    /// Every subpopulation one record fans out into, `{a}`, `{b}` and
    /// `{a, b}`, each with its exact item frequencies: the stream `S` of
    /// Theorem 2.
    fn every_subpopulation_frequencies(records: &[Record]) -> Vec<HashMap<u64, u64>> {
        let mut groups: HashMap<(Option<u64>, Option<u64>), HashMap<u64, u64>> = HashMap::new();
        for &(a, b, m) in records {
            for q in [(Some(a), None), (None, Some(b)), (Some(a), Some(b))] {
                *groups.entry(q).or_default().entry(m).or_insert(0) += 1;
            }
        }
        groups.into_values().collect()
    }

    fn g_sum(freq: &HashMap<u64, u64>, g: impl Fn(f64) -> f64) -> f64 {
        freq.values().map(|&f| g(f as f64)).sum()
    }

    fn key_of(q: Subpopulation) -> (String, Option<String>) {
        (q.0.to_string(), q.1.map(|b| b.to_string()))
    }

    fn query_of(key: &(String, Option<String>)) -> [Option<&str>; 2] {
        [Some(key.0.as_str()), key.1.as_deref()]
    }

    fn assert_theorem_2(estimate: f64, exact: f64, stream: f64, eps_us: f64, what: &str) {
        let low = exact * (1.0 - eps_us);
        let high = exact * (1.0 + eps_us) + EPS * stream;
        assert!(
            (low..=high).contains(&estimate),
            "{what}: estimate {estimate} outside [{low}, {high}] (exact {exact})"
        );
    }

    fn top_k(hydra: &Hydra, q: Subpopulation, k: usize) -> Vec<(OwnedDataInput, f64)> {
        let key = key_of(q);
        hydra
            .query_top_k(&query_of(&key), k)
            .expect("UnivMon cells answer top-k")
    }

    /// Per-subpopulation top-k on a Zipf stream with planted heavy items:
    /// the planted items are found, the true top 5 is recalled, and every
    /// returned count meets Theorem 2 with `g(f) = f` on that item.
    fn check_top_k(one_layer: bool) {
        let records = stream();
        let mut hydra = univmon_hydra(64, one_layer);
        feed(&mut hydra, &records);
        let stream_mass = 3.0 * records.len() as f64;

        for q in subpopulations() {
            let exact = exact_frequencies(&records, q);
            let mut truth: Vec<(u64, u64)> = exact.iter().map(|(&m, &f)| (m, f)).collect();
            truth.sort_unstable_by(|l, r| r.1.cmp(&l.1).then(l.0.cmp(&r.0)));

            let found = top_k(&hydra, q, 5);
            assert_eq!(found.len(), 5, "{q:?}: asked for 5 items");
            let items: Vec<u64> = found
                .iter()
                .map(|(key, _)| match key {
                    OwnedDataInput::U64(m) => *m,
                    other => panic!("{q:?}: value came back as {other:?}"),
                })
                .collect();

            let planted = match q.1 {
                None => 5000 + q.0,
                Some(b) => 6000 + 4 * q.0 + b,
            };
            assert!(
                items.contains(&planted),
                "{q:?}: planted {planted} missing from {items:?}"
            );
            let recalled = truth[..5].iter().filter(|(m, _)| items.contains(m)).count();
            assert!(
                recalled >= 4,
                "{q:?}: recalled {recalled}/5 of {truth:?}, got {items:?}"
            );

            for (m, (_, estimate)) in items.iter().zip(&found) {
                let f = *exact.get(m).unwrap_or(&0) as f64;
                assert_theorem_2(
                    *estimate,
                    f,
                    stream_mass,
                    EPS_US,
                    &format!("{q:?} item {m}"),
                );
            }
            assert!(
                found.windows(2).all(|w| w[0].1 >= w[1].1),
                "{q:?}: top-k not sorted by count: {found:?}"
            );
        }
    }

    #[test]
    fn top_k_per_subpopulation_finds_planted_heavy_items() {
        check_top_k(false);
    }

    #[test]
    fn top_k_per_subpopulation_with_one_layer_update() {
        check_top_k(true);
    }

    /// A light pair that collides with a heavy pair in one row's UnivMon
    /// cell must not collide in the other rows too, or the median over rows
    /// cannot remove it, from `query_frequency` or from `query_top_k`. With
    /// 1×16 Count Sketches in 2 layers a light item lands on the heavy one's
    /// counter with probability about 1/32 per row; three rows read it
    /// inflated only when two of them collide. Hashed alike in every row,
    /// three rows would read exactly as often inflated as one.
    #[test]
    fn univmon_rows_do_not_repeat_a_pair_collision() {
        for standard in [false, true] {
            let inflated = |rows: usize| {
                let (mut frequency, mut top_k) = (0, 0);
                for m in 1..=600u64 {
                    let cell = HydraCounter::UnivMon(UnivMon::new(4, 1, 16, 2));
                    let mut hydra = Hydra::with_schema(rows, 1, ["g"], cell).unwrap();
                    if standard {
                        hydra = hydra.with_standard_update().unwrap();
                    }
                    hydra.update(&["x"], &DataInput::U64(0), Some(100)).unwrap();
                    hydra.update(&["x"], &DataInput::U64(m), None).unwrap();
                    if hydra
                        .query_frequency(&[Some("x")], &DataInput::U64(m))
                        .unwrap()
                        != 1.0
                    {
                        frequency += 1;
                    }
                    let reported = hydra.query_top_k(&[Some("x")], 2).unwrap();
                    if !reported.contains(&(OwnedDataInput::U64(m), 1.0)) {
                        top_k += 1;
                    }
                }
                (frequency, top_k)
            };
            let (one, three) = (inflated(1), inflated(3));
            assert!(one.0 > 0, "standard={standard}: no light item collided");
            assert!(
                3 * three.0 < one.0 && 3 * three.1 < one.1,
                "standard={standard}: inflated (frequency, top-k) {three:?}/600 over 3 rows, {one:?}/600 over 1 row"
            );
        }
    }

    /// With one column every subpopulation shares every cell. Keyed by
    /// `(Q, m)` the cells still tell `{g = x}` from `{g = y}`; keyed by `m`
    /// alone both would read the same cell contents and answer identically.
    #[test]
    fn colliding_subpopulations_keep_their_own_heavy_hitters() {
        for one_layer in [false, true] {
            let cell = HydraCounter::UnivMon(UnivMon::new(16, 3, 512, 4));
            let mut hydra = Hydra::with_schema(3, 1, ["g"], cell).expect("valid schema");
            if !one_layer {
                hydra = hydra.with_standard_update().expect("UnivMon cells");
            }
            let mut add = |g: &str, m: u64, times: usize| {
                for _ in 0..times {
                    hydra.update(&[g], &DataInput::U64(m), None).unwrap();
                }
            };
            add("x", 1, 100);
            add("y", 2, 100);
            add("x", 3, 5);
            add("y", 3, 7);

            let x = hydra.query_top_k(&[Some("x")], 1).unwrap();
            let y = hydra.query_top_k(&[Some("y")], 1).unwrap();
            assert_eq!(
                x,
                vec![(OwnedDataInput::U64(1), 100.0)],
                "one_layer={one_layer}"
            );
            assert_eq!(
                y,
                vec![(OwnedDataInput::U64(2), 100.0)],
                "one_layer={one_layer}"
            );

            let freq = |g: &str, m: u64| {
                hydra
                    .query_frequency(&[Some(g)], &DataInput::U64(m))
                    .unwrap()
            };
            assert_eq!(freq("x", 2), 0.0, "item 2 never occurs in x");
            assert_eq!(freq("y", 1), 0.0, "item 1 never occurs in y");
            assert_eq!(freq("x", 3), 5.0);
            assert_eq!(freq("y", 3), 7.0);
            // A subpopulation nobody wrote still maps onto the shared cell.
            assert!(hydra.query_top_k(&[Some("z")], 3).unwrap().is_empty());
        }
    }

    /// L1, L2, distinct count and entropy per subpopulation still meet
    /// Theorem 2 once the cells are keyed by `(Q, m)`: the cell's G-sum is
    /// `G_i` plus the colliding subpopulations' own G-sums, which is exactly
    /// the noise term `N_j` of the proof.
    fn check_g_sums(one_layer: bool) {
        let records = stream();
        let mut hydra = univmon_hydra(256, one_layer);
        feed(&mut hydra, &records);
        let everything = every_subpopulation_frequencies(&records);
        let stream_g = |g: &dyn Fn(f64) -> f64| everything.iter().map(|f| g_sum(f, g)).sum::<f64>();
        let (l1_s, f2_s, f0_s) = (stream_g(&|f| f), stream_g(&|f| f * f), stream_g(&|_| 1.0));

        for q in subpopulations() {
            let exact = exact_frequencies(&records, q);
            let key = key_of(q);
            let query = |what: HydraQuery| hydra.query_key(&query_of(&key), &what).unwrap();
            let what = |stat: &str| format!("{stat} of {q:?}, one_layer={one_layer}");

            let l1 = g_sum(&exact, |f| f);
            assert_theorem_2(query(HydraQuery::L1Norm), l1, l1_s, 0.0, &what("L1"));
            let l2 = query(HydraQuery::L2Norm);
            assert_theorem_2(l2 * l2, g_sum(&exact, |f| f * f), f2_s, EPS_US, &what("F2"));
            let f0 = g_sum(&exact, |_| 1.0);
            let distinct = query(HydraQuery::Cardinality);
            assert_theorem_2(distinct, f0, f0_s, EPS_US_DISTINCT, &what("distinct"));

            // Entropy is not a G-sum, so Theorem 2 does not state it; with
            // `w = 256` columns over 40 subpopulations the median row is
            // collision free, and the estimate is the subpopulation's own.
            // UnivMon's terminal layout (the one-layer update) reads entropy
            // high while its heaps are incomplete, about 7% for one 64-key
            // cell of this stream, hence the wider tolerance there.
            let tolerance = if one_layer { 0.25 } else { EPS_US };
            let entropy = l1.log2() - g_sum(&exact, |f| f * f.log2()) / l1;
            let estimate = query(HydraQuery::Entropy);
            assert!(
                (estimate - entropy).abs() <= tolerance * entropy,
                "{}: {estimate} vs {entropy}",
                what("entropy")
            );
        }
    }

    #[test]
    fn g_sums_per_subpopulation_meet_theorem_2() {
        check_g_sums(false);
    }

    #[test]
    fn g_sums_per_subpopulation_meet_theorem_2_with_one_layer_update() {
        check_g_sums(true);
    }

    /// Two Hydras over the halves of a stream, merged, answer like one built
    /// over the whole: counters add exactly, so item frequencies, L1 and L2
    /// are equal, and the rebuilt heaps return the same top-k.
    fn check_merge(one_layer: bool) {
        let records = stream();
        let half = |parity: usize| -> Vec<Record> {
            records.iter().skip(parity).step_by(2).copied().collect()
        };
        let (left, right) = (half(0), half(1));

        let mut merged = univmon_hydra(64, one_layer);
        feed(&mut merged, &left);
        let mut other = univmon_hydra(64, one_layer);
        feed(&mut other, &right);
        merged.merge(&other).expect("same shape");
        let mut whole = univmon_hydra(64, one_layer);
        feed(&mut whole, &records);

        for q in subpopulations() {
            let key = key_of(q);
            let query = query_of(&key);
            let both = |what: &HydraQuery| {
                (
                    merged.query_key(&query, what).unwrap(),
                    whole.query_key(&query, what).unwrap(),
                )
            };
            let (l1_merged, l1_whole) = both(&HydraQuery::L1Norm);
            assert_eq!(l1_merged, l1_whole, "{q:?} L1");
            let (l2_merged, l2_whole) = both(&HydraQuery::L2Norm);
            assert!((l2_merged - l2_whole).abs() <= 1e-9 * l2_whole, "{q:?} L2");
            let (d_merged, d_whole) = both(&HydraQuery::Cardinality);
            assert!(
                (d_merged - d_whole).abs() <= EPS_US_DISTINCT * d_whole,
                "{q:?} distinct {d_merged} vs {d_whole}"
            );
            assert_eq!(
                top_k(&merged, q, 5),
                top_k(&whole, q, 5),
                "{q:?} top-k, one_layer={one_layer}"
            );
            for m in [5000 + q.0, 7, 0] {
                let (f_merged, f_whole) = both(&HydraQuery::Frequency(DataInput::U64(m)));
                assert_eq!(f_merged, f_whole, "{q:?} frequency of {m}");
            }
        }
    }

    #[test]
    fn merge_answers_as_one_hydra_over_the_union() {
        check_merge(false);
    }

    #[test]
    fn merge_answers_as_one_hydra_over_the_union_with_one_layer_update() {
        check_merge(true);
    }

    #[test]
    fn merge_refuses_mixed_update_layouts() {
        let mut standard = univmon_hydra(8, false);
        let one_layer = univmon_hydra(8, true);
        assert!(standard.merge(&one_layer).is_err());
    }

    #[test]
    fn standard_update_needs_univmon_cells() {
        let cell = HydraCounter::CountMinSketch(Default::default());
        let hydra = Hydra::with_schema(3, 8, ["g"], cell).unwrap();
        assert!(hydra.with_standard_update().is_err());
    }

    /// UnivMon cells take the one-layer update unless asked otherwise.
    #[test]
    fn univmon_cells_default_to_the_one_layer_update() {
        let cell = HydraCounter::UnivMon(UnivMon::new(16, 3, 256, 4));
        let mut default = Hydra::with_schema(3, 8, ["g"], cell.clone()).unwrap();
        let mut standard = Hydra::with_schema(3, 8, ["g"], cell)
            .unwrap()
            .with_standard_update()
            .unwrap();
        for hydra in [&mut default, &mut standard] {
            hydra.update(&["x"], &DataInput::U64(1), None).unwrap();
        }
        let terminal = |hydra: &Hydra| {
            hydra
                .cells
                .as_slice()
                .iter()
                .any(|cell| matches!(cell, HydraCounter::UnivMon(u) if u.update_mode() == UnivMonUpdateMode::Terminal))
        };
        assert!(terminal(&default));
        assert!(!terminal(&standard));
        assert!(default.merge(&standard).is_err());
    }

    #[test]
    fn top_k_needs_univmon_cells() {
        let cell = HydraCounter::CountMinSketch(Default::default());
        let hydra = Hydra::with_schema(3, 8, ["g"], cell).unwrap();
        assert!(hydra.query_top_k(&[Some("x")], 3).is_err());
    }

    /// The grid hash of every subpopulation the stream writes: `{a}`, `{b}`
    /// and `{a, b}`.
    fn every_written_subkey_hash(hydra: &Hydra) -> Vec<MatrixHash> {
        (0..A_VALUES)
            .flat_map(|a| (0..B_VALUES).map(move |b| (a, b)))
            .flat_map(|(a, b)| {
                let (a, b) = (a.to_string(), b.to_string());
                [
                    [Some(a.clone()), None],
                    [None, Some(b.clone())],
                    [Some(a), Some(b)],
                ]
            })
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(|key| {
                hydra
                    .subkey_hash(&[key[0].as_deref(), key[1].as_deref()])
                    .unwrap()
                    .1
            })
            .collect()
    }

    /// A subpopulation whose cells hold no other subpopulation answers
    /// exactly as the median of standalone UnivMons, one per row, each fed
    /// that subpopulation's own `(Q, m)` pairs keyed for its row, one layer
    /// each: the grid routes every pair to the right cells.
    #[test]
    fn univmon_cells_count_each_subpopulation_s_own_pairs() {
        let records = stream();
        let cell = UnivMon::new(64, 3, 512, 8);
        let mut hydra = Hydra::with_schema(3, 256, SCHEMA, HydraCounter::UnivMon(cell.clone()))
            .expect("valid schema");
        feed(&mut hydra, &records);
        let written = every_written_subkey_hash(&hydra);

        let mut alone = 0;
        for q in subpopulations() {
            let key = key_of(q);
            let query = query_of(&key);
            let (subkey, hash) = hydra.subkey_hash(&query).unwrap();
            let sharers = |row: usize| {
                let col = hydra.cells.col_for_row(&hash, row);
                written
                    .iter()
                    .filter(|other| hydra.cells.col_for_row(*other, row) == col)
                    .count()
            };
            if (0..hydra.rows).any(|row| sharers(row) > 1) {
                continue;
            }
            alone += 1;
            // Row `i`'s cell counts the pair followed by `i` as a `u32`.
            let mut references = vec![cell.clone(); hydra.rows];
            let mut pair = PairKey::new();
            for record in records.iter().filter(|r| contains(q, r)) {
                cell_key_into(&subkey, &DataInput::U64(record.2), &mut pair);
                for (row, reference) in references.iter_mut().enumerate() {
                    let key = [pair.as_slice(), &(row as u32).to_le_bytes()].concat();
                    reference.update_weighted_terminal(&DataInput::Bytes(&key), 1);
                }
            }
            let references: Vec<HydraCounter> =
                references.into_iter().map(HydraCounter::UnivMon).collect();
            for what in [
                HydraQuery::L1Norm,
                HydraQuery::L2Norm,
                HydraQuery::Cardinality,
            ] {
                let mut own: Vec<f64> = references
                    .iter()
                    .map(|reference| reference.query(&what).unwrap())
                    .collect();
                own.sort_by(f64::total_cmp);
                let grid = hydra.query_key(&query, &what).unwrap();
                assert_eq!(grid, own[own.len() / 2], "{q:?} {what}");
            }
        }
        assert!(alone > 0, "no subpopulation has its cells to itself");
    }

    /// The `(Q, m)` key carries the metric value's type, so a top-k answer
    /// returns values as they went in.
    #[test]
    fn top_k_returns_values_of_any_input_type() {
        let cell = HydraCounter::UnivMon(UnivMon::new(16, 3, 256, 4));
        let mut hydra = Hydra::with_schema(2, 4, ["g"], cell).unwrap();
        let values = [
            DataInput::Str("GET /index"),
            DataInput::I64(-3),
            DataInput::F64(2.5),
            DataInput::Bytes(&[0, 1, 2]),
        ];
        for (times, value) in values.iter().enumerate() {
            for _ in 0..=times {
                hydra.update(&["x"], value, None).unwrap();
            }
        }
        let found = hydra.query_top_k(&[Some("x")], 10).unwrap();
        let expected: Vec<(OwnedDataInput, f64)> = values
            .iter()
            .enumerate()
            .rev()
            .map(|(times, value)| (value.to_owned_input(), (times + 1) as f64))
            .collect();
        assert_eq!(found, expected);
    }

    /// Both layouts survive the wire: a decoded Hydra keeps updating the way
    /// its source did and still merges with it. An empty grid decodes to the
    /// default, one-layer layout.
    #[test]
    fn update_layouts_round_trip_the_wire() {
        let records = stream();
        for one_layer in [true, false] {
            let mut hydra = univmon_hydra(16, one_layer);
            // An empty grid keeps its layout across the wire: it merges
            // with a grid of its own layout and refuses the other.
            let empty = Hydra::from_asapv1(&hydra.to_asapv1().unwrap()).unwrap();
            assert!(
                empty.clone().merge(&univmon_hydra(16, one_layer)).is_ok(),
                "one_layer={one_layer}"
            );
            assert!(
                empty.clone().merge(&univmon_hydra(16, !one_layer)).is_err(),
                "one_layer={one_layer}"
            );
            feed(&mut hydra, &records[..500]);
            let mut decoded = Hydra::from_asapv1(&hydra.to_asapv1().unwrap()).unwrap();
            feed(&mut decoded, &records[500..1000]);
            decoded.merge(&hydra).expect("same layout");
        }
    }

    /// The layout is chosen on an empty grid: once a cell holds data, the
    /// cells' layout is fixed, and switching would panic on the next update.
    #[test]
    fn standard_update_refuses_a_grid_holding_data() {
        let mut hydra = univmon_hydra(8, true);
        hydra.update(&["0", "1"], &DataInput::U64(1), None).unwrap();
        assert!(hydra.with_standard_update().is_err());
    }

    /// The heap G-sums (`query_key_from_heaps`) read only the subpopulation's
    /// own heap keys, so colliding subpopulations add nothing, but keys the
    /// heaps evicted are lost: no guarantee, and they can under-count. This
    /// reports their error against exact on the fixed-seed stream with
    /// `w = 64` (cells shared by several subpopulations) and holds them to
    /// the band observed there.
    fn check_heap_g_sums(one_layer: bool) {
        let records = stream();
        let mut hydra = univmon_hydra(64, one_layer);
        feed(&mut hydra, &records);
        let mut worst = [0.0f64; 4];
        for q in subpopulations() {
            let exact = exact_frequencies(&records, q);
            let key = key_of(q);
            let query =
                |what: HydraQuery| hydra.query_key_from_heaps(&query_of(&key), &what).unwrap();
            let l1 = g_sum(&exact, |f| f);
            let truth = [
                l1,
                g_sum(&exact, |f| f * f).sqrt(),
                g_sum(&exact, |_| 1.0),
                l1.log2() - g_sum(&exact, |f| f * f.log2()) / l1,
            ];
            let estimates = [
                query(HydraQuery::L1Norm),
                query(HydraQuery::L2Norm),
                query(HydraQuery::Cardinality),
                query(HydraQuery::Entropy),
            ];
            for i in 0..4 {
                let error = (estimates[i] - truth[i]) / truth[i];
                worst[i] = if error.abs() > worst[i].abs() {
                    error
                } else {
                    worst[i]
                };
            }
        }
        println!(
            "heap G-sums, one_layer={one_layer}: worst relative error L1 {:+.3}, L2 {:+.3}, distinct {:+.3}, entropy {:+.3}",
            worst[0], worst[1], worst[2], worst[3]
        );
        let band = HEAP_G_SUM_BAND;
        for (name, error) in ["L1", "L2", "distinct", "entropy"].iter().zip(worst) {
            assert!(error.abs() <= band, "{name}: worst relative error {error}");
        }
    }

    /// Just above the widest relative error the heap G-sums showed on this
    /// stream, every one an under-count: standard update L1 −0.047, L2
    /// −0.010, distinct −0.208, entropy −0.060; one-layer update L1 −0.372,
    /// L2 −0.139, distinct −0.167, entropy −0.155.
    const HEAP_G_SUM_BAND: f64 = 0.4;

    #[test]
    fn heap_g_sums_per_subpopulation_against_exact() {
        check_heap_g_sums(false);
    }

    #[test]
    fn heap_g_sums_per_subpopulation_against_exact_with_one_layer_update() {
        check_heap_g_sums(true);
    }

    /// Unlike the cell G-sums, the heap G-sums of two subpopulations sharing
    /// every cell (`w = 1`) are each subpopulation's own.
    #[test]
    fn heap_g_sums_ignore_colliding_subpopulations() {
        let cell = HydraCounter::UnivMon(UnivMon::new(16, 3, 512, 4));
        let mut hydra = Hydra::with_schema(3, 1, ["g"], cell).unwrap();
        for m in 0..4u64 {
            for _ in 0..10 {
                hydra.update(&["x"], &DataInput::U64(m), None).unwrap();
            }
        }
        for m in 0..6u64 {
            hydra
                .update(&["y"], &DataInput::U64(100 + m), Some(5))
                .unwrap();
        }
        let heap =
            |g: &str, what: HydraQuery| hydra.query_key_from_heaps(&[Some(g)], &what).unwrap();
        let cell = |g: &str, what: HydraQuery| hydra.query_key(&[Some(g)], &what).unwrap();
        assert_eq!(heap("x", HydraQuery::L1Norm), 40.0);
        assert_eq!(heap("y", HydraQuery::L1Norm), 30.0);
        assert_eq!(heap("x", HydraQuery::Cardinality), 4.0);
        assert_eq!(heap("y", HydraQuery::Cardinality), 6.0);
        assert_eq!(cell("x", HydraQuery::L1Norm), 70.0, "the cell holds both");
        assert!((heap("x", HydraQuery::Entropy) - 2.0).abs() < 1e-9);
        assert!(
            hydra
                .query_key_from_heaps(&[Some("x")], &HydraQuery::Quantile(0.5))
                .is_err()
        );
    }

    fn count_matrix_cells() -> [(&'static str, HydraCounter); 2] {
        [
            (
                "Count-Min",
                HydraCounter::CountMinSketch(
                    CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 512),
                ),
            ),
            (
                "Count Sketch",
                HydraCounter::CountSketch(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(
                    3, 512,
                )),
            ),
        ]
    }

    /// With one column every subpopulation shares every cell. Count-Min and
    /// Count Sketch cells keyed by `(Q, m)` still count `m` inside its own
    /// subpopulation only; keyed by `m` alone, `{g = x}` would read
    /// `{g = y}`'s 100 records of item 2.
    #[test]
    fn count_matrix_cells_keep_colliding_subpopulations_apart() {
        for (name, cell) in count_matrix_cells() {
            let mut hydra = Hydra::with_schema(3, 1, ["g"], cell).unwrap();
            let mut add = |g: &str, m: u64, times: usize| {
                for _ in 0..times {
                    hydra.update(&[g], &DataInput::U64(m), None).unwrap();
                }
            };
            add("x", 1, 100);
            add("y", 2, 100);
            add("x", 3, 5);
            add("y", 3, 7);
            let freq = |g: &str, m: u64| {
                hydra
                    .query_frequency(&[Some(g)], &DataInput::U64(m))
                    .unwrap()
            };
            assert_eq!(freq("x", 2), 0.0, "{name}: item 2 never occurs in x");
            assert_eq!(freq("y", 1), 0.0, "{name}: item 1 never occurs in y");
            assert_eq!(freq("x", 1), 100.0, "{name}");
            assert_eq!(freq("x", 3), 5.0, "{name}");
            assert_eq!(freq("y", 3), 7.0, "{name}");
        }
    }

    /// A light pair that collides with a heavy pair in one row's cell must
    /// not collide in the other rows too, or the median over rows cannot
    /// remove it. With one-row, 16-column cells a light item lands on the
    /// heavy one's column with probability 1/16 per row; one Hydra row
    /// reads it inflated that often, three rows only when two of them
    /// collide, about 3/256. Hashed alike in every row, three rows would
    /// read exactly as often inflated as one.
    #[test]
    fn count_matrix_rows_do_not_repeat_a_pair_collision() {
        let cells = [
            (
                "Count-Min",
                HydraCounter::CountMinSketch(
                    CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(1, 16),
                ),
            ),
            (
                "Count Sketch",
                HydraCounter::CountSketch(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(
                    1, 16,
                )),
            ),
        ];
        for (name, cell) in cells {
            let inflated = |rows: usize| {
                (1..=600u64)
                    .filter(|&m| {
                        let mut hydra = Hydra::with_schema(rows, 1, ["g"], cell.clone()).unwrap();
                        hydra.update(&["x"], &DataInput::U64(0), Some(100)).unwrap();
                        hydra.update(&["x"], &DataInput::U64(m), None).unwrap();
                        hydra
                            .query_frequency(&[Some("x")], &DataInput::U64(m))
                            .unwrap()
                            != 1.0
                    })
                    .count()
            };
            let (one, three) = (inflated(1), inflated(3));
            assert!(one > 0, "{name}: no light item collided with the heavy one");
            assert!(
                3 * three < one,
                "{name}: {three}/600 inflated over 3 rows, {one}/600 over 1 row"
            );
        }
    }

    /// The fast path, which cuts each row's word straight from the pair's
    /// 128-bit hash, gives every row the same hash as the general bit-stream
    /// path, for Count-Min and Count Sketch cells, power-of-two and other
    /// widths.
    #[test]
    fn pair_hash_split_fast_path_matches_the_bit_stream() {
        let cases = [
            (
                HydraCounter::CountMinSketch(
                    CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 1024),
                ),
                4,
            ),
            (
                HydraCounter::CountSketch(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(
                    3, 1024,
                )),
                3,
            ),
            (
                HydraCounter::CountMinSketch(
                    CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(2, 100),
                ),
                7,
            ),
            (
                HydraCounter::CountSketch(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(
                    4, 64,
                )),
                4,
            ),
        ];
        for (cell, rows) in cases {
            let split = PairHashSplit::new(&cell).expect("matrix cell");
            assert!(split.fits_one_word(rows), "{cell} over {rows} rows");
            for m in 0..50u64 {
                let mut pair = PairKey::new();
                cell_key_into(b"g:x", &DataInput::U64(m), &mut pair);
                let mut general = Vec::new();
                split.row_hashes(&pair, rows, &mut general);
                let word = hash128_seeded(PAIR_HASH_SEED_INDEX, &DataInput::Bytes(&pair));
                for (row, hash) in general.iter().enumerate() {
                    assert_eq!(
                        format!("{:?}", split.row_hash(word, row)),
                        format!("{hash:?}"),
                        "{cell}, row {row}, item {m}"
                    );
                }
            }
        }
    }

    /// Cells read through 128 bits (8 × 1024: 80 column bits, and 8 sign
    /// bits for a Count Sketch) take the fast path too, packed in the
    /// 128-bit layout, and it matches the general bit stream.
    #[test]
    fn pair_hash_split_fast_path_matches_the_bit_stream_in_128_bits() {
        for cell in [
            HydraCounter::CountMinSketch(
                CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(8, 1024),
            ),
            HydraCounter::CountSketch(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(
                8, 1024,
            )),
        ] {
            let split = PairHashSplit::new(&cell).expect("matrix cell");
            assert!(split.fits_one_word(1), "{cell}: one row of 80 or 88 bits");
            for m in 0..50u64 {
                let mut pair = PairKey::new();
                cell_key_into(b"g:x", &DataInput::U64(m), &mut pair);
                let mut general = Vec::new();
                split.row_hashes(&pair, 1, &mut general);
                let fast = split.row_hash(
                    hash128_seeded(PAIR_HASH_SEED_INDEX, &DataInput::Bytes(&pair)),
                    0,
                );
                assert!(matches!(fast, MatrixHash::Packed128(_)), "{cell}");
                assert_eq!(
                    format!("{fast:?}"),
                    format!("{:?}", general[0]),
                    "{cell}, item {m}"
                );
            }
        }
    }

    /// The split is worked out once, when the grid is built or decoded,
    /// not on every update.
    #[test]
    fn pair_hash_split_is_cached_on_the_grid() {
        for cell in count_matrix_cells().map(|(_, cell)| cell) {
            let hydra = Hydra::with_schema(3, 8, ["g"], cell.clone()).unwrap();
            assert_eq!(hydra.pair_split, PairHashSplit::new(&cell));
            let decoded = Hydra::from_asapv1(&hydra.to_asapv1().unwrap()).unwrap();
            assert_eq!(decoded.pair_split, PairHashSplit::new(&cell));
        }
        let univmon = Hydra::with_schema(
            3,
            8,
            ["g"],
            HydraCounter::UnivMon(UnivMon::new(4, 1, 16, 2)),
        )
        .unwrap();
        assert_eq!(univmon.pair_split, None);
    }

    /// Count-Min cells never read a sign bit, so their rows take only column
    /// bits: 30 per row for 3 × 1024 cells, so 4 rows fit one 128-bit hash,
    /// where Count Sketch rows take 33 bits and only 3 fit.
    #[test]
    fn count_min_rows_take_no_sign_bits() {
        let cm = HydraCounter::CountMinSketch(
            CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 1024),
        );
        let cs = HydraCounter::CountSketch(
            CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 1024),
        );
        let (cm, cs) = (
            PairHashSplit::new(&cm).unwrap(),
            PairHashSplit::new(&cs).unwrap(),
        );
        assert_eq!((cm.bits_per_row(), cs.bits_per_row()), (30, 33));
        assert!(cm.fits_one_word(4) && !cs.fits_one_word(4) && cs.fits_one_word(3));
        let word = hash128_seeded(PAIR_HASH_SEED_INDEX, &DataInput::Bytes(b"pair"));
        for row in 0..4 {
            let MatrixHash::Packed64(packed) = cm.row_hash(word, row) else {
                panic!("3 x 1024 cells pack into 64 bits");
            };
            assert_eq!(
                u128::from(packed),
                (word >> (30 * row)) & ((1 << 30) - 1),
                "row {row}"
            );
        }
        assert!(PairHashSplit::new(&HydraCounter::UnivMon(UnivMon::new(4, 1, 16, 2))).is_none());
    }

    /// Grids whose rows need more than the one 128-bit hash (6 rows of
    /// 3 × 1024 cells: 198 bits) or whose cells read one hash per row
    /// (12 × 1024 cells) take the general substring path, and still count
    /// each pair exactly when nothing collides.
    #[test]
    fn count_matrix_cells_past_one_hash_word() {
        for (rows, cell) in [
            (
                6,
                CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 1024),
            ),
            (
                3,
                CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(12, 1024),
            ),
        ] {
            let mut hydra =
                Hydra::with_schema(rows, 1, ["g"], HydraCounter::CountMinSketch(cell)).unwrap();
            for m in 0..5u64 {
                hydra
                    .update(&["x"], &DataInput::U64(m), Some(m as i32 + 1))
                    .unwrap();
            }
            for m in 0..5u64 {
                let estimate = hydra
                    .query_frequency(&[Some("x")], &DataInput::U64(m))
                    .unwrap();
                assert_eq!(estimate, (m + 1) as f64, "{rows} rows, item {m}");
            }
            let split = PairHashSplit::new(&hydra.prototype).unwrap();
            let mut hashes = Vec::new();
            split.row_hashes(b"pair", rows, &mut hashes);
            let distinct: std::collections::HashSet<_> =
                hashes.iter().map(|h| format!("{h:?}")).collect();
            assert_eq!(
                distinct.len(),
                rows,
                "{split:?}: every Hydra row its own hash"
            );
        }
    }

    /// A subpopulation whose cells hold no other subpopulation answers item
    /// frequencies exactly as the median of standalone counters, one per
    /// row, each fed its own `(Q, m)` pairs through that row's substrings
    /// of the pair's hash.
    #[test]
    fn count_matrix_cells_count_each_subpopulation_s_own_pairs() {
        let records = stream();
        for (name, cell) in count_matrix_cells() {
            let mut hydra = Hydra::with_schema(3, 256, SCHEMA, cell.clone()).unwrap();
            feed(&mut hydra, &records);
            let written = every_written_subkey_hash(&hydra);
            let mut alone = 0;
            for q in subpopulations() {
                let key = key_of(q);
                let query = query_of(&key);
                let (subkey, hash) = hydra.subkey_hash(&query).unwrap();
                let shared = (0..hydra.rows).any(|row| {
                    let col = hydra.cells.col_for_row(&hash, row);
                    written
                        .iter()
                        .filter(|other| hydra.cells.col_for_row(*other, row) == col)
                        .count()
                        > 1
                });
                if shared {
                    continue;
                }
                alone += 1;
                // Row `i`'s cell reads the `i`-th substrings of the pair's hash.
                let split = PairHashSplit::new(&hydra.prototype).unwrap();
                let mut references = vec![cell.clone(); hydra.rows];
                let (mut pair, mut row_hashes) = (PairKey::new(), Vec::new());
                for record in records.iter().filter(|r| contains(q, r)) {
                    let value = DataInput::U64(record.2);
                    cell_key_into(&subkey, &value, &mut pair);
                    split.row_hashes(&pair, hydra.rows, &mut row_hashes);
                    for (reference, row_hash) in references.iter_mut().zip(&row_hashes) {
                        reference.update_with_hash(&value, row_hash, None);
                    }
                }
                for m in [5000 + q.0, 0, 1, 7] {
                    cell_key_into(&subkey, &DataInput::U64(m), &mut pair);
                    split.row_hashes(&pair, hydra.rows, &mut row_hashes);
                    let mut own: Vec<f64> = references
                        .iter()
                        .zip(&row_hashes)
                        .map(|(reference, row_hash)| match reference {
                            HydraCounter::CountMinSketch(c) => {
                                f64::from(c.estimate_with_hash(row_hash))
                            }
                            HydraCounter::CountSketch(c) => c.estimate_with_hash(row_hash),
                            _ => unreachable!("matrix cells"),
                        })
                        .collect();
                    own.sort_by(f64::total_cmp);
                    let grid = hydra.query_frequency(&query, &DataInput::U64(m)).unwrap();
                    assert_eq!(grid, own[own.len() / 2], "{name} {q:?} item {m} (3 rows)");
                }
            }
            assert!(
                alone > 0,
                "{name}: no subpopulation has its cells to itself"
            );
        }
    }

    /// Item frequency per subpopulation on the Zipf stream with `w = 64`
    /// (cells shared): Count-Min never under-counts, and both stay within
    /// `ε·N_S` of the truth, `N_S` the post-fan-out mass.
    #[test]
    fn count_matrix_item_frequency_per_subpopulation() {
        let records = stream();
        let stream_mass = 3.0 * records.len() as f64;
        for (name, cell) in count_matrix_cells() {
            let mut hydra = Hydra::with_schema(3, 64, SCHEMA, cell).unwrap();
            feed(&mut hydra, &records);
            for q in subpopulations() {
                let exact = exact_frequencies(&records, q);
                let key = key_of(q);
                for m in [5000 + q.0, 6000 + 4 * q.0, 0, 1, 2, 50, 299] {
                    let f = *exact.get(&m).unwrap_or(&0) as f64;
                    let estimate = hydra
                        .query_frequency(&query_of(&key), &DataInput::U64(m))
                        .unwrap();
                    if name == "Count-Min" {
                        assert!(estimate >= f, "{name} {q:?} item {m}: {estimate} < {f}");
                    }
                    assert!(
                        (estimate - f).abs() <= EPS * stream_mass,
                        "{name} {q:?} item {m}: {estimate} vs {f}"
                    );
                }
            }
        }
    }
}
