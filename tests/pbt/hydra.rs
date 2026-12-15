//! Property tests for Hydra: a multi-dimensional subpopulation sketch.
//!
//! Manousis et al., VLDB 2022.
//!
//! A record supplies one value per key column and fans out into the `2^D - 1`
//! non-empty subpopulations it belongs to; each subpopulation is hashed to one
//! column per row and a query takes the median of the row estimates.
//!
//! The oracle rebuilds that map from two things the sketch does not own: the
//! documented subkey encoding (`label ":" value` joined by `";"`, separators
//! escaped) and the public matrix hash at `HYDRA_SEED_INDEX`. The counts it predicts
//! are a grouping of the generated stream, not a reading of the grid.
//!
//! Every record carries the same payload value. A cell counts one
//! `(subpopulation, payload)` pair per subpopulation it holds, hashed for its
//! row as `docs/api/api_hydra.md` documents, so the cell's total (its Count-Min row
//! sum) is the exact mass it received, and its estimate of one pair is at
//! least that pair's mass and at most the total. That turns the write laws
//! into equalities.
//!
//! Two laws pin the algorithm between them: the grid holds exactly the writes
//! the encoding places, and a query answers a median of the cells its own
//! subkey names. Everything else about a subpopulation answer — that it never
//! falls below the records it counts, that a generalization never reads below
//! its specialization — follows from those two.

use asap_sketchlib::common::input::HydraCounter;
use asap_sketchlib::{
    CountMinSketch, DataInput, FastPath, HYDRA_SEED_INDEX, Hydra, MatrixFastHash, MatrixHash,
    MatrixHashLayout, Vector2D, hash_for_matrix_seeded, hash_layout_for_matrix, hash128_seeded,
};
use proptest::prelude::*;

/// The value every record carries.
const PAYLOAD: &str = "pkt";

/// A value no record carries.
const ABSENT: &str = "zzz";

/// Column labels, carrying the structural characters the encoding escapes.
const LABELS: [&str; 4] = ["src", "d;t", "a:b", "e\\f"];

/// One value domain shared by every column, so a value appears under several
/// labels and records nest inside each other's subpopulations. Four values
/// over up to four columns also guarantees repeats within a short stream.
const DOMAIN: [&str; 4] = ["x", "x;y", "", "p:q"];

fn payload() -> DataInput<'static> {
    DataInput::Str(PAYLOAD)
}

/// A per-cell counter small enough that a whole grid of them is cheap: the
/// default Count-Min is ~49 KB per cell.
fn counter() -> HydraCounter {
    HydraCounter::CountMinSketch(CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(
        2, 64,
    ))
}

fn escaped(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if matches!(ch, '\\' | ':' | ';') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// The canonical subkey of `{ labels[i] = values[i] : bit i of mask is set }`,
/// in declaration order.
fn subkey(labels: &[String], values: &[&str], mask: u32) -> String {
    (0..labels.len())
        .filter(|col| (mask >> col) & 1 == 1)
        .map(|col| format!("{}:{}", escaped(&labels[col]), escaped(values[col])))
        .collect::<Vec<_>>()
        .join(";")
}

/// The column a subkey occupies on each row.
fn columns(rows: usize, cols: usize, key: &str) -> Vec<usize> {
    let hashed = hash_for_matrix_seeded(HYDRA_SEED_INDEX, rows, cols, &DataInput::Str(key));
    (0..rows).map(|r| hashed.col_for_row(r, cols)).collect()
}

/// Writes every record makes, per cell, each weighted by the count its update
/// carried.
fn cell_mass<'a, I>(rows: usize, cols: usize, labels: &[String], records: I) -> Vec<Vec<i64>>
where
    I: IntoIterator<Item = (&'a [String], i64)>,
{
    let mut counts = vec![vec![0i64; cols]; rows];
    for (record, weight) in records {
        let values = borrow(record);
        for mask in 1u32..(1 << labels.len()) {
            for (row, col) in columns(rows, cols, &subkey(labels, &values, mask))
                .into_iter()
                .enumerate()
            {
                counts[row][col] += weight;
            }
        }
    }
    counts
}

/// Writes every record makes, per cell, one per update.
fn cell_counts(
    rows: usize,
    cols: usize,
    labels: &[String],
    records: &[Vec<String>],
) -> Vec<Vec<i64>> {
    cell_mass(
        rows,
        cols,
        labels,
        records.iter().map(|r| (r.as_slice(), 1)),
    )
}

fn borrow(record: &[String]) -> Vec<&str> {
    record.iter().map(String::as_str).collect()
}

/// One cell's exact write count, read through the Count-Min it holds.
fn cell(hydra: &Hydra, row: usize, col: usize) -> i64 {
    hydra
        .cells
        .get(row, col)
        .expect("a cell inside the declared grid")
        .total_mass()
        .expect("Count-Min has a total") as i64
}

/// The `(Q, m)` key cells count for the payload of the subpopulation
/// `subkey`: the subkey's length as a little-endian `u32`, the subkey, the
/// `Str` tag `14` and the payload's bytes.
fn pair_key(subkey: &str) -> Vec<u8> {
    let mut key = (subkey.len() as u32).to_le_bytes().to_vec();
    key.extend_from_slice(subkey.as_bytes());
    key.push(14);
    key.extend_from_slice(PAYLOAD.as_bytes());
    key
}

/// Hydra row `row`'s hash of the payload pair of `subkey`, as
/// `docs/api/api_hydra.md` documents: one 128-bit hash of the pair cut into
/// one substring per Hydra row from the low bits up, each the cell's column
/// bits (`⌈log2 cols⌉` per cell row) then its sign bits (one per cell row).
/// The oracle's Count-Min (2 × 64) packs into 64 bits: columns from the
/// low end, cell row `j`'s sign at bit `63 − j`.
fn row_hash(subkey: &str, row: usize) -> MatrixHash {
    let (cell_rows, col_bits) = (2usize, 6usize);
    assert_eq!(
        hash_layout_for_matrix(cell_rows, 64),
        MatrixHashLayout::Packed64
    );
    let per_row = cell_rows * (col_bits + 1);
    assert!((row + 1) * per_row <= 128);
    let substring = hash128_seeded(0, &DataInput::Bytes(&pair_key(subkey))) >> (row * per_row);
    let mut packed = 0u64;
    for cell_row in 0..cell_rows {
        let col = (substring >> (col_bits * cell_row)) & ((1 << col_bits) - 1);
        let sign = (substring >> (col_bits * cell_rows + cell_row)) & 1;
        packed |= (col as u64) << (col_bits * cell_row) | (sign as u64) << (63 - cell_row);
    }
    MatrixHash::Packed64(packed)
}

/// One cell's estimate of the payload pair of the subpopulation `subkey`.
fn cell_pair(hydra: &Hydra, row: usize, col: usize, subkey: &str) -> i64 {
    let HydraCounter::CountMinSketch(cell) = hydra
        .cells
        .get(row, col)
        .expect("a cell inside the declared grid")
    else {
        panic!("Count-Min cells");
    };
    i64::from(cell.estimate_with_hash(&row_hash(subkey, row)))
}

/// Asks for `{ labels[i] = values[i] : bit i of mask is set }`.
fn ask(hydra: &Hydra, values: &[&str], mask: u32) -> f64 {
    let key: Vec<Option<&str>> = (0..values.len())
        .map(|col| ((mask >> col) & 1 == 1).then_some(values[col]))
        .collect();
    hydra
        .query_frequency(&key, &payload())
        .expect("well-formed query")
}

fn filled(rows: usize, cols: usize, labels: &[String], records: &[Vec<String>]) -> Hydra {
    let mut hydra =
        Hydra::with_schema(rows, cols, labels.to_vec(), counter()).expect("valid schema");
    for record in records {
        hydra
            .update(&borrow(record), &payload(), None)
            .expect("schema arity");
    }
    hydra
}

/// Streams the records, each update carrying its own repeat count.
fn filled_weighted(
    rows: usize,
    cols: usize,
    labels: &[String],
    records: &[(Vec<String>, i32)],
) -> Hydra {
    let mut hydra =
        Hydra::with_schema(rows, cols, labels.to_vec(), counter()).expect("valid schema");
    for (record, count) in records {
        hydra
            .update(&borrow(record), &payload(), Some(*count))
            .expect("schema arity");
    }
    hydra
}

/// The subpopulations a query is asked for: every subset of every record's own
/// equalities, and every single-column equality over the shared domain — the
/// same value under each label in turn, plus one value no record carries.
fn probes(records: &[Vec<String>], arity: usize) -> Vec<(Vec<String>, u32)> {
    let mut probes = Vec::new();
    for record in records {
        for mask in 1u32..(1 << arity) {
            probes.push((record.clone(), mask));
        }
    }
    for col in 0..arity {
        for value in DOMAIN.iter().chain([&ABSENT]) {
            let mut values = vec![String::new(); arity];
            values[col] = (*value).to_string();
            probes.push((values, 1u32 << col));
        }
    }
    probes
}

/// A stream of records over `arity` key columns, drawn from the shared domain.
fn stream(arity: usize, max: usize) -> impl Strategy<Value = Vec<Vec<String>>> {
    prop::collection::vec(
        prop::collection::vec(
            prop::sample::select(DOMAIN.as_slice()).prop_map(|s| s.to_string()),
            arity,
        ),
        1..max,
    )
}

/// Two to four key columns and a stream over one shared value domain.
fn schema_and_records(max: usize) -> impl Strategy<Value = (Vec<String>, Vec<Vec<String>>)> {
    (2usize..=LABELS.len()).prop_flat_map(move |arity| {
        let labels: Vec<String> = LABELS[..arity].iter().map(|s| (*s).to_string()).collect();
        (Just(labels), stream(arity, max))
    })
}

/// A stream of records, each carrying the repeat count its update is given.
/// Counts stay positive so the per-cell Count-Min reading stays exact.
type WeightedRecords = Vec<(Vec<String>, i32)>;

fn schema_and_weighted_records(
    max: usize,
) -> impl Strategy<Value = (Vec<String>, WeightedRecords)> {
    (2usize..=LABELS.len()).prop_flat_map(move |arity| {
        let labels: Vec<String> = LABELS[..arity].iter().map(|s| (*s).to_string()).collect();
        let records = prop::collection::vec(
            (
                prop::collection::vec(
                    prop::sample::select(DOMAIN.as_slice()).prop_map(|s| s.to_string()),
                    arity,
                ),
                1i32..7,
            ),
            1..max,
        );
        (Just(labels), records)
    })
}

/// Two streams over one schema, so a merge and a single pass see the same key
/// columns.
type SchemaAndStreams = (Vec<String>, Vec<Vec<String>>, Vec<Vec<String>>);

fn schema_and_two_streams(max: usize) -> impl Strategy<Value = SchemaAndStreams> {
    (2usize..=LABELS.len()).prop_flat_map(move |arity| {
        let labels: Vec<String> = LABELS[..arity].iter().map(|s| (*s).to_string()).collect();
        (Just(labels), stream(arity, max), stream(arity, max))
    })
}

/// Column counts on both sides of the collision regime: a handful of columns
/// forces subkeys to share cells, a few hundred usually keeps them apart.
fn grid_cols() -> impl Strategy<Value = usize> {
    prop_oneof![
        Just(1usize),
        Just(2),
        Just(3),
        Just(8),
        Just(64),
        Just(251),
        Just(256),
    ]
}

proptest! {
    // ===== Each subpopulation lands in the cell its labelled subkey names =====
    //
    // The whole write side at once: each record fans out into the `2^D - 1`
    // non-empty subsets of its equalities, each subset is hashed under its own
    // column labels, and nothing else reaches the grid. A row's total is
    // `N * (2^D - 1)`, the mass the accuracy note's collision term is drawn
    // from, and it is the sum of this law's own cells.

    #[test]
    fn hydra_writes_each_subpopulation_into_the_cell_its_labelled_subkey_names(
        rows in 1usize..6,
        cols in grid_cols(),
        (labels, records) in schema_and_records(10),
    ) {
        let hydra = filled(rows, cols, &labels, &records);
        let oracle = cell_counts(rows, cols, &labels, &records);

        for (r, row) in oracle.iter().enumerate() {
            for (c, want) in row.iter().enumerate() {
                prop_assert_eq!(
                    cell(&hydra, r, c), *want,
                    "cell ({}, {}) of a {}x{} grid over {:?}", r, c, rows, cols, labels
                );
            }
        }
    }

    // ===== An update's count is the weight it adds, not a write of one =======
    //
    // The law above streams every record once, so it holds equally for an
    // implementation that discards `count` and writes one per update. Counts
    // are positive and the cell reading stays exact, so this is the same
    // equality over a weighted stream.

    #[test]
    fn hydra_adds_the_count_each_update_carries(
        rows in 1usize..6,
        cols in grid_cols(),
        (labels, records) in schema_and_weighted_records(8),
    ) {
        let hydra = filled_weighted(rows, cols, &labels, &records);
        let oracle = cell_mass(
            rows, cols, &labels,
            records.iter().map(|(record, count)| (record.as_slice(), i64::from(*count))),
        );

        for (r, row) in oracle.iter().enumerate() {
            for (c, want) in row.iter().enumerate() {
                prop_assert_eq!(
                    cell(&hydra, r, c), *want,
                    "cell ({}, {}) of a {}x{} grid over {:?}", r, c, rows, cols, labels
                );
            }
        }
    }

    // ===== An answer is a median of the cells the query's own subkey names ====
    //
    // The read side at once: which cells a subpopulation is read from, and how
    // the row estimates are reduced. A median is asserted as an order
    // statistic — at least half the rows at or above the answer and at least
    // half at or below — which is what "median" fixes; the tie rule for an even
    // row count is not part of the contract. Taking the minimum or the maximum
    // of the rows instead satisfies every bound a subpopulation answer obeys,
    // so nothing but this catches it.

    #[test]
    fn hydra_answers_a_median_of_the_cells_its_labelled_subkey_names(
        rows in 1usize..6,
        cols in grid_cols(),
        (labels, records) in schema_and_records(8),
    ) {
        let hydra = filled(rows, cols, &labels, &records);

        for (values, mask) in probes(&records, labels.len()) {
            let values = borrow(&values);
            let subkey = subkey(&labels, &values, mask);
            let cols_of = columns(rows, cols, &subkey);
            let row_estimates: Vec<i64> = cols_of
                .iter()
                .enumerate()
                .map(|(r, c)| cell_pair(&hydra, r, *c, &subkey))
                .collect();

            let seen = ask(&hydra, &values, mask);
            let at_or_below = row_estimates.iter().filter(|e| **e as f64 <= seen).count();
            let at_or_above = row_estimates.iter().filter(|e| **e as f64 >= seen).count();
            prop_assert!(
                2 * at_or_below >= rows && 2 * at_or_above >= rows,
                "mask {:#b} over {:?} read {}, no median of its row estimates {:?}",
                mask, values, seen, row_estimates
            );
        }
    }

    // ===== Merging two grids is streaming their concatenation =====
    //
    // Cell by cell, not query by query: a query reads a median over rows, so a
    // row left unmerged can still be outvoted.

    #[test]
    fn hydra_merge_matches_streaming_the_concatenation(
        rows in 1usize..6,
        cols in grid_cols(),
        (labels, left, right) in schema_and_two_streams(6),
    ) {
        let mut merged = filled(rows, cols, &labels, &left);
        merged
            .merge(&filled(rows, cols, &labels, &right))
            .expect("one schema and one geometry");

        let concatenated: Vec<Vec<String>> = left.iter().chain(&right).cloned().collect();
        let streamed = filled(rows, cols, &labels, &concatenated);

        for r in 0..rows {
            for c in 0..cols {
                prop_assert_eq!(
                    cell(&merged, r, c), cell(&streamed, r, c),
                    "cell ({}, {}) of a {}x{} grid over {:?}", r, c, rows, cols, labels
                );
            }
        }
    }

    // ===== Wire =====
    //
    // A grid of counters cut to size costs no more to build than any other
    // sketch here; the default per-cell Count-Min is what is expensive.

    #[test]
    fn hydra_round_trips_through_its_asapv1_envelope(
        rows in 1usize..6,
        cols in grid_cols(),
        (labels, records) in schema_and_records(8),
    ) {
        let hydra = filled(rows, cols, &labels, &records);
        let arity = labels.len();

        let mut probes: Vec<Vec<Option<String>>> = Vec::new();
        for record in &records {
            for mask in 1u32..(1 << arity) {
                probes.push(
                    (0..arity)
                        .map(|col| ((mask >> col) & 1 == 1).then(|| record[col].clone()))
                        .collect(),
                );
            }
        }
        probes.push((0..arity).map(|col| (col == 0).then(|| ABSENT.to_string())).collect());

        round_trip!(
            Hydra,
            hydra,
            |h: &Hydra| probes
                .iter()
                .map(|probe| {
                    let key: Vec<Option<&str>> = probe.iter().map(Option::as_deref).collect();
                    h.query_frequency(&key, &payload()).expect("well-formed query")
                })
                .collect::<Vec<f64>>(),
            |h: &Hydra| h.schema().to_vec(),
        );
    }
}
