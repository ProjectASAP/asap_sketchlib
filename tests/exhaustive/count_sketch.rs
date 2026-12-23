//! Charikar, Chen and Farach-Colton, ICALP '02, section 4: a row's estimate
//! has expectation the true count, and variance the other keys' `sum f^2 / w`
//! (Lemmas 1 and 2, exact here since signs and columns are uniform).
//!
//! The median over rows is unbiased by symmetry: flipping every other key's
//! sign negates each row's error, so it negates the median's. Its variance is
//! that of the median of independent rows drawn from the paper's model.

use crate::support::{TableHasher, each_hash, each_tuple, packed_rows, signed_columns};
use asap_sketchlib::{CountSketch, DataInput, FastPath, RegularPath, Vector2D};

const COUNTS: [i64; 3] = [3, 2, 1];

/// The error of one row's estimate of `key`, under every column and sign of the
/// other two: each adds its signed count if it shares the key's cell.
fn row_errors(cols: usize, key: usize) -> Vec<i64> {
    let others: Vec<i64> = (0..3).filter(|&k| k != key).map(|k| COUNTS[k]).collect();
    let mut errors = Vec::new();
    each_tuple(2 * cols, 2, |places| {
        let joined = places.iter().zip(&others).filter(|(p, _)| **p < 2);
        errors.push(joined.map(|(p, f)| if *p == 0 { *f } else { -f }).sum());
    });
    errors
}

/// Twice the median: an even count averages its middle two.
fn twice_median(mut rows: Vec<i64>) -> i64 {
    rows.sort_unstable();
    rows[(rows.len() - 1) / 2] + rows[rows.len() / 2]
}

macro_rules! unbiased_law {
    ($name:ident, $path:ty, $rows_hashed:expr, $words:expr) => {
        /// The estimate averages to the truth over every hash, with one row's
        /// variance `sum f^2 / w` and the median's that of independent rows.
        #[test]
        fn $name() {
            type Sketch = CountSketch<Vector2D<i64>, $path, TableHasher>;
            for (rows, cols) in [(1, 2), (1, 4), (2, 2), (2, 4), (3, 2)] {
                // Sums of the error and of its square, in halves: an even row
                // count averages two integers.
                let mut errors = [(0i64, 0i64); 3];
                let hashes = each_hash($rows_hashed(rows), 3, &$words(rows, cols), || {
                    let mut sketch = Sketch::with_dimensions(rows, cols);
                    for (key, &count) in COUNTS.iter().enumerate() {
                        sketch.update_weighted(&DataInput::U64(key as u64), count);
                    }
                    for (key, &count) in COUNTS.iter().enumerate() {
                        let estimate = sketch.estimate(&DataInput::U64(key as u64));
                        let halves = 2.0 * (estimate - count as f64);
                        assert_eq!(halves.fract(), 0.0);
                        errors[key].0 += halves as i64;
                        errors[key].1 += (halves as i64).pow(2);
                    }
                });
                let energy: i64 = COUNTS.iter().map(|f| f * f).sum();
                for (key, (sum, squares)) in errors.into_iter().enumerate() {
                    assert_eq!(sum, 0, "{rows}x{cols} key {key}");
                    if rows == 1 {
                        let want = 4 * (energy - COUNTS[key].pow(2)) * hashes as i64;
                        assert_eq!(squares * cols as i64, want, "1x{cols} key {key}");
                    }
                    let row = row_errors(cols, key);
                    let (mut model, mut outcomes) = (0, 0);
                    each_tuple(row.len(), rows, |picks| {
                        model += twice_median(picks.iter().map(|&i| row[i]).collect()).pow(2);
                        outcomes += 1;
                    });
                    let context = format!("{rows}x{cols} key {key}");
                    assert_eq!(squares * outcomes, model * hashes as i64, "{context}");
                }
            }
        }
    };
}

unbiased_law!(
    regular_path_is_unbiased_over_every_hash,
    RegularPath,
    |rows| rows,
    |_, cols| signed_columns(cols)
);
unbiased_law!(
    fast_path_is_unbiased_over_every_hash,
    FastPath,
    |_| 1,
    |rows, cols| packed_rows(rows, cols, true)
);

/// OctoSketch's worker split, under every hash and stream: what was emitted
/// plus what the worker still holds is the sketch of the stream.
#[test]
fn emitted_deltas_and_residual_make_the_sketch() {
    type Sketch = CountSketch<Vector2D<i32>, RegularPath, TableHasher>;
    let (rows, cols) = (2, 2);
    each_hash(rows, 2, &signed_columns(cols), || {
        each_tuple(2, 5, |stream| {
            for threshold in 1..=3 {
                let mut plain = Sketch::with_dimensions(rows, cols);
                let mut worker = plain.clone();
                let mut parent = plain.clone();
                for &key in stream {
                    let key = DataInput::U64(key as u64);
                    plain.update(&key);
                    worker.update_emit_delta_with_threshold(&key, threshold, &mut |delta| {
                        parent.apply_delta(delta)
                    });
                }
                parent.merge(&worker);
                for (r, c) in (0..rows).flat_map(|r| (0..cols).map(move |c| (r, c))) {
                    assert_eq!(
                        parent.as_storage().query_one_counter(r, c),
                        plain.as_storage().query_one_counter(r, c),
                        "cell ({r}, {c}) threshold {threshold} {stream:?}"
                    );
                }
            }
        });
    });
}
