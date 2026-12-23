//! Cormode and Muthukrishnan, J. Algorithms 55(1), 2005, Theorem 1 and its
//! proof: the estimate is never below the truth, a row's excess has expectation
//! `(N - f) / w` under uniform columns, and by Markov's inequality over `d`
//! independent rows `P(excess >= t) <= ((N - f) / (w t))^d`.
//!
//! The proof's model also gives that probability itself: each other key joins
//! the cell with probability `1 / w`, and the rows are independent.

use crate::support::{TableHasher, columns, each_hash, each_tuple, packed_rows};
use asap_sketchlib::{CountMinSketch, DataInput, FastPath, RegularPath, Vector2D};

const COUNTS: [u64; 4] = [3, 2, 1, 1];
const N: u64 = 7;

/// The excess of key 0's estimate, over every hash.
fn check(rows: usize, cols: usize, excesses: &[u64], hashes: u64) {
    assert_eq!(excesses.len() as u64, hashes);
    let (w, d) = (cols as u64, rows as u32);
    let others = N - COUNTS[0];
    if rows == 1 {
        let sum: u64 = excesses.iter().sum();
        assert_eq!(sum * w, others * hashes, "{rows}x{cols}");
    }
    for t in 1..=others {
        let tail = excesses.iter().filter(|&&e| e >= t).count() as u64;
        // Of the w^3 ways one row places the other keys, those that put at
        // least t in key 0's cell.
        let mut row = 0;
        each_tuple(cols, 3, |places| {
            let joined = places.iter().zip(&COUNTS[1..]).filter(|(c, _)| **c == 0);
            row += u64::from(joined.map(|(_, f)| f).sum::<u64>() >= t);
        });
        let context = format!("{rows}x{cols} t={t}: {tail} of {hashes}");
        assert_eq!(tail * w.pow(3 * d), row.pow(d) * hashes, "{context}");
        assert!(tail * (w * t).pow(d) <= others.pow(d) * hashes, "{context}");
    }
}

macro_rules! excess_law {
    ($name:ident, $path:ty, $rows_hashed:expr, $words:expr, $shapes:expr) => {
        /// The estimate is one-sided, a row's mean excess is `(N - f) / w`,
        /// and the tail is the model's and within the theorem's bound.
        #[test]
        fn $name() {
            type Sketch = CountMinSketch<Vector2D<i64>, $path, TableHasher>;
            for (rows, cols) in $shapes {
                let mut excesses = Vec::new();
                let hashes = each_hash($rows_hashed(rows), 4, &$words(rows, cols), || {
                    let mut sketch = Sketch::with_dimensions(rows, cols);
                    for (key, &count) in COUNTS.iter().enumerate() {
                        sketch.update_weighted(&DataInput::U64(key as u64), count as i64);
                    }
                    for (key, &count) in COUNTS.iter().enumerate() {
                        let excess = sketch.estimate(&DataInput::U64(key as u64)) - count as i64;
                        assert!(excess >= 0, "{rows}x{cols} key {key}: {excess}");
                        if key == 0 {
                            excesses.push(excess as u64);
                        }
                    }
                });
                check(rows, cols, &excesses, hashes);
            }
        }
    };
}

excess_law!(
    regular_path_excess_over_every_hash,
    RegularPath,
    |rows| rows,
    |_, cols| columns(cols),
    [(1, 2), (1, 3), (1, 4), (2, 2), (2, 3), (2, 4), (3, 2)]
);
excess_law!(
    fast_path_excess_over_every_hash,
    FastPath,
    |_| 1,
    |rows, cols| packed_rows(rows, cols, false),
    [(1, 2), (1, 4), (2, 2), (2, 4), (3, 2)]
);

/// OctoSketch's worker split, under every hash and stream: what was emitted
/// plus what the worker still holds is the sketch of the stream.
#[test]
fn emitted_deltas_and_residual_make_the_sketch() {
    type Sketch = CountMinSketch<Vector2D<i32>, RegularPath, TableHasher>;
    let (rows, cols) = (2, 3);
    each_hash(rows, 2, &columns(cols), || {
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
