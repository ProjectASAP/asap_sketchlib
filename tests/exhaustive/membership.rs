//! Bloom membership and the KMV distinct count.

use crate::support::{TableHasher, columns, each_hash, packed_rows};
use asap_sketchlib::{Bloom, DataInput, FastPath, Kmv, RegularPath};

macro_rules! bloom_law {
    ($name:ident, $path:ty, $rows_hashed:expr, $words:expr) => {
        /// Bloom, CACM '70: no false negative. With one hash per slice, a
        /// foreign key is found with probability `(1 - (1 - 1/w)^n)^k`
        /// (Kirsch and Mitzenmacher '08, section 2, partitioned filter).
        #[test]
        fn $name() {
            for (rows, cols, n) in [(1, 2, 3), (1, 4, 3), (2, 2, 3), (2, 4, 2), (3, 2, 2)] {
                let mut false_positives = 0u64;
                let words = $words(rows, cols);
                let hashes = each_hash($rows_hashed(rows), n as usize + 1, &words, || {
                    let mut filter = Bloom::<$path, TableHasher>::with_dimensions(rows, cols);
                    (0..n).for_each(|key| filter.update(&DataInput::U64(key)));
                    assert!((0..n).all(|key| filter.contains(&DataInput::U64(key))));
                    false_positives += u64::from(filter.contains(&DataInput::U64(n)));
                });
                // (w^n - (w-1)^n)^k of the w^(nk) equally likely fills.
                let (w, n, k) = (cols as u64, n as u32, rows as u32);
                let hit = (w.pow(n) - (w - 1).pow(n)).pow(k);
                assert_eq!(
                    false_positives * w.pow(n * k),
                    hit * hashes,
                    "{rows}x{cols}"
                );
            }
        }
    };
}

bloom_law!(
    regular_path_false_positive_rate_over_every_hash,
    RegularPath,
    |rows| rows,
    |_, cols| columns(cols)
);
bloom_law!(
    fast_path_false_positive_rate_over_every_hash,
    FastPath,
    |_| 1,
    |rows, cols| packed_rows(rows, cols, false)
);

/// Beyer et al., SIGMOD '07, section 4.1: `E[(k - 1) / U(k)] = D`.
///
/// Here the `D` hashes are any `D` of `G` evenly spaced points. The k-th
/// smallest is point `g` with probability `C(g, k-1) C(G-1-g, D-k) / C(G, D)`,
/// and `(k-1)/g` times the first factor is `C(g-1, k-2)`, so the mean is `D`.
#[test]
fn kmv_is_unbiased_over_every_hash_set() {
    const POINTS: u32 = 16;
    // Point g reads back as U = g / POINTS: the sketch adds one to the hash.
    let hash = |g: u32| ((u128::from(g) << 64) / u128::from(POINTS)).saturating_sub(1) as u64;
    for (k, d) in (2..=5).flat_map(|k| (1..=8u32).map(move |d| (k, d))) {
        let (mut sum, mut sets) = (0.0, 0u32);
        for set in (0u32..1 << POINTS).filter(|set| set.count_ones() == d) {
            let mut left = Kmv::<TableHasher>::new(k);
            let mut right = left.clone();
            for g in (0..POINTS).filter(|g| set >> g & 1 == 1) {
                let side = if g % 3 == 0 { &mut left } else { &mut right };
                side.update_with_hash(hash(g));
            }
            left.merge(&right);
            sum += left.estimate();
            sets += 1;
        }
        let mean = sum / f64::from(sets);
        assert!(
            (mean / f64::from(d) - 1.0).abs() < 1e-9,
            "k={k} D={d}: {mean}"
        );
    }
}
