//! Karnin, Lang and Liberty, FOCS '16 (arXiv:1603.05346). Figure 1: one
//! compaction of weight-`w` items keeps the rank of a query of even rank among
//! them, and moves an odd one by `+w` or `-w` with equal probability. So the
//! rank estimate has expectation the true rank.
//!
//! An odd item out stays at its level: its weight does not move, and the rest
//! is an even compaction. The weight held is then always the count.

use crate::support::permutations;
use asap_sketchlib::{Kll, KllDynamic};

/// Longest stream. Each compaction drops at least one item, so a sketch that
/// has seen `n` items has tossed its coin fewer than `n` times.
const MAX_N: usize = 11;

/// `seeds[t]`: one seed per outcome of the first `t` tosses. The coin's word
/// is read back after one toss, and its low bits are the tosses in order.
fn seeds_by_outcome() -> Vec<Vec<u64>> {
    let word = |seed| {
        let mut sketch = Kll::<f64>::with_seed(2, 2, seed);
        (0..3).for_each(|x| sketch.update(&f64::from(x)));
        let (word, _, left) = sketch.coin_state();
        assert_eq!(left, 63, "three items at k = 2 toss once");
        word
    };
    (0..MAX_N)
        .map(|tosses| {
            let mut seeds = vec![None; 1 << tosses];
            let mut missing = seeds.len();
            for seed in 1.. {
                let slot = &mut seeds[word(seed) as usize % (1 << tosses)];
                if slot.is_none() {
                    *slot = Some(seed);
                    missing -= 1;
                }
                if missing == 0 {
                    break;
                }
            }
            seeds.into_iter().flatten().collect()
        })
        .collect()
}

/// Every order of a short stream; a few orders and a repeating one of a long
/// one.
fn streams(n: usize) -> Vec<Vec<f64>> {
    let orders = if n <= 6 {
        permutations(n)
    } else {
        vec![
            (0..n).collect(),
            (0..n).rev().collect(),
            (0..n).map(|i| (i * 7 + 3) % n).collect(),
            (0..n).map(|i| i % 3).collect(),
        ]
    };
    orders
        .into_iter()
        .map(|order| order.into_iter().map(|x| x as f64).collect())
        .collect()
}

fn true_rank(stream: &[f64], x: usize) -> usize {
    stream.iter().filter(|&&v| v <= x as f64).count()
}

macro_rules! kll_laws {
    ($module:ident, $sketch:ident) => {
        mod $module {
            use super::*;

            fn fed(k: usize, seed: u64, stream: &[f64]) -> $sketch<f64> {
                let mut sketch = $sketch::with_seed(k, 2, seed);
                stream.iter().for_each(|x| sketch.update(x));
                sketch
            }

            /// Over every coin outcome of a stream, the count is exact and the
            /// rank estimates average to the true rank.
            #[test]
            fn rank_is_unbiased_over_every_coin_outcome() {
                let seeds = seeds_by_outcome();
                for (k, n) in (2..=5).flat_map(|k| (1..=MAX_N).map(move |n| (k, n))) {
                    for stream in streams(n) {
                        let mut sums = vec![0; n];
                        for &seed in &seeds[n - 1] {
                            let sketch = fed(k, seed, &stream);
                            assert_eq!(sketch.count(), n, "k={k} seed={seed} {stream:?}");
                            for (x, sum) in sums.iter_mut().enumerate() {
                                *sum += sketch.rank(x as f64);
                            }
                        }
                        for (x, sum) in sums.into_iter().enumerate() {
                            let want = true_rank(&stream, x) * seeds[n - 1].len();
                            assert_eq!(sum, want, "k={k} x={x} {stream:?}");
                        }
                    }
                }
            }

            /// The same over every joint coin outcome of two merged sketches.
            #[test]
            fn merged_rank_is_unbiased_over_every_coin_outcome() {
                let seeds = seeds_by_outcome();
                for (k, a, b) in (2..=4)
                    .flat_map(|k| (1..=7).map(move |a| (k, a)))
                    .flat_map(|(k, a)| (1..=5).map(move |b| (k, a, b)))
                    .filter(|&(_, a, b)| a + b <= MAX_N)
                {
                    let n = a + b;
                    let whole: Vec<f64> = (0..n).map(|i| ((i * 3 + 1) % n) as f64).collect();
                    let (left, right) = whole.split_at(a);
                    let rights: Vec<_> = seeds[b - 1].iter().map(|&s| fed(k, s, right)).collect();
                    let mut sums = vec![0; n];
                    for &seed in &seeds[n - 1] {
                        let left = fed(k, seed, left);
                        for right in &rights {
                            let mut merged = left.clone();
                            merged.merge(right);
                            assert_eq!(merged.count(), n, "k={k} {a}+{b} {whole:?}");
                            for (x, sum) in sums.iter_mut().enumerate() {
                                *sum += merged.rank(x as f64);
                            }
                        }
                    }
                    for (x, sum) in sums.into_iter().enumerate() {
                        let outcomes = seeds[n - 1].len() * rights.len();
                        assert_eq!(sum, true_rank(&whole, x) * outcomes, "k={k} {a}+{b} x={x}");
                    }
                }
            }
        }
    };
}

kll_laws!(kll, Kll);
kll_laws!(kll_dynamic, KllDynamic);
