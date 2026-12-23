//! Masson, Rim and Lee, VLDB '19, Lemma 2 and Proposition 3: a quantile answer
//! is within relative `alpha` of the order statistic it stands for.

use asap_sketchlib::DdSketch;

/// Spread over both signs, zero, and neighbouring buckets.
const VALUES: [f64; 8] = [-30.0, -1.5, -1e-3, 0.0, 0.02, 1.0, 1.05, 1e4];

/// Every multiset of at most `max_len` of `values`, in ascending order.
fn each_multiset(
    max_len: usize,
    values: &[f64],
    prefix: &mut Vec<f64>,
    visit: &mut impl FnMut(&[f64]),
) {
    visit(prefix);
    if prefix.len() == max_len {
        return;
    }
    for (i, &value) in values.iter().enumerate() {
        prefix.push(value);
        each_multiset(max_len, &values[i..], prefix, visit);
        prefix.pop();
    }
}

fn fed<'a>(alpha: f64, values: impl Iterator<Item = &'a f64>) -> DdSketch {
    let mut sketch = DdSketch::new(alpha);
    values.for_each(|v| sketch.add(v));
    sketch
}

/// Every order statistic of every small multiset, however it was split in two
/// before a merge, is answered within `alpha`.
#[test]
fn every_order_statistic_of_every_split_is_within_alpha() {
    for alpha in [0.01, 0.2] {
        each_multiset(5, &VALUES, &mut Vec::new(), &mut |sorted| {
            let n = sorted.len();
            for split in 0..1u32 << n {
                let side = |want| {
                    let picked = sorted.iter().enumerate();
                    fed(
                        alpha,
                        picked
                            .filter(move |(i, _)| split >> i & 1 == want)
                            .map(|(_, v)| v),
                    )
                };
                let mut sketch = side(0);
                sketch.merge(&side(1)).unwrap();
                assert_eq!(sketch.get_count(), n as u64);
                for (i, &truth) in sorted.iter().enumerate() {
                    // The middle of the q range that answers rank i + 1.
                    let q = (i as f64 + 0.5) / n as f64;
                    let got = sketch.get_value_at_quantile(q).unwrap();
                    assert!(
                        (got - truth).abs() <= alpha * truth.abs() * (1.0 + 1e-9),
                        "alpha {alpha} {sorted:?} split {split:b} rank {i}: {got} for {truth}"
                    );
                }
            }
        });
    }
}
