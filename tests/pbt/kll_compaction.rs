//! Compaction lemmas of KLL (Karnin, Lang, Liberty, FOCS '16), checked on
//! every update and every merge through the public level accessors.
//!
//! The error theorem rests on these facts about one compaction of level `h`:
//! the compacted items are sorted, every other one of them moves up with
//! weight `2^(h+1)`, so the rank of any `x` moves by 0 or `±2^h`. The laws
//! name no coin outcome, so any compactor schedule that keeps them passes.

use asap_sketchlib::Kll;
use proptest::prelude::*;

const DEFAULT_M: usize = 8;

/// The levels bottom-up, each sorted by `total_cmp`.
fn levels(s: &Kll<f64>) -> Vec<Vec<f64>> {
    let bounds = s.level_bounds_top_down();
    let items = s.items_top_down();
    let n = bounds.len() - 1;
    let mut out = vec![Vec::new(); n];
    for i in 0..n {
        let mut level = items[bounds[i] as usize..bounds[i + 1] as usize].to_vec();
        level.sort_by(f64::total_cmp);
        out[n - 1 - i] = level;
    }
    out
}

/// `max(m, ceil(k * (2/3)^height))`, height counted from the top level.
fn capacity(k: usize, num_levels: usize, h: usize) -> usize {
    let height = (num_levels - 1 - h).min(19);
    let mut scale = 1.0_f64;
    for _ in 0..height {
        scale *= 2.0 / 3.0;
    }
    (((k as f64) * scale).ceil() as usize).max(DEFAULT_M)
}

fn merged(a: &[f64], b: &[f64]) -> Vec<f64> {
    let mut out = [a, b].concat();
    out.sort_by(f64::total_cmp);
    out
}

/// `a - b` as multisets, or `None` when `b` holds an item `a` does not.
fn minus(a: &[f64], b: &[f64]) -> Option<Vec<f64>> {
    let mut out = Vec::with_capacity(a.len());
    let mut j = 0;
    for &x in a {
        if j < b.len() && x.to_bits() == b[j].to_bits() {
            j += 1;
        } else {
            out.push(x);
        }
    }
    (j == b.len()).then_some(out)
}

fn level(v: &[Vec<f64>], h: usize) -> &[f64] {
    v.get(h).map_or(&[], Vec::as_slice)
}

/// One compaction: level, items compacted, items promoted.
#[derive(Debug, Clone)]
struct Compaction {
    h: usize,
    compacted: usize,
}

/// Explains `next` from `inputs` (each level's items before compaction,
/// promotions excluded) as a cascade of halvings. Each compaction of level
/// `h` takes a sub-multiset `C` of its input, keeps the rest at `h`, and
/// promotes `C[o], C[o + 2], ...` (sorted, `o` in {0, 1}) into `h + 1`.
fn explain(
    h: usize,
    incoming: Vec<f64>,
    inputs: &[Vec<f64>],
    next: &[Vec<f64>],
    trail: &mut Vec<Compaction>,
) -> Result<(), String> {
    let input = merged(level(inputs, h), &incoming);
    let after = level(next, h);
    if h >= inputs.len().max(next.len()) {
        return if input.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "level {h} received {} items above the top",
                input.len()
            ))
        };
    }
    if input.len() == after.len() {
        return if input
            .iter()
            .zip(after)
            .all(|(a, b)| a.to_bits() == b.to_bits())
        {
            explain(h + 1, Vec::new(), inputs, next, trail)
        } else {
            Err(format!("level {h} changed items without compacting"))
        };
    }
    let compacted = minus(&input, after)
        .ok_or_else(|| format!("level {h} holds an item it was never given"))?;
    let mut failures = Vec::new();
    for offset in 0..2 {
        let promoted: Vec<f64> = compacted.iter().skip(offset).step_by(2).copied().collect();
        let mark = trail.len();
        trail.push(Compaction {
            h,
            compacted: compacted.len(),
        });
        match explain(h + 1, promoted, inputs, next, trail) {
            Ok(()) => return Ok(()),
            Err(e) => {
                trail.truncate(mark);
                failures.push(e);
            }
        }
    }
    Err(format!(
        "level {h}: {} compacted items, no parity explains level {}: {failures:?}",
        compacted.len(),
        h + 1
    ))
}

/// Every level within the capacity the schedule gives at the current height.
fn check_capacities(k: usize, after: &[Vec<f64>]) -> Result<(), String> {
    let n = after.len();
    for (h, l) in after.iter().enumerate() {
        let cap = capacity(k, n, h);
        if l.len() > cap {
            return Err(format!(
                "level {h} of {n} holds {} items, capacity {cap}",
                l.len()
            ));
        }
    }
    Ok(())
}

fn true_rank(sorted_stream: &[f64], x: f64) -> usize {
    sorted_stream.partition_point(|v| v.total_cmp(&x).is_le())
}

fn stream() -> impl Strategy<Value = Vec<f64>> {
    prop_oneof![
        prop::collection::vec((-1e6f64..1e6).prop_map(|v| v.round()), 0..1500),
        prop::collection::vec((-40i32..40).prop_map(f64::from), 0..1500),
    ]
}

/// Feeds `values` one at a time, checking each transition, and returns the
/// compactions in order.
fn feed_checked(s: &mut Kll<f64>, k: usize, values: &[f64]) -> Result<Vec<Compaction>, String> {
    let mut all = Vec::new();
    for (i, &v) in values.iter().enumerate() {
        let mut inputs = levels(s);
        if inputs.is_empty() {
            inputs.push(Vec::new());
        }
        inputs[0] = merged(&inputs[0], &[v]);
        s.update(&v);
        let after = levels(s);
        let mut trail = Vec::new();
        explain(0, Vec::new(), &inputs, &after, &mut trail)
            .map_err(|e| format!("update {i} ({v}): {e}"))?;
        check_capacities(k, &after).map_err(|e| format!("after update {i}: {e}"))?;
        all.extend(trail);
    }
    Ok(all)
}

fn sketch_strategy() -> impl Strategy<Value = (usize, u64)> {
    (DEFAULT_M..=48usize, any::<u64>())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Every update is a cascade of halvings of sorted levels, and leaves
    /// every level within its capacity.
    #[test]
    fn kll_every_update_is_a_cascade_of_halvings((k, seed) in sketch_strategy(), xs in stream()) {
        let mut s = Kll::<f64>::with_seed(k, DEFAULT_M, seed);
        if let Err(e) = feed_checked(&mut s, k, &xs) {
            prop_assert!(false, "{e}");
        }
    }

    /// Rank error never exceeds the sum of `2^h` over the compactions so far.
    #[test]
    fn kll_rank_error_is_within_the_compaction_budget((k, seed) in sketch_strategy(), xs in stream()) {
        let mut s = Kll::<f64>::with_seed(k, DEFAULT_M, seed);
        let trail = feed_checked(&mut s, k, &xs).map_err(TestCaseError::fail)?;
        let budget: usize = trail.iter().map(|c| 1usize << c.h).sum();
        let mut sorted = xs.clone();
        sorted.sort_by(f64::total_cmp);
        for &x in &sorted {
            let err = s.rank(x).abs_diff(true_rank(&sorted, x));
            prop_assert!(err <= budget, "x {x}: rank error {err} > budget {budget}");
        }
        let drift = s.count().abs_diff(xs.len());
        prop_assert!(drift <= budget, "count drift {drift} > budget {budget}");
    }

    /// A merge is a cascade of halvings of the combined levels, and leaves
    /// every level within its capacity.
    #[test]
    fn kll_every_merge_is_a_cascade_of_halvings(
        (k, seed) in sketch_strategy(),
        other_seed in any::<u64>(),
        xs in stream(),
        ys in stream(),
    ) {
        let mut a = Kll::<f64>::with_seed(k, DEFAULT_M, seed);
        let mut b = Kll::<f64>::with_seed(k, DEFAULT_M, other_seed);
        for v in &xs { a.update(v); }
        for v in &ys { b.update(v); }
        let (la, lb) = (levels(&a), levels(&b));
        let inputs: Vec<Vec<f64>> = (0..la.len().max(lb.len()))
            .map(|h| merged(level(&la, h), level(&lb, h)))
            .collect();
        a.merge(&b);
        let after = levels(&a);
        let mut trail = Vec::new();
        if let Err(e) = explain(0, Vec::new(), &inputs, &after, &mut trail) {
            prop_assert!(false, "{e}");
        }
        let n = after.len();
        let retained: usize = after.iter().map(Vec::len).sum();
        let total_cap: usize = (0..n).map(|h| capacity(k, n, h)).sum();
        prop_assert!(retained <= total_cap, "{retained} retained, total capacity {total_cap}");
    }

    /// Weight is conserved: every compaction moves an even number of items.
    #[test]
    fn kll_compaction_conserves_weight((k, seed) in sketch_strategy(), xs in stream()) {
        let mut s = Kll::<f64>::with_seed(k, DEFAULT_M, seed);
        let trail = feed_checked(&mut s, k, &xs).map_err(TestCaseError::fail)?;
        if let Some(c) = trail.iter().find(|c| c.compacted % 2 == 1) {
            prop_assert!(false, "level {} compacted {} items", c.h, c.compacted);
        }
        prop_assert_eq!(s.count(), xs.len());
    }
}
