//! The certifiable HyperLogLog state ([`HyperLogLogSparse`]): an exact hash
//! set up to `m/8` distinct hashes, then the classic registers read by the
//! level linear-counting estimator, with a failure probability certified
//! without a distinct bound.
//!
//! Expected certificate values come from the independent oracle
//! `tests/oracles/hll_level_certificate.py` (Python, standard library only,
//! computed from the formula, never from this crate); rerun it with
//! `python3 tests/oracles/hll_level_certificate.py`.

use asap_sketchlib::sketches::hll::{
    HyperLogLogImpl, HyperLogLogSparse, certified_failure_probability,
    level_linear_counting_estimate,
};
use asap_sketchlib::{Classic, DataInput, HllRegisterStorage, HllRegistersP12, HllRegistersP14};
use proptest::prelude::*;

asap_sketchlib::impl_hll_registers!(HllRegistersP8, 8, 1_usize << 8);
asap_sketchlib::impl_hll_registers!(HllRegistersP10, 10, 1_usize << 10);
asap_sketchlib::impl_hll_registers!(HllRegistersP17, 17, 1_usize << 17);

type P10 = HyperLogLogSparse<HllRegistersP10>;
type P12 = HyperLogLogSparse<HllRegistersP12>;
type P14 = HyperLogLogSparse<HllRegistersP14>;

fn build<R: HllRegisterStorage>(items: impl IntoIterator<Item = u64>) -> HyperLogLogSparse<R> {
    let mut state = HyperLogLogSparse::<R>::new();
    for item in items {
        state.update(&DataInput::U64(item));
    }
    state
}

/// SplitMix64: a fixed, seedable stream of uniform 64-bit hashes.
struct SplitMix64(u64);
impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// H2: up to the threshold T = m/8 = 512 (p 12) the state is the exact set of
/// distinct hashes, so the estimate is the distinct count; repeats count once.
/// Today's dense registers are off by one or more (N̂(512) ≠ 512 w.p. ≈ 0.03,
/// and the harmonic/linear-counting readout is not an integer count).
#[test]
fn sparse_estimate_is_exact_up_to_threshold() {
    assert_eq!(P12::sparse_threshold(), 512);
    for distinct in [1u64, 7, 511, 512] {
        let state = build::<HllRegistersP12>((0..distinct).chain(0..distinct));
        assert!(state.is_sparse(), "{distinct} distinct must stay sparse");
        assert_eq!(state.estimate(), distinct as f64, "{distinct} distinct");
    }
}

/// H1 at the boundary: T distinct items stay sparse, T + 1 densify, and the
/// dense registers equal a from-scratch classic build of the same 513 items.
#[test]
fn densifies_at_threshold_plus_one() {
    let at_threshold = build::<HllRegistersP12>(0..512);
    assert!(at_threshold.is_sparse(), "T = 512 distinct stays sparse");
    let above = build::<HllRegistersP12>(0..513);
    assert!(!above.is_sparse(), "T + 1 = 513 distinct densifies");
    let mut classic = HyperLogLogImpl::<Classic, HllRegistersP12>::new();
    for item in 0..513u64 {
        classic.update(&DataInput::U64(item));
    }
    assert_eq!(above.dense_registers(), Some(classic.registers_as_slice()));
}

/// The estimate over hand-set registers with K_1 = m/4 occupied (rank 1) is
/// level-1 linear counting, `m ln(1 / (1 - 1/4))`. (Level 1 is today's
/// small-range branch, so this also holds today: a regression guard.)
#[test]
fn level_estimator_matches_linear_counting_at_level_one() {
    let m = 1usize << 12;
    let mut registers = vec![0u8; m];
    registers[..m / 4].fill(1);
    let expected = m as f64 * (1.0 / (1.0 - 0.25f64)).ln();
    let estimate = level_linear_counting_estimate(&registers);
    assert!(
        (estimate - expected).abs() <= 1e-12 * expected,
        "{estimate} vs {expected}"
    );
}

/// Hand-set registers with K_1 = 0.9m, K_2 = 0.6m, K_3 = 0.4m: level 3 is the
/// least with at most half occupied, so N̂ = ln(1 - 0.4) / ln(1 - 1/(4m)).
/// Today's harmonic mean gives a different value.
#[test]
fn level_choice_is_least_level_with_half_empty() {
    let m = 1usize << 12;
    let mut registers = vec![0u8; m];
    // 10% rank 0, 30% rank 1, 20% rank 2, 40% rank 3.
    let (a, b, c) = (m / 10, m / 10 + 3 * m / 10, m / 10 + 5 * m / 10);
    registers[a..b].fill(1);
    registers[b..c].fill(2);
    registers[c..].fill(3);
    let k = |j: u8| registers.iter().filter(|&&r| r >= j).count() as f64 / m as f64;
    assert!(k(1) > 0.5 && k(2) > 0.5 && k(3) <= 0.5, "fixture levels");
    let expected = (1.0 - k(3)).ln() / (1.0 - 1.0 / (4.0 * m as f64)).ln();
    let estimate = level_linear_counting_estimate(&registers);
    assert!(
        (estimate - expected).abs() <= 1e-9 * expected,
        "{estimate} vs {expected}"
    );
}

/// The certificate equals the oracle's value at pinned points (relative
/// 1e-6), with and without a declared distinct bound. Today: no certificate.
#[test]
fn certified_failure_probability_matches_oracle() {
    for (precision, relative_error, bound, oracle) in [
        (10, 0.2, None, 0.04277025610933796),
        (12, 0.1, None, 0.0782236441447263),
        (14, 0.05, None, 0.17498260100323543),
        (15, 0.05, None, 0.01576450776312245),
        (16, 0.05, None, 0.00012841299476258896),
        (17, 0.05, None, 9.164376352186113e-09),
        (18, 0.02, None, 0.004201571580503996),
        (17, 0.05, Some(16_384), 9.269928574751048e-18),
        (17, 0.05, Some(100_000), 9.164376352186113e-09),
        (18, 0.005, None, 1.0),
    ] {
        let delta = certified_failure_probability(precision, relative_error, bound);
        assert!(
            (delta - oracle).abs() <= 1e-6 * oracle,
            "p={precision} eps={relative_error} bound={bound:?}: {delta} vs oracle {oracle}"
        );
    }
}

/// H3 soundness: for p 10, ε 0.2 (certificate 0.0428 by the oracle) the
/// empirical rate of |N̂ − N| > εN over 20,000 seeded trials stays within the
/// certificate plus 3 binomial standard deviations, at N ∈ {T+1, m/2, m, 4m,
/// 64m}. (Plan change: ε 0.1 at p 10 certifies only 0.83, which no trial
/// count could refute; ε 0.2 is where the certificate is informative.)
#[test]
fn certified_bound_holds_by_monte_carlo() {
    const TRIALS: u64 = 20_000;
    let (precision, relative_error) = (10u32, 0.2);
    let m = 1u64 << precision;
    let certificate = certified_failure_probability(precision, relative_error, None);
    assert!(
        certificate < 0.05,
        "the certificate at p 10, ε 0.2 is informative (oracle 0.0428), got {certificate}"
    );
    let slack = 3.0 * (certificate * (1.0 - certificate) / TRIALS as f64).sqrt();
    let mut rng = SplitMix64(0x5EED_0001);
    for distinct in [m / 8 + 1, m / 2, m, 4 * m, 64 * m] {
        let mut failures = 0u64;
        for _ in 0..TRIALS {
            let mut state = P10::new();
            for _ in 0..distinct {
                state.update_with_hash(rng.next());
            }
            let n = distinct as f64;
            if (state.estimate() - n).abs() > relative_error * n {
                failures += 1;
            }
        }
        let rate = failures as f64 / TRIALS as f64;
        assert!(
            rate <= certificate + slack,
            "N={distinct}: empirical {rate} > certified {certificate} + {slack}"
        );
    }
}

/// H6: bytes are the header plus 8 per distinct item, capped at the 2^p
/// register bytes (T = 2,048 at p 14 is where they meet). A built sparse
/// state holds no more than that.
#[test]
fn memory_bytes_follow_items() {
    let header = P14::theoretical_memory_bytes(14, 0);
    for (items, extra) in [
        (20u64, 160usize),
        (2_048, 16_384),
        (2_049, 16_384),
        (1_000_000, 16_384),
    ] {
        assert_eq!(
            P14::theoretical_memory_bytes(14, items),
            header + extra,
            "{items} items"
        );
    }
    let sparse = build::<HllRegistersP14>(0..20);
    assert!(sparse.memory_bytes() <= P14::theoretical_memory_bytes(14, 20));
    let dense = build::<HllRegistersP14>(0..100_000);
    assert_eq!(
        dense.memory_bytes(),
        P14::theoretical_memory_bytes(14, 100_000)
    );
}

/// ASAPv1 keeps the phase: a sparse (20 items) and a dense (100,000 items)
/// state at p 14 and p 17 decode to the same state and estimate.
#[test]
fn asapv1_round_trip_sparse_and_dense() {
    fn round_trip<R: HllRegisterStorage>(items: u64, sparse: bool) {
        let state = build::<R>(0..items);
        assert_eq!(
            state.is_sparse(),
            sparse,
            "p={} items={items}",
            R::PRECISION
        );
        let bytes = state.to_asapv1().unwrap();
        let decoded = HyperLogLogSparse::<R>::from_asapv1(&bytes).unwrap();
        assert_eq!(decoded.is_sparse(), sparse, "phase after decode");
        assert!(decoded == state, "p={} items={items}", R::PRECISION);
        assert_eq!(decoded.estimate(), state.estimate());
    }
    round_trip::<HllRegistersP14>(20, true);
    round_trip::<HllRegistersP14>(100_000, false);
    round_trip::<HllRegistersP17>(20, true);
    round_trip::<HllRegistersP17>(100_000, false);
}

/// Picks a random binary merge tree over `states` from `choices`.
fn merge_tree<R: HllRegisterStorage>(
    mut states: Vec<HyperLogLogSparse<R>>,
    choices: &[usize],
) -> HyperLogLogSparse<R> {
    let mut step = 0;
    while states.len() > 1 {
        let i = choices[step % choices.len()] % (states.len() - 1);
        step += 1;
        let right = states.remove(i + 1);
        states[i].merge(&right);
    }
    states.pop().unwrap_or_default()
}

fn check_merge_equals_union<R: HllRegisterStorage>(
    items: &[u64],
    cuts: &[usize],
    choices: &[usize],
) -> Result<(), TestCaseError> {
    let mut bounds: Vec<usize> = cuts.iter().map(|c| c % (items.len() + 1)).collect();
    bounds.push(0);
    bounds.push(items.len());
    bounds.sort_unstable();
    let panes: Vec<HyperLogLogSparse<R>> = bounds
        .windows(2)
        .map(|w| build::<R>(items[w[0]..w[1]].iter().copied()))
        .collect();
    let merged = merge_tree(panes, choices);
    let whole = build::<R>(items.iter().copied());
    let distinct = items.iter().collect::<std::collections::HashSet<_>>().len();
    let threshold = HyperLogLogSparse::<R>::sparse_threshold();
    prop_assert_eq!(
        whole.is_sparse(),
        distinct <= threshold,
        "sparse iff |S| <= T"
    );
    prop_assert_eq!(merged.is_sparse(), whole.is_sparse());
    prop_assert!(
        merged == whole,
        "merge tree differs from the whole-stream build"
    );
    prop_assert_eq!(merged.to_asapv1().unwrap(), whole.to_asapv1().unwrap());
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// H1: any split of a stream into 1–50 panes (overlapping values allowed)
    /// merged in any binary tree equals, byte for byte, the state built from
    /// the whole stream; sparse iff at most T distinct, at p 8 and p 12.
    #[test]
    fn merge_equals_build_of_union(
        items in prop_oneof![Just(24u64), Just(40), Just(500), Just(600), Just(12_000)]
            .prop_flat_map(|domain| prop::collection::vec(0..domain, 0..=10_240)),
        cuts in prop::collection::vec(any::<usize>(), 0..50),
        choices in prop::collection::vec(any::<usize>(), 1..64),
    ) {
        // ≤ 20·T items at p 8 (T = 32) and p 12 (T = 512).
        check_merge_equals_union::<HllRegistersP8>(&items[..items.len().min(640)], &cuts, &choices)?;
        check_merge_equals_union::<HllRegistersP12>(&items, &cuts, &choices)?;
    }
}
