//! The sparse-exact HyperLogLog state ([`HyperLogLogSparse`]): an exact hash
//! set up to `m/8` distinct hashes, then the classic registers read by the
//! classic estimator. Its accuracy above the threshold is measured, not
//! certified here (the planner's measured-accuracy study).

use asap_sketchlib::sketches::hll::{HyperLogLogImpl, HyperLogLogSparse};
use asap_sketchlib::{Classic, DataInput, HllRegisterStorage, HllRegistersP12, HllRegistersP14};
use proptest::prelude::*;

asap_sketchlib::impl_hll_registers!(HllRegistersP8, 8, 1_usize << 8);
asap_sketchlib::impl_hll_registers!(HllRegistersP17, 17, 1_usize << 17);

type P12 = HyperLogLogSparse<HllRegistersP12>;
type P14 = HyperLogLogSparse<HllRegistersP14>;

fn build<R: HllRegisterStorage>(items: impl IntoIterator<Item = u64>) -> HyperLogLogSparse<R> {
    let mut state = HyperLogLogSparse::<R>::new();
    for item in items {
        state.update(&DataInput::U64(item));
    }
    state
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

/// Once dense, the estimate is the classic sketch's over the same
/// registers (the readout the measured accuracy study measures).
#[test]
fn dense_estimate_is_the_classic_estimate() {
    let items = 0..100_000u64;
    let state = build::<HllRegistersP12>(items.clone());
    let mut classic = HyperLogLogImpl::<Classic, HllRegistersP12>::new();
    for item in items {
        classic.update(&DataInput::U64(item));
    }
    assert_eq!(state.dense_registers(), Some(classic.registers_as_slice()));
    assert_eq!(state.estimate() as usize, classic.estimate());
}

/// Today's dense classic bytes (`0x01 0x01`) decode as a dense state with
/// the same registers, and re-encode to the same bytes.
#[test]
fn decodes_todays_dense_classic_bytes() {
    let mut classic = HyperLogLogImpl::<Classic, HllRegistersP12>::new();
    for item in 0..20u64 {
        classic.update(&DataInput::U64(item));
    }
    let bytes = classic.to_asapv1().unwrap();
    let state = P12::from_asapv1(&bytes).unwrap();
    assert!(!state.is_sparse(), "classic bytes carry no hash set");
    assert_eq!(state.dense_registers(), Some(classic.registers_as_slice()));
    assert_eq!(state.to_asapv1().unwrap(), bytes);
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
