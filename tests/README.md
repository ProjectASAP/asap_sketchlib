# E2E Testing Harness & Conformance Kit

Every sketch in `asap_sketchlib` is validated end-to-end against exact ground
truth from seeded synthetic streams, and every approximate answer is judged
against **its own family's** error bound.

New sketches go through the conformance batteries — copy an adapter from
`tests/conformance_kit.rs` — and then assert their actual guarantee with the
matching spec from `tests/common/specs.rs`. The batteries are a floor, not the
guarantee: passing them says a sketch is not grossly broken, not that it meets
its theorem.

## Layout

| Path | Purpose |
| --- | --- |
| `common/mod.rs` | Seeded stream generators (`zipf_u64`, `uniform_u64`, `normal_f64`, `exponential_f64`, adversarial `log_uniform_f64`, `duplicate_heavy_f64`, `monotonic_f64`, `outside_in_ordering`), exact truth trackers (`FreqTruth`, `NumericTruth`), assertion helpers |
| `common/specs.rs` | One error model per metric — `CountMinSpec`, `CountSketchSpec`, `SecondMomentSpec`, `KllRankSpec`, `RelativeQuantileSpec` (+ `DdRankConvention`), `CardinalityConfidenceSpec`, `SamplingConfidenceSpec`, `BernoulliSampleSpec` — plus the three acceptance rules and the trial-unit rules that say which one applies |
| `common/conformance.rs` | Capability traits + standard conformance batteries (the floor) |
| `conformance_kit.rs` | Reference adapters: established sketches running through the kit (copy these) |
| `e2e/` | Every end-to-end suite, one target (`cargo test --test e2e`), with `common/` compiled once for all of them |
| `e2e/frequency.rs` / `e2e/cardinality.rs` / `e2e/quantiles.rs` | Deep per-family suites, each against its own theorem |
| `e2e/matrix_instances.rs` | Every built-in `(storage, hashing path)` instance of CountMinSketch / Count / CountMinSketchWithHeap / CountSketchWithHeap, plus counter-width edges |
| `e2e/numeric_types.rs` | Every `NumericalValue` type through `Kll<T>`, `KllDynamic<T>` and `DdSketch::add<T>` |
| `e2e/windows.rs` | Every `EhBucketSketch` variant in an `ExponentialHistogram`, every `TumblingWindow` payload, and `MicroCm`'s in-cell sliding window |
| `e2e/composition.rs` | `HashSketchEnsemble` and `UnivMonQ`'s config surface |
| `e2e/nitro.rs` | Every Nitro ingestion path — row-level `CountMinSketch`/`CountSketch`, `NitroBatch::update_batch` / `update_batch_cached_step`, and the bare `Vector2D<u32>` target — under one sampling model, plus merge, seeding, saturation and serde/context continuation. **All Nitro E2E behaviour lives here**; the sampler's own structural tests are unit tests in `src/common/structure_utils.rs` and `src/sketch_framework/nitro.rs`, where the cursor and skip counter are visible without a public accessor |
| `e2e/frameworks.rs` | Hydra's subpopulation lattice and UnivMon composition |
| `e2e/heavy_hitters.rs` | Space-Saving's error sandwich, `min_count` ceiling and Stream-Summary lists under sustained eviction, plus CocoSketch's exact mass partitions and multi-seed unbiasedness, and Elastic through the batteries and the heavy-hitter properties no battery models |
| `e2e/membership.rs` | Bloom: no false negative, exact union, and the delivered false-positive rate against its own sizing |
| `e2e/octo.rs` | OctoSketch delta-promotion invariants, the `octo-runtime` pipeline, and conformance to the paper's Theorems 1-4 and its sketch-merge baseline |
| `e2e/kmv.rs` | KMV's estimate against its relative standard error across regimes and hash seeds, and its merge |
| `e2e/experimental.rs` | The remaining `feature = "experimental"` sketches: UniformSampling, ExponentialHistogramUnivMon, CountMinHll |
| `bug_verification.rs` | Regression tests for fixed wrong-query-results bugs |
| `heap_memory_bytes.rs` | Memory estimates checked against a counting global allocator; its own binary so no other test allocates during a count |
| `pbt/` | Property tests under `proptest`, one target (`cargo test --test pbt`): merge algebra, path equivalence, wire and ASAPv1 round-trips, and the papers' own reference models. `PBT_COVERAGE.md` lists every law, one section per sketch |
| `exhaustive/` | Theorems on every coin outcome, hash assignment or short stream of a small sketch, one target (`cargo test --test exhaustive`), compared exactly. Covers the enumerated sizes only, and takes the hash and the coins as uniform and independent |
| `spec_self_tests.rs` | The specs checking themselves — the median's bad-row threshold, the binomial tails it selects, the four-row counter-example behind it, and the simultaneous `kappa` search. Its own binary because a `#[test]` in `common/specs.rs` runs once per target that pulls `common` in |

## Onboarding a new sketch

1. **Pick the batteries that match what your sketch promises.**

   | Your sketch estimates… | Battery | Trait to impl |
   | --- | --- | --- |
   | Per-key frequency | `frequency_battery` | `FrequencyOps<K>` |
   | …never underestimates (CMS-style) | same, `one_sided: true` in `FrequencySpec` | — |
   | …with signed/turnstile updates | `turnstile_battery` | `SignedFrequencyOps<K>` |
   | Set membership | `membership_battery` | `MembershipOps<K>` |
   | Distinct count | `cardinality_battery` | `CardinalityOps` |
   | Quantiles of a numeric stream | `quantile_battery` | `QuantileOps` |
   | Mergeable shards | `merge_equivalence_battery` | add `MergeOps` |

2. **Write one adapter struct** implementing the trait(s) by delegating to
   your public API. See any adapter in `tests/conformance_kit.rs`.

3. **Run the battery** with production-shaped dimensions, as a smoke test:

   ```rust
   conformance::quantile_battery(
       "MyNewSketch",
       || MyAdapter(MySketch::with_defaults()),
       &values,
       QuantileSpec::default(),
   )
   .assert_ok();
   ```

4. **Assert your sketch's actual bound** with the matching spec from
   `common/specs.rs`, evaluated at the parameters the instance reports:

   ```rust
   let spec = CountSketchSpec::new(sketch.rows(), sketch.cols());
   spec.assert_contract("MyNewSketch", &truth, |k| sketch.estimate(k), &context);
   ```

   If no spec fits, add one — one spec per metric, with the formula, the
   per-check failure probability, and the citation in its doc comment. Do not
   reuse another family's.

5. **Add deeper, sketch-specific checks** (merge semantics, windowing,
   serialization) as a test in the matching `e2e/` suite.

## Rules

- All randomness flows through seeded generators; no `rand::rng()` in tests,
  and no sketch constructed by a wall-clock-seeded constructor. Stream seeds
  and sketch seeds are separate and both are pinned.
- Ground truth is tracked exactly while generating — never re-derived from
  another approximation.
- Tolerances are **computed from the instance's own parameters**, not written
  down. A tolerance that does not move with `k`, `w` or the precision is not
  that family's bound.
- Theory-backed tests are named `*_satisfies_<theorem_or_bound>`; measured ones
  are named `*_stays_within_the_documented_empirical_band` and record the
  configuration, seed and measured value they came from.
- Never widen a bound to make a failure pass. If the correct bound exposes a
  defect, keep the reproducing test and fix the implementation.
- Batteries accumulate failures into a `BatteryReport`; call `.assert_ok()`
  once at the end so a single run reports every violation, not just the first.

## Running

```bash
cargo test --test e2e                     # every end-to-end suite
cargo test --test pbt                     # every property test
cargo test --test exhaustive              # every small-scope enumeration
cargo test --test e2e matrix_instances::  # every storage x path instance
cargo test --test conformance_kit         # kit + reference adapters
cargo test --all-features                 # everything, incl. the experimental suites
cargo run --release --example accuracy_probe --features experimental
                                          # heavy release-only probes
```
