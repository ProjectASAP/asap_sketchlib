//! HyperLogLog's registers and estimators.
//!
//! - Flajolet, Fusy, Gandouet and Meunier, AofA '07, Figure 3.
//! - Ertl, arXiv:1702.01284, equations (32) to (34).

use asap_sketchlib::sketches::hll::HyperLogLogImpl;
use asap_sketchlib::{Classic, DefaultXxHasher, Ertl};

const P: u32 = 7;
const M: usize = 1 << P;
/// Rank bits, and the rank of a hash whose rank bits are all zero.
const Q: u32 = 64 - P;
const TOP_RANK: u32 = Q + 1;

asap_sketchlib::impl_hll_registers!(RegistersP7, 7, 1_usize << 7);

type Sketch<Estimator> = HyperLogLogImpl<Estimator, RegistersP7, DefaultXxHasher>;

/// The first `P` hash bits name the register, and it takes the position of the
/// leftmost one among the rest. Over every setting of the first ten of those,
/// rank `r` comes up `2^-r` of the time in every register.
#[test]
fn a_register_takes_the_leftmost_one_bit() {
    const BITS: u32 = 10;
    for register in 0..M {
        let mut seen = [0u32; BITS as usize + 1];
        for bits in 1u64..1 << BITS {
            let mut sketch = Sketch::<Ertl>::new();
            sketch.update_with_hash((register as u64) << Q | bits << (Q - BITS));
            let rank = sketch.registers_as_slice()[register];
            let others: u32 = sketch
                .registers_as_slice()
                .iter()
                .map(|&r| u32::from(r))
                .sum();
            assert_eq!(others, u32::from(rank), "one register moves");
            seen[usize::from(rank)] += 1;
        }
        for (rank, &count) in seen.iter().enumerate().skip(1) {
            assert_eq!(
                count,
                1 << (BITS as usize - rank),
                "register {register} rank {rank}"
            );
        }
        let mut sketch = Sketch::<Ertl>::new();
        sketch.update_with_hash((register as u64) << Q);
        assert_eq!(u32::from(sketch.registers_as_slice()[register]), TOP_RANK);
    }
}

/// A sketch whose registers hold `counts[i]` copies of `ranks[i]`.
fn with_registers<E>(mut sketch: Sketch<E>, ranks: &[u32], counts: &[usize]) -> Sketch<E> {
    let mut register = 0u64;
    for (&rank, &count) in ranks.iter().zip(counts) {
        for _ in 0..count {
            if rank > 0 {
                let one = if rank == TOP_RANK { 0 } else { 1 << (Q - rank) };
                sketch.update_with_hash(register << Q | one);
            }
            register += 1;
        }
    }
    sketch
}

/// Every split of the registers over `ranks`.
fn each_histogram(ranks: &[u32; 4], mut visit: impl FnMut(&[usize; 4])) {
    assert!(ranks.is_sorted());
    for a in 0..=M {
        for b in 0..=M - a {
            for c in 0..=M - a - b {
                visit(&[a, b, c, M - a - b - c]);
            }
        }
    }
}

/// `alpha m^2 / sum 2^-M[j]`, or `m ln(m / V)` when that is at most `5m/2` and
/// `V > 0` registers are empty.
#[test]
fn classic_estimate_is_the_paper_formula_on_every_histogram() {
    let m = M as f64;
    let ranks = [0, 1, 3, 20];
    each_histogram(&ranks, |counts| {
        let sum: f64 = ranks
            .iter()
            .zip(counts)
            .map(|(&rank, &count)| count as f64 / 2f64.powi(rank as i32))
            .sum();
        let raw = 0.7213 / (1.0 + 1.079 / m) * m * m / sum;
        let want = if raw <= 2.5 * m && counts[0] > 0 {
            m * (m / counts[0] as f64).ln()
        } else {
            raw
        };
        let got = with_registers(Sketch::<Classic>::new(), &ranks, counts).estimate() as f64;
        // The estimate is truncated to an integer.
        assert!(got <= want * (1.0 + 1e-9), "{counts:?}: {got} for {want}");
        assert!(
            got > want * (1.0 - 1e-9) - 1.0,
            "{counts:?}: {got} for {want}"
        );
    });
}

/// `m^2 / (2 ln 2)` over `m sigma(C0/m) + sum C_k 2^-k + m tau(1 - C_{q+1}/m)
/// 2^-q`, with `sigma` and `tau` summed from their defining series.
#[test]
fn ertl_estimate_is_the_paper_formula_on_every_histogram() {
    let m = M as f64;
    let sigma = |x: f64| {
        x + (1..=40)
            .map(|k| x.powf(2f64.powi(k)) * 2f64.powi(k - 1))
            .sum::<f64>()
    };
    let tau = |x: f64| {
        let series: f64 = (1..=60)
            .map(|k| x.powf(2f64.powi(-k)) * 2f64.powi(-k))
            .sum();
        (series - x) / 2.0
    };
    // sigma(1) diverges, and tau(0) = 0.
    let sigmas: Vec<f64> = (0..=M)
        .map(|c| {
            if c == M {
                f64::INFINITY
            } else {
                sigma(c as f64 / m)
            }
        })
        .collect();
    let taus: Vec<f64> = (0..=M).map(|c| tau(1.0 - c as f64 / m)).collect();
    // `sigma` weighs in the first set, `tau` in the second.
    for ranks in [[0, 1, 3, TOP_RANK], [50, 53, 56, TOP_RANK]] {
        each_histogram(&ranks, |counts| {
            let z: f64 = ranks
                .iter()
                .zip(counts)
                .map(|(&rank, &count)| match rank {
                    0 => m * sigmas[count],
                    TOP_RANK => m * taus[count] / 2f64.powi(Q as i32),
                    _ => count as f64 / 2f64.powi(rank as i32),
                })
                .sum();
            // Rounded to an integer, and capped at the largest one.
            let want = (m * m / (2.0 * 2f64.ln()) / z).min(usize::MAX as f64);
            let got = with_registers(Sketch::<Ertl>::new(), &ranks, counts).estimate() as f64;
            assert!(
                (got - want).abs() <= 0.5 + want * 1e-6,
                "{ranks:?} {counts:?}: {got} for {want}"
            );
        });
    }
}
