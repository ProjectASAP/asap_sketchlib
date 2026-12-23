//! Braverman and Ostrovsky, arXiv:1011.2571, Lemma 2.2 and section 2.0.1; Liu
//! et al., SIGCOMM '16, Algorithm 2: `Y_j = 2 Y_{j+1} + sum (1 - 2 h_{j+1}(i))
//! g(w_i)` over layer `j`'s heavy keys has expectation the g-sum when the last
//! layer is summed exactly.

use crate::support::each_tuple;
use asap_sketchlib::{DataInput, UnivMon};

const LAYERS: usize = 4;
const WEIGHTS: [i64; 5] = [16, 8, 4, 2, 1];

/// `keys[item][depth]`: a key of `item` whose deepest layer is `depth`. Every
/// query below reads each one's weight exactly, so none of them collide.
fn keys_by_depth(empty: &UnivMon) -> Vec<Vec<u64>> {
    let mut keys = vec![Vec::new(); WEIGHTS.len()];
    let mut next = 0;
    for depths in &mut keys {
        for depth in 0..LAYERS {
            while empty.bottom_layer_for(&DataInput::U64(next)) != depth {
                next += 1;
            }
            depths.push(next);
            next += 1;
        }
    }
    keys
}

/// Runs `visit` on every setting of every item's `LAYERS - 1` layer bits, as
/// the depth each item reaches: its leading ones.
fn each_layering(mut visit: impl FnMut(&[usize])) -> usize {
    let mut total = 0;
    each_tuple(1 << (LAYERS - 1), WEIGHTS.len(), |bits| {
        let depths: Vec<usize> = bits.iter().map(|b| b.trailing_ones() as usize).collect();
        visit(&depths);
        total += 1;
    });
    total
}

fn check(heap: usize, g: fn(f64) -> f64) {
    let empty = UnivMon::new(heap, 3, 1024, LAYERS);
    let keys = keys_by_depth(&empty);
    let truth: f64 = WEIGHTS.iter().map(|&w| g(w as f64)).sum();
    let mut sum = 0.0;
    let layerings = each_layering(|depths| {
        let mut sketch = empty.clone();
        for ((&depth, keys), &weight) in depths.iter().zip(&keys).zip(&WEIGHTS) {
            sketch.update_weighted(&DataInput::U64(keys[depth]), weight);
        }
        let estimate = sketch.estimate_g_sum(g, false);
        if heap >= WEIGHTS.len() {
            assert_eq!(estimate, truth, "{depths:?}");
        }
        // What the last layer's heap leaves out, doubled once per layer.
        let last = depths
            .iter()
            .zip(&WEIGHTS)
            .filter(|(d, _)| **d == LAYERS - 1);
        let left_out: f64 = last.skip(heap).map(|(_, &w)| g(w as f64)).sum();
        sum += estimate + left_out * f64::from(1 << (LAYERS - 1));
    });
    assert_eq!(sum, truth * layerings as f64, "heap {heap}");
}

/// With an exact last layer the g-sum averages to the truth over every
/// layering, whatever each layer's heap holds; with room for every key it is
/// the truth each time.
#[test]
fn g_sum_is_unbiased_over_every_layering() {
    for heap in [1, 2, 5] {
        check(heap, |_| 1.0);
        check(heap, |w| w);
        check(heap, |w| w * w);
    }
}
