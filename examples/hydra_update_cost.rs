//! Hydra update cost per cell update, for Count-Min, Count Sketch and
//! UnivMon cells, on one fixed workload.
//!
//! 200k records over 3 key columns (7 subkeys per record), a 3 × 128 grid,
//! 3 × 1024 Count-Min and Count Sketch cells, `UnivMon(64, 3 × 256, 8)`
//! cells, values Zipf(1.1) over 10k. Each cell kind runs 5 times,
//! interleaved, and the best run is printed, with the grid's `memory_bytes`.
//! Uses only API every Hydra version has, so the same file measures a base
//! commit and a change:
//!
//! ```text
//! taskset -c 50 cargo run --release --example hydra_update_cost
//! ```

use std::time::Instant;

use asap_sketchlib::input::HydraCounter;
use asap_sketchlib::{CountMinSketch, CountSketch, DataInput, FastPath, Hydra, UnivMon, Vector2D};

const RECORDS: usize = 200_000;
const RUNS: usize = 5;

/// `count` draws from Zipf(`exponent`) over `0..domain`: xorshift64* into
/// the cumulative weights, fixed seed, so every run sees the same stream.
fn zipf(domain: usize, exponent: f64, count: usize) -> Vec<u64> {
    let mut cumulative = Vec::with_capacity(domain);
    let mut total = 0.0;
    for rank in 1..=domain {
        total += 1.0 / (rank as f64).powf(exponent);
        cumulative.push(total);
    }
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    (0..count)
        .map(|_| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let uniform =
                (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 11) as f64 / (1u64 << 53) as f64;
            cumulative.partition_point(|&c| c < uniform * total) as u64
        })
        .collect()
}

fn main() {
    let values = zipf(10_000, 1.1, RECORDS);
    let keys: Vec<[String; 3]> = (0..RECORDS)
        .map(|i| {
            [
                format!("r{}", i % 8),
                format!("svc{}", (i / 8) % 16),
                format!("h{}", i % 50),
            ]
        })
        .collect();
    let cells = [
        (
            "Count-Min 3x1024",
            HydraCounter::CountMinSketch(
                CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(3, 1024),
            ),
        ),
        (
            "Count Sketch 3x1024",
            HydraCounter::CountSketch(CountSketch::<Vector2D<i32>, FastPath>::with_dimensions(
                3, 1024,
            )),
        ),
        (
            "UnivMon(64, 3x256, 8), default update",
            HydraCounter::UnivMon(UnivMon::new(64, 3, 256, 8)),
        ),
    ];
    // One cell update per (record, subkey, row).
    let cell_updates = (RECORDS * 7 * 3) as f64;
    let mut best = [f64::MAX; 3];
    let mut memory = [0usize; 3];
    for _ in 0..RUNS {
        for (i, (_, cell)) in cells.iter().enumerate() {
            let mut hydra =
                Hydra::with_schema(3, 128, ["region", "service", "host"], cell.clone()).unwrap();
            let start = Instant::now();
            for (key, value) in keys.iter().zip(&values) {
                let key = [key[0].as_str(), key[1].as_str(), key[2].as_str()];
                hydra.update(&key, &DataInput::U64(*value), None).unwrap();
            }
            best[i] = best[i].min(start.elapsed().as_nanos() as f64 / cell_updates);
            memory[i] = hydra.memory_bytes();
        }
    }
    for (i, (label, _)) in cells.iter().enumerate() {
        println!(
            "{label}: {:.1} ns per cell update, memory_bytes {}",
            best[i], memory[i]
        );
    }
}
