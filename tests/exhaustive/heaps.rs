//! The library's rule for the top-k heap a merge leaves: the largest merged
//! estimates among the keys either side held.

use crate::support::each_stream;
use asap_sketchlib::{
    CountMinSketchFold, CountMinSketchWithHeap, CountSketchFold, CountSketchWithHeap, DataInput,
    OwnedDataInput, RegularPath, Vector2D,
};

/// The heap's keys and counts.
type Residents = Vec<(OwnedDataInput, i64)>;

fn check(
    [left, right, merged]: [Residents; 3],
    size: usize,
    estimate: impl Fn(&DataInput) -> i64,
    context: &str,
) {
    let mut keys: Vec<_> = left.into_iter().chain(right).map(|(key, _)| key).collect();
    keys.sort_by_key(|key| format!("{key:?}"));
    keys.dedup();
    let mut want: Vec<i64> = keys
        .iter()
        .map(|key| estimate(&key.as_data_input()))
        .collect();
    want.sort_by(|a, b| b.cmp(a));
    want.truncate(size);
    let mut got = Vec::new();
    for (key, count) in merged {
        assert_eq!(count, estimate(&key.as_data_input()), "{context} {key:?}");
        got.push(count);
    }
    got.sort_by(|a, b| b.cmp(a));
    assert_eq!(got, want, "{context}");
}

macro_rules! heap_law {
    ($name:ident, $new:expr, $merge:ident) => {
        /// Every split of every short stream.
        #[test]
        fn $name() {
            let fed = |size, stream: &[usize]| {
                let mut sketch = $new(size);
                for &key in stream {
                    sketch.update(&DataInput::U64(key as u64));
                }
                sketch
            };
            for size in 1..=2 {
                each_stream(3, 8, |stream| {
                    for cut in 0..=stream.len() {
                        let residents = |heap: &asap_sketchlib::TopKHeap| -> Residents {
                            heap.heap()
                                .iter()
                                .map(|e| (e.key.clone(), e.count))
                                .collect()
                        };
                        let mut merged = fed(size, &stream[..cut]);
                        let right = fed(size, &stream[cut..]);
                        let before = residents(merged.heap());
                        merged.$merge(&right);
                        check(
                            [before, residents(right.heap()), residents(merged.heap())],
                            size,
                            |key| merged.estimate(key) as i64,
                            &format!("heap {size} {stream:?} cut {cut}"),
                        );
                    }
                });
            }
        }
    };
}

heap_law!(
    count_min_merge_keeps_the_largest_residents,
    |size| CountMinSketchWithHeap::<Vector2D<i64>, RegularPath>::new(2, 64, size),
    merge
);
heap_law!(
    count_sketch_merge_keeps_the_largest_residents,
    |size| CountSketchWithHeap::<Vector2D<i64>, RegularPath>::new(3, 64, size),
    merge
);
heap_law!(
    count_min_fold_merge_keeps_the_largest_residents,
    |size| <CountMinSketchFold>::new(2, 64, 1, size),
    merge_same_level
);
heap_law!(
    count_sketch_fold_merge_keeps_the_largest_residents,
    |size| <CountSketchFold>::new(3, 64, 1, size),
    merge_same_level
);
