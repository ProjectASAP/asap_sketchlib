//! Metwally, Agrawal and El Abbadi, ICDT '05, Lemmas 1 to 3 and Theorem 1, on
//! every short stream; and what a merge keeps of them, on every split.
//! Agarwal et al., PODS '12, Corollary 1: the summary is mergeable.

use crate::support::{count_of, each_stream};
use asap_sketchlib::{DataInput, SpaceSaving};

const KEYS: usize = 4;

fn fed(capacity: usize, stream: &[usize]) -> SpaceSaving {
    let mut sketch = SpaceSaving::with_capacity(capacity);
    for &key in stream {
        sketch.update(&DataInput::U64(key as u64));
    }
    sketch
}

/// Lemma 3 and Theorem 1: a monitored key's count is within its error above
/// the truth, and an unmonitored key's truth is at most the least count.
fn check_bounds(sketch: &SpaceSaving, stream: &[usize], context: &str) {
    for key in 0..KEYS {
        let truth = count_of(stream, key);
        let key = DataInput::U64(key as u64);
        let (count, error) = (sketch.estimate(&key), sketch.error(&key));
        if count > 0 {
            assert!(
                count - error <= truth && truth <= count,
                "{context} {key:?}"
            );
        } else {
            assert!(truth <= sketch.min_count(), "{context} {key:?}");
        }
        let ceiling = stream.len() as u64 / sketch.capacity() as u64;
        assert!(
            error <= ceiling,
            "{context} {key:?}: {error} over {ceiling}"
        );
    }
}

/// The counts sum to the stream length (Lemma 1), the least is at most
/// `N / m` (Lemma 2), and every key's bounds hold.
#[test]
fn every_short_stream_keeps_the_papers_bounds() {
    for capacity in 1..=3 {
        each_stream(KEYS, 7, |stream| {
            let sketch = fed(capacity, stream);
            let context = format!("capacity {capacity} {stream:?}");
            let sum: u64 = sketch.entries().iter().map(|(_, count, _)| count).sum();
            assert_eq!(sum, stream.len() as u64, "{context}");
            check_bounds(&sketch, stream, &context);
        });
    }
}

/// Merging the summaries of a split stream keeps the bounds of the whole.
#[test]
fn every_split_merges_within_the_papers_bounds() {
    for capacity in 1..=3 {
        each_stream(KEYS, 6, |stream| {
            for cut in 0..=stream.len() {
                let mut merged = fed(capacity, &stream[..cut]);
                merged.merge(&fed(capacity, &stream[cut..]));
                let context = format!("capacity {capacity} {stream:?} cut {cut}");
                check_bounds(&merged, stream, &context);
            }
        });
    }
}
