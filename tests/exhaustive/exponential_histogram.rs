//! The library's definition of `ExponentialHistogram::query_interval`.

use crate::support::each_stream;
use asap_sketchlib::{
    CountMinSketch, DataInput, EhBucketSketch, ExponentialHistogram, FastPath, Vector2D,
};

const TIMES: usize = 6;

/// A histogram over the arrival times, and its answer to an interval as an
/// arrival count.
struct Fed(ExponentialHistogram);

impl Fed {
    fn new(k: usize, times: &[usize]) -> Self {
        let sketch = CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(1, 4);
        let mut eh = ExponentialHistogram::new(k, 1000, EhBucketSketch::CountMinSketch(sketch));
        for &time in times {
            eh.update(time as u64, &DataInput::U64(0));
        }
        Self(eh)
    }

    fn arrivals(&self, from: usize, to: usize) -> Option<usize> {
        match self.0.query_interval(from as u64, to as u64)? {
            EhBucketSketch::CountMinSketch(s) => Some(s.estimate(&DataInput::U64(0)) as usize),
            other => panic!("the prototype is a Count-Min sketch, got {other:?}"),
        }
    }
}

/// While every arrival has its own bucket, an interval holds its arrivals and
/// no others; once buckets merge, only an interval with no arrival is refused.
#[test]
fn every_interval_of_every_short_stream() {
    each_stream(TIMES, 6, |times| {
        if !times.is_sorted() {
            return;
        }
        for k in [1, 2, 100] {
            let eh = Fed::new(k, times);
            let unmerged = eh.0.bucket_count() == times.len();
            for (from, to) in (0..=TIMES).flat_map(|a| (a..=TIMES).map(move |b| (a, b))) {
                let truth = times.iter().filter(|t| (from..=to).contains(t)).count();
                let got = eh.arrivals(from, to);
                if unmerged {
                    let want = (truth > 0).then_some(truth);
                    assert_eq!(got, want, "k={k} {times:?} [{from}, {to}]");
                } else if truth > 0 {
                    assert!(got.is_some(), "k={k} {times:?} [{from}, {to}]");
                }
            }
        }
    });
}
