//! Exponential Histogram (EH) framework for sliding-window sketch queries.
//!
//! Maintains a sequence of sketch-bearing buckets that are merged according to
//! either an L1 (size-based) or L2 (mass-based) invariant, enabling approximate
//! queries over time-windowed streams with bounded memory.

use super::EhBucketSketch;
use super::eh_bucket_sketch::SketchNorm;
use crate::DataInput;

mod wire;

const MASS_EPSILON: f64 = 1e-9;

/// The first and last of `len` time-ordered bucket spans that overlap
/// `[t1, t2]`, the first moved one later when `t1` lies past its midpoint and
/// the next one overlaps too. `None` when no span overlaps.
pub(crate) fn overlapping_buckets(
    len: usize,
    span: impl Fn(usize) -> (u64, u64),
    t1: u64,
    t2: u64,
) -> Option<(usize, usize)> {
    let from = (0..len).find(|&i| span(i).1 >= t1)?;
    let to = (0..len).rev().find(|&i| span(i).0 <= t2)?;
    if from > to {
        return None;
    }
    let (min, max) = span(from);
    if min < t1 && t1 - min > max - t1 && from < to {
        return Some((from + 1, to));
    }
    Some((from, to))
}

#[derive(Clone, Debug)]
/// One EH bucket with its sketch payload and time range.
pub struct EhBucket {
    /// Sketch stored in the bucket.
    pub bucket: EhBucketSketch,
    /// Aggregate size represented by the bucket.
    pub size: usize,
    /// Cached L2 mass for L2-based merging.
    pub l2_mass: f64,
    /// Earliest timestamp covered by the bucket.
    pub min_time: u64,
    /// Latest timestamp covered by the bucket.
    pub max_time: u64,
}

#[derive(Clone, Debug)]
/// Sliding-window exponential histogram over sketch buckets.
pub struct ExponentialHistogram {
    /// Buckets ordered from oldest to newest.
    pub payload: Vec<EhBucket>,
    /// Sliding window width in time units.
    pub window: u64,
    /// EH merge parameter controlling bucket count.
    pub k: usize,
    /// Merge rule used for bucket consolidation.
    pub merge_norm: SketchNorm,
    /// Prototype sketch cloned for new buckets.
    pub prototype: EhBucketSketch,
}

fn infer_merge_norm(eh_sketch: &EhBucketSketch) -> SketchNorm {
    if eh_sketch.supports_norm(SketchNorm::L2) && !eh_sketch.supports_norm(SketchNorm::L1) {
        SketchNorm::L2
    } else {
        SketchNorm::L1
    }
}

fn compute_l2_mass(eh_sketch: &EhBucketSketch) -> f64 {
    eh_sketch.eh_l2_mass().unwrap_or(0.0)
}

impl EhBucket {
    /// Merges another bucket into this one. When the two sketches refuse to
    /// merge the error is returned and this bucket's size, time range and
    /// cached mass are left as they were.
    pub fn merge(&mut self, other: EhBucket) -> Result<(), String> {
        self.bucket.merge(&other.bucket)?;
        crate::analytics::ops::add(1);
        self.size += other.size;
        self.max_time = self.max_time.max(other.max_time);
        self.min_time = self.min_time.min(other.min_time);
        self.l2_mass = compute_l2_mass(&self.bucket);
        Ok(())
    }
}

impl ExponentialHistogram {
    /// Creates a new exponential histogram.
    pub fn new(k: usize, window: u64, eh_type: EhBucketSketch) -> Self {
        let k_eff = k.max(1);
        ExponentialHistogram {
            payload: Vec::new(),
            window,
            k: k_eff,
            merge_norm: infer_merge_norm(&eh_type),
            prototype: eh_type,
        }
    }

    /// Updates the retained window length.
    pub fn update_window(&mut self, window: u64) {
        self.window = window;
    }

    /// Inserts one value at timestamp `time`.
    pub fn update(&mut self, time: u64, val: &DataInput) {
        self.update_with(time, |sketch| {
            sketch.update(val);
        });
    }

    /// Inserts one timestamped update using a custom bucket updater.
    pub fn update_with<F>(&mut self, time: u64, update_fn: F)
    where
        F: FnOnce(&mut EhBucketSketch),
    {
        let expired_count = self
            .payload
            .iter()
            .take_while(|b| b.max_time < time.saturating_sub(self.window))
            .count();
        crate::analytics::ops::add((expired_count + 1).min(self.payload.len()));

        if expired_count > 0 {
            crate::analytics::ops::add(2 * (self.payload.len() - expired_count));
            self.payload.drain(0..expired_count);
        }

        #[cfg(feature = "op-count")]
        crate::analytics::ops::add(self.prototype.cells());
        let mut sketch = self.prototype.clone();
        update_fn(&mut sketch);
        let new_eh_vol = EhBucket {
            l2_mass: compute_l2_mass(&sketch),
            bucket: sketch,
            size: 1,
            min_time: time,
            max_time: time,
        };
        crate::analytics::ops::add(1);
        self.payload.push(new_eh_vol);

        // The public signature cannot carry the error out. A refused merge
        // keeps both buckets, so what gives here is the bucket-count bound,
        // never a bucket's counts.
        let _ = self.merge_volumes();
    }

    fn merge_volumes(&mut self) -> Result<(), String> {
        match self.merge_norm {
            SketchNorm::L1 => self.merge_volumes_l1(),
            SketchNorm::L2 => self.merge_volumes_l2(),
        }
    }

    fn merge_volumes_l1(&mut self) -> Result<(), String> {
        let s_count = self.payload.len();
        if s_count < 2 {
            return Ok(());
        }

        let mut same_size_vol = 1;
        let mut i = s_count - 2;

        loop {
            crate::analytics::ops::add(2);
            if self.payload[i].size == self.payload[i + 1].size {
                same_size_vol += 1;
            } else {
                if (same_size_vol as f64) >= (self.k as f64) / 2.0 + 2.0 {
                    self.merge_at_index(i + 1)?;
                }
                same_size_vol = 1;
                if i + 1 < self.payload.len() && i > 0 {
                    crate::analytics::ops::add(2);
                }
                if i + 1 < self.payload.len()
                    && i > 0
                    && self.payload[i + 1].size == self.payload[i].size
                {
                    same_size_vol += 1;
                }
            }

            if i == 0 {
                break;
            }
            i -= 1;
        }
        if self.payload.len() >= 2 && (same_size_vol as f64) >= (self.k as f64) / 2.0 + 2.0 {
            self.merge_at_index(0)?;
        }
        Ok(())
    }

    fn merge_volumes_l2(&mut self) -> Result<(), String> {
        while let Some(index) = self.find_l2_merge_candidate() {
            // A refused merge leaves the pair in place, so the candidate would
            // be found again: stop rather than loop forever.
            self.merge_at_index(index)?;
        }
        Ok(())
    }

    fn find_l2_merge_candidate(&self) -> Option<usize> {
        if self.payload.len() < 2 {
            return None;
        }

        let mut sum_l22_newer = 0.0;
        for i in (0..(self.payload.len() - 1)).rev() {
            crate::analytics::ops::add(2);
            let pair_l22 = self.payload[i].l2_mass + self.payload[i + 1].l2_mass;
            let threshold = sum_l22_newer / (self.k as f64);
            if pair_l22 <= threshold + MASS_EPSILON {
                return Some(i);
            }
            crate::analytics::ops::add(1);
            sum_l22_newer += self.payload[i + 1].l2_mass;
        }

        None
    }

    /// Merges bucket `index + 1` into bucket `index` and drops the emptied
    /// slot. A bucket that refuses to merge is kept, so the pair survives the
    /// failure and the error reaches the caller.
    fn merge_at_index(&mut self, index: usize) -> Result<(), String> {
        if index + 1 >= self.payload.len() {
            return Ok(());
        }
        #[cfg(feature = "op-count")]
        crate::analytics::ops::add(1 + self.payload[index + 1].bucket.cells());
        let vol_to_merge = self.payload[index + 1].clone();
        self.payload[index].merge(vol_to_merge)?;
        crate::analytics::ops::add(2 * (self.payload.len() - index - 2));
        self.payload.remove(index + 1);
        Ok(())
    }

    /// Returns `true` if the payload covers `[mint, maxt]`.
    pub fn cover(&self, mint: u64, maxt: u64) -> bool {
        if self.payload.is_empty() {
            return false;
        }

        let first = &self.payload[0];
        let last = &self.payload[self.payload.len() - 1];

        last.max_time >= maxt && first.min_time <= mint
    }

    /// Returns the latest timestamp currently retained.
    pub fn max_time(&self) -> Option<u64> {
        self.payload.last().map(|b| b.max_time)
    }

    /// Returns the earliest timestamp currently retained.
    pub fn min_time(&self) -> Option<u64> {
        self.payload.first().map(|b| b.min_time)
    }

    /// Returns the current number of buckets.
    pub fn bucket_count(&self) -> usize {
        self.payload.len()
    }

    /// Merges the buckets overlapping `[t1, t2]`, the first skipped when `t1` lies
    /// past its midpoint; with no overlap, the prototype's empty sketch. `None`
    /// when the payload is empty or two covered buckets refuse to merge.
    pub fn query_interval(&self, t1: u64, t2: u64) -> Option<EhBucketSketch> {
        if self.payload.is_empty() {
            return None;
        }

        crate::analytics::ops::add(self.payload.len() + 4);
        let Some((from_volume, to_volume)) = overlapping_buckets(
            self.payload.len(),
            |i| (self.payload[i].min_time, self.payload[i].max_time),
            t1,
            t2,
        ) else {
            return Some(self.prototype.clone());
        };
        #[cfg(feature = "op-count")]
        crate::analytics::ops::add(self.payload[from_volume].bucket.cells());
        if from_volume < to_volume {
            let mut merged = self.payload[from_volume].bucket.clone();
            for volume in &self.payload[(from_volume + 1)..=to_volume] {
                crate::analytics::ops::add(1);
                merged.merge(&volume.bucket).ok()?;
            }
            Some(merged)
        } else {
            Some(self.payload[from_volume].bucket.clone())
        }
    }

    /// Debug print bucket information
    pub fn print_buckets(&self) {
        println!("Bucket count: {}", self.payload.len());
        println!("k: {}", self.k);
        println!("merge_norm: {:?}", self.merge_norm);
        for (i, bucket) in self.payload.iter().enumerate() {
            println!(
                "{}: min_time={}, max_time={}, size={}, l2_mass={}",
                i, bucket.min_time, bucket.max_time, bucket.size, bucket.l2_mass
            );
        }
    }

    /// Bytes this histogram holds: the struct, its bucket slots and each
    /// bucket's and the prototype's sketch heap
    /// ([`EhBucketSketch::memory_bytes`]).
    pub fn memory_bytes(&self) -> usize {
        let heap = |sketch: &EhBucketSketch| sketch.memory_bytes() - size_of::<EhBucketSketch>();
        size_of::<Self>()
            + self.payload.capacity() * size_of::<EhBucket>()
            + self.payload.iter().map(|b| heap(&b.bucket)).sum::<usize>()
            + heap(&self.prototype)
    }

    /// Get memory statistics
    pub fn memory_info(&self) -> (usize, Vec<usize>) {
        let count = self.payload.len();
        let sizes = self.payload.iter().map(|b| b.size).collect();
        (count, sizes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constructor_infers_merge_norm() {
        let eh_l1 = ExponentialHistogram::new(
            2,
            1000,
            EhBucketSketch::CountMinSketch(crate::CountMinSketch::<
                crate::Vector2D<i32>,
                crate::FastPath,
            >::default()),
        );
        assert_eq!(eh_l1.merge_norm, SketchNorm::L1);

        let eh_l2 = ExponentialHistogram::new(
            2,
            1000,
            EhBucketSketch::CountSketchWithL2Norm(crate::CountSketchWithL2Norm::with_dimensions(
                5, 2048,
            )),
        );
        assert_eq!(eh_l2.merge_norm, SketchNorm::L2);
    }

    #[test]
    fn l1_merge_invariant_same_size() {
        let mut eh = ExponentialHistogram::new(
            2,
            100,
            EhBucketSketch::CountMinSketch(crate::CountMinSketch::<
                crate::Vector2D<i32>,
                crate::FastPath,
            >::default()),
        );

        for i in 0..10 {
            eh.update(i * 10, &DataInput::I64(1));
        }

        assert!(eh.bucket_count() < 10);
    }

    #[test]
    fn l2_merge_invariant_sum_l2_squared() {
        let mut eh = ExponentialHistogram::new(
            1,
            100,
            EhBucketSketch::CountSketchWithL2Norm(crate::CountSketchWithL2Norm::with_dimensions(
                5, 2048,
            )),
        );

        eh.update_with(1, |chapter| {
            if let EhBucketSketch::CountSketchWithL2Norm(sketch) = chapter {
                sketch.update_weighted(&DataInput::I64(1), 1);
            }
        });
        eh.update_with(2, |chapter| {
            if let EhBucketSketch::CountSketchWithL2Norm(sketch) = chapter {
                sketch.update_weighted(&DataInput::I64(2), 1);
            }
        });
        eh.update_with(3, |chapter| {
            if let EhBucketSketch::CountSketchWithL2Norm(sketch) = chapter {
                sketch.update_weighted(&DataInput::I64(3), 20);
            }
        });

        // First two low-mass buckets should satisfy pair <= (1/k)*sum_newer with k=1.
        assert!(eh.bucket_count() <= 2);
    }

    #[test]
    fn merge_recomputes_l2_mass() {
        let mut eh = ExponentialHistogram::new(
            1,
            100,
            EhBucketSketch::CountSketchWithL2Norm(crate::CountSketchWithL2Norm::with_dimensions(
                5, 2048,
            )),
        );

        eh.update_with(1, |chapter| {
            if let EhBucketSketch::CountSketchWithL2Norm(sketch) = chapter {
                sketch.update_weighted(&DataInput::I64(7), 2);
            }
        });
        eh.update_with(2, |chapter| {
            if let EhBucketSketch::CountSketchWithL2Norm(sketch) = chapter {
                sketch.update_weighted(&DataInput::I64(8), 2);
            }
        });
        eh.update_with(3, |chapter| {
            if let EhBucketSketch::CountSketchWithL2Norm(sketch) = chapter {
                sketch.update_weighted(&DataInput::I64(9), 16);
            }
        });

        assert!(eh.bucket_count() <= 2);
        assert!(eh.payload.iter().all(|v| v.l2_mass >= 0.0));
    }

    #[test]
    fn test_basic_insertion_and_query() {
        let mut eh = ExponentialHistogram::new(
            2,
            1000,
            EhBucketSketch::Hll(crate::HyperLogLog::<crate::Ertl>::default()),
        );

        eh.update(100, &DataInput::I64(1));

        assert_eq!(eh.bucket_count(), 1);
        assert_eq!(eh.min_time(), Some(100));
        assert_eq!(eh.max_time(), Some(100));
        assert!(eh.query_interval(100, 100).is_some());
    }
}
