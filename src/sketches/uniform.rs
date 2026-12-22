use crate::DataInput;

mod wire;

const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const MIX_MULTIPLIER_1: u64 = 0xBF58_476D_1CE4_E5B9;
const MIX_MULTIPLIER_2: u64 = 0x94D0_49BB_1331_11EB;

#[derive(Clone, Debug)]
struct SampleEntry {
    priority: u64,
    value: f64,
}

/// Bytes one sample slot holds.
pub(crate) const SAMPLE_ENTRY_BYTES: usize = size_of::<SampleEntry>();

impl SampleEntry {
    fn new(priority: u64, value: f64) -> Self {
        Self { priority, value }
    }
}

#[derive(Clone, Debug)]
pub struct UniformSampling {
    sample_rate: f64,
    total_seen: u64,
    rng_state: u64,
    entries: Vec<SampleEntry>,
}

impl UniformSampling {
    /// A sampler whose priorities are seeded from the OS.
    pub fn new(sample_rate: f64) -> Self {
        Self::with_seed(sample_rate, rand::random::<u64>())
    }

    pub fn with_seed(sample_rate: f64, seed: u64) -> Self {
        assert!(
            (0.0..=1.0).contains(&sample_rate) && sample_rate > 0.0,
            "uniform sampling rate must be within (0, 1]"
        );
        let init_state = if seed == 0 { GOLDEN_GAMMA } else { seed };
        Self {
            sample_rate,
            total_seen: 0,
            rng_state: init_state,
            entries: Vec::new(),
        }
    }

    pub fn sample_rate(&self) -> f64 {
        self.sample_rate
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn total_seen(&self) -> u64 {
        self.total_seen
    }

    /// Bytes this sampler holds: the struct and its entry slots.
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>() + self.entries.capacity() * size_of::<SampleEntry>()
    }

    pub fn samples(&self) -> Vec<f64> {
        crate::analytics::ops::add(2 * self.entries.len());
        self.entries.iter().map(|entry| entry.value).collect()
    }

    pub fn sample_at(&self, idx: usize) -> Option<f64> {
        self.entries.get(idx).map(|entry| entry.value)
    }

    pub fn update_input(&mut self, value: &DataInput<'_>) -> Result<(), &'static str> {
        match value {
            DataInput::I32(v) => {
                self.update(*v as f64);
                Ok(())
            }
            DataInput::I64(v) => {
                self.update(*v as f64);
                Ok(())
            }
            DataInput::U32(v) => {
                self.update(*v as f64);
                Ok(())
            }
            DataInput::U64(v) => {
                self.update(*v as f64);
                Ok(())
            }
            DataInput::F32(v) => {
                self.update(*v as f64);
                Ok(())
            }
            DataInput::F64(v) => {
                self.update(*v);
                Ok(())
            }
            _ => Err("UniformSampling only supports numeric inputs"),
        }
    }

    /// Keeps `value` exactly when its priority falls below `rate · 2^64`, so
    /// each update is kept independently with probability `rate`.
    pub fn update(&mut self, value: f64) {
        self.total_seen = self.total_seen.saturating_add(1);
        crate::analytics::ops::add(1);
        let priority = self.next_random();
        if Self::admits(priority, self.sample_rate) {
            self.insert_entry(SampleEntry::new(priority, value));
        }
    }

    /// Unions the two samples. Each side keeps every update with probability
    /// `rate`, so the union does the same for the combined stream, provided
    /// the two sides drew their priorities from different seeds.
    pub fn merge(&mut self, other: &UniformSampling) -> Result<(), &'static str> {
        if (self.sample_rate - other.sample_rate).abs() > f64::EPSILON {
            return Err("Cannot merge uniform samplers with different sampling rates");
        }
        let combined_seen = self.total_seen.saturating_add(other.total_seen);
        let both = self.entries.len() + other.entries.len();
        // Both counts read, every entry copied and sorted, the count written.
        crate::analytics::ops::add(3 + 2 * both);
        crate::analytics::ops::add_sort(both);
        let mut merged = Vec::with_capacity(self.entries.len() + other.entries.len());
        merged.extend(self.entries.iter().cloned());
        merged.extend(other.entries.iter().cloned());
        merged.sort_by_key(|a| a.priority);
        self.entries = merged;
        self.total_seen = combined_seen;
        self.mix_state(other.rng_state);
        Ok(())
    }

    /// Whether a draw of `priority` is kept at `rate`: below `rate · 2^64`.
    fn admits(priority: u64, rate: f64) -> bool {
        rate >= 1.0 || priority < (rate * 18_446_744_073_709_551_616.0) as u64
    }

    /// A seed for another sampler, drawn from this one's stream.
    pub(crate) fn split_seed(&mut self) -> u64 {
        self.next_random()
    }

    /// Restarts the priority stream at `seed`.
    pub(crate) fn reseed(&mut self, seed: u64) {
        self.rng_state = if seed == 0 { GOLDEN_GAMMA } else { seed };
    }

    fn insert_entry(&mut self, entry: SampleEntry) {
        let idx = match self.entries.binary_search_by(|probe| {
            crate::analytics::ops::add(1);
            probe.priority.cmp(&entry.priority)
        }) {
            Ok(position) | Err(position) => position,
        };
        // Each later entry shifts one slot, and the new one is written.
        crate::analytics::ops::add(2 * (self.entries.len() - idx) + 1);
        self.entries.insert(idx, entry);
    }

    fn next_random(&mut self) -> u64 {
        self.rng_state = self.rng_state.wrapping_add(GOLDEN_GAMMA);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(MIX_MULTIPLIER_1);
        z = (z ^ (z >> 27)).wrapping_mul(MIX_MULTIPLIER_2);
        z ^ (z >> 31)
    }

    fn mix_state(&mut self, other: u64) {
        let mixed = self.rng_state ^ other.rotate_left(19);
        self.rng_state = if mixed == 0 { GOLDEN_GAMMA } else { mixed };
    }
}

#[cfg(test)]
mod tests {
    use super::UniformSampling;

    /// A full-rate twin keeps every update in draw order; a rate `r` sampler
    /// from the same seed keeps exactly its leading draws.
    #[test]
    fn a_dropping_rate_keeps_a_prefix_of_the_full_rate_draws() {
        let mut full = UniformSampling::with_seed(1.0, 0xABC1);
        let mut part = UniformSampling::with_seed(0.4, 0xABC1);
        for value in 0..200 {
            full.update(value as f64);
            part.update(value as f64);
        }
        assert_eq!(full.len(), 200);
        assert_eq!((part.total_seen(), full.total_seen()), (200, 200));
        let kept = part.samples();
        assert_eq!(kept[..], full.samples()[..kept.len()]);
    }

    /// Every position of the stream is kept with probability `rate`, the
    /// first arrival as often as the last.
    #[test]
    fn every_position_is_kept_at_the_rate() {
        const TRIALS: u64 = 4_000;
        const N: usize = 10;
        let mut hits = [0u64; N];
        for trial in 0..TRIALS {
            let mut sampler = UniformSampling::with_seed(0.5, trial * 7_919 + 1);
            for value in 0..N {
                sampler.update(value as f64);
            }
            for value in sampler.samples() {
                hits[value as usize] += 1;
            }
        }
        let band = 4.0 * (0.25 / TRIALS as f64).sqrt();
        for (position, &hit) in hits.iter().enumerate() {
            let rate = hit as f64 / TRIALS as f64;
            assert!(
                (rate - 0.5).abs() <= band,
                "position {position} kept at {rate}"
            );
        }
    }

    #[test]
    fn samples_are_drawn_from_input_stream() {
        let mut sampler = UniformSampling::with_seed(0.25, 0xBEEFFACE);
        for value in 0..128 {
            sampler.update(value as f64);
        }
        assert_eq!(sampler.total_seen(), 128);
        for value in sampler.samples() {
            assert!(value.floor() == value);
            assert!((0.0..128.0).contains(&value));
        }
    }

    /// A merge holds both sides' samples and adds their stream lengths.
    #[test]
    fn merge_is_the_union_of_both_samples() {
        let mut left = UniformSampling::with_seed(0.2, 0xDEAD);
        for value in 0..64 {
            left.update(value as f64);
        }
        let mut right = UniformSampling::with_seed(0.2, 0xBEEF);
        for value in 100..200 {
            right.update(value as f64);
        }
        let mut combined = left.clone();
        combined.merge(&right).unwrap();
        assert_eq!(
            combined.total_seen(),
            left.total_seen() + right.total_seen()
        );
        let mut want = left.samples();
        want.extend(right.samples());
        want.sort_by(f64::total_cmp);
        let mut got = combined.samples();
        got.sort_by(f64::total_cmp);
        assert_eq!(got, want);
    }

    /// Two samplers built with `new` draw different priorities.
    #[test]
    fn new_samplers_draw_apart() {
        let mut a = UniformSampling::new(0.5);
        let mut b = UniformSampling::new(0.5);
        for value in 0..64 {
            a.update(value as f64);
            b.update(value as f64);
        }
        assert_ne!(a.samples(), b.samples());
    }

    #[test]
    fn merge_rejects_different_rates() {
        let mut left = UniformSampling::with_seed(0.1, 0x1);
        left.update(1.0);
        let mut right = UniformSampling::with_seed(0.2, 0x2);
        right.update(2.0);
        assert!(left.merge(&right).is_err());
    }

    #[test]
    fn sample_access_is_stable() {
        let mut sampler = UniformSampling::with_seed(0.5, 0xFACEFACE);
        for value in 0..20 {
            sampler.update(value as f64);
        }
        let snapshot = sampler.samples();
        for (idx, expected) in snapshot.iter().enumerate() {
            let value = sampler.sample_at(idx).expect("sample exists");
            assert_eq!(value, *expected);
        }
    }
}
