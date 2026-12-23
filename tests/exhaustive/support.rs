//! The enumerations the laws share.

use asap_sketchlib::{DataInput, MatrixHash, OwnedDataInput, SketchHasher};
use std::cell::RefCell;

/// Keys and hash seeds a [`TableHasher`] table has room for.
const KEYS: usize = 8;
const SEEDS: usize = 8;

thread_local!(static TABLE: RefCell<[u64; KEYS * SEEDS]> = const { RefCell::new([0; KEYS * SEEDS]) });

/// Reads the hash of `U64` key `k` under seed `s` from this thread's table.
#[derive(Clone, Debug, Default)]
pub struct TableHasher;

fn lookup(seed: usize, key: &DataInput) -> u64 {
    let DataInput::U64(key) = key else {
        panic!("the table holds U64 keys, got {key:?}")
    };
    TABLE.with_borrow(|table| table[seed * KEYS + *key as usize])
}

fn lookup_owned(seed: usize, key: &OwnedDataInput) -> u64 {
    lookup(seed, &key.as_data_input())
}

impl SketchHasher for TableHasher {
    type HashType = MatrixHash;

    fn hash64_seeded(seed: usize, key: &DataInput) -> u64 {
        lookup(seed, key)
    }
    fn hash128_seeded(seed: usize, key: &DataInput) -> u128 {
        lookup(seed, key).into()
    }
    fn hash64_seeded_owned(seed: usize, key: &OwnedDataInput) -> u64 {
        lookup_owned(seed, key)
    }
    fn hash128_seeded_owned(seed: usize, key: &OwnedDataInput) -> u128 {
        lookup_owned(seed, key).into()
    }
    fn hash_for_matrix_seeded(seed: usize, _: usize, _: usize, key: &DataInput) -> MatrixHash {
        MatrixHash::Packed64(lookup(seed, key))
    }
}

/// Runs `visit` once per assignment of `words` to every (seed, key) pair, and
/// returns how many assignments that is.
pub fn each_hash(seeds: usize, keys: usize, words: &[u64], mut visit: impl FnMut()) -> u64 {
    let mut total = 0;
    each_tuple(words.len(), seeds * keys, |picks| {
        TABLE.with_borrow_mut(|table| {
            for (slot, &pick) in picks.iter().enumerate() {
                table[slot / keys * KEYS + slot % keys] = words[pick];
            }
        });
        visit();
        total += 1;
    });
    total
}

/// Regular-path hash words: one per column.
pub fn columns(cols: usize) -> Vec<u64> {
    (0..cols as u64).collect()
}

/// Regular-path hash words: one per column and sign, the sign in the top bit.
pub fn signed_columns(cols: usize) -> Vec<u64> {
    (0..cols as u64).flat_map(|c| [c, c | 1 << 63]).collect()
}

/// Fast-path hash words: one per column in every row and, if `signed`, sign in
/// every row. Row `r` reads its column at bit `r * log2(cols)` and its sign at
/// bit `63 - r`.
pub fn packed_rows(rows: usize, cols: usize, signed: bool) -> Vec<u64> {
    assert!(cols.is_power_of_two());
    let low = rows * cols.ilog2() as usize;
    let signs = if signed { rows } else { 0 };
    (0..1u64 << (low + signs))
        .map(|x| {
            let sign_bits = if signed { x >> low << (64 - rows) } else { 0 };
            sign_bits | (x & ((1 << low) - 1))
        })
        .collect()
}

/// Every tuple of `len` picks out of `0..symbols`.
pub fn each_tuple(symbols: usize, len: usize, mut visit: impl FnMut(&[usize])) {
    let mut tuple = vec![0; len];
    loop {
        visit(&tuple);
        let Some(i) = tuple.iter().position(|&x| x + 1 < symbols) else {
            return;
        };
        tuple[..i].fill(0);
        tuple[i] += 1;
    }
}

/// Every stream of at most `max_len` arrivals over the keys `0..symbols`.
pub fn each_stream(symbols: usize, max_len: usize, mut visit: impl FnMut(&[usize])) {
    for len in 0..=max_len {
        each_tuple(symbols, len, &mut visit);
    }
}

/// Every order of `0..n`.
pub fn permutations(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![vec![]];
    }
    let mut out = Vec::new();
    for shorter in permutations(n - 1) {
        for at in 0..n {
            let mut order = shorter.clone();
            order.insert(at, n - 1);
            out.push(order);
        }
    }
    out
}

/// Arrivals of `key` in `stream`.
pub fn count_of(stream: &[usize], key: usize) -> u64 {
    stream.iter().filter(|&&x| x == key).count() as u64
}
