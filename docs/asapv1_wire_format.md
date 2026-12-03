# ASAPv1 Wire Format: Design Doc

## What this is

ASAPv1 is ProjectASAP's self-describing binary format to serialize sketches in `asap_sketchlib`.
It fixes the exact bytes written when a sketch (HyperLogLog, Count-Min, and so on) is saved or shipped, so any process or language (Rust today, Go next) can decode it, confirm it was hashed compatibly, and merge or query it.
This doc describes that byte layout at a high level; the byte-exact encoding rules live in Section 4, and the implementation notes (decoder validation, converting an in-memory sketch) live in Section 5.

## Which parts to read

If the doc feels long, these sections carry the key points:

- [**Section 1, Envelope**](#section-1-envelope): the Layout table.
- [**Section 2, Metadata**](#section-2-metadata): the fields table, the hash-spec table, the structural-params table.
- [**Section 3, Payload**](#section-3-payload): one subsection per kind_id, in registry order. The HLL, Count-Min and KLL payloads are the smallest worked examples.

## Terms

- **Envelope**: the header that wraps the metadata and payload (`magic | version | kind_id | length-prefixes`). Sketch-agnostic framing; it is not the whole binary.
- **Metadata**: the descriptor (msgpack map) holding the hash spec (how the sketch was hashed) plus the structural params needed to read the payload.
- **Payload**: the sketch's raw state (registers, counters, and so on), a positional msgpack array. The per-sketch-authored part.
- **kind / kind_id**: an id naming the algorithm (e.g. `0x02 0x00` = Count-Min); 2 bytes today, extendable to more since `kind_id_len` is a byte. The registry maps id to name to payload shape.
- **Hash profile**: the identified set of hash constants (algorithm, seeds, seed indices) a sketch was built with, carried in the metadata so the bytes are truthful (`HashProfile` trait in Rust).
- **seed_list**: the array of hash seeds, carried inline in every sketch's metadata so the bytes self-describe the hash with no registry lookup.
- **wire-eligible**: a sketch config the format can serialize. The wire covers a fixed subset of the freer in-memory types; a config outside that subset is converted to a covered one first (Section 3.2, Section 5).

## Status

- **Implemented (Rust).** Every kind_id the Section 1 registry marks *implemented* serializes through the shared `asapv1::envelope` module per this spec: HLL (three estimators) with the Classic and Ertl-MLE deltas (`HyperLogLogDelta`), Count-Min with its delta (`CountMinSketchDelta`), CountMinSketchWithHeap with its delta (`CountMinSketchWithHeapDelta`), Count Sketch with its delta (`sketches::CountSketchDelta`), CountSketchWithHeap with its delta (`CountSketchWithHeapDelta`), DDSketch with its delta (`DdSketchDelta`), KLL (compact + dynamic), Hydra (five counter variants), Elastic, Coco, UniformSampling, KMV, UnivMon, Two-tier UnivMon, ExponentialHistogram, EhBucketSketch, Bloom, Space-Saving, CountSketchWithL2Norm, UnivMon-Q, CountMinSketchWithSpaceSaving, CountSketchWithSpaceSaving, and SetAggregator with its delta (`SetAggregatorDelta`).
- **Self-describing.** The hash-spec metadata is derived from the hasher's `HashProfile` (read live, never hardcoded), so the bytes truthfully describe how a sketch was hashed; custom hash profiles are supported (Section 2).
- **Byte-level encoding** is pinned in Section 4; the resolved decisions are summarized at the end.
- **`sketchlib-go`** is aligned separately (see Cross-language contract).

## Layering

| Layer | Scope | Self-describing? | Owner | Changes when |
| ------- | ------- | ------------------ | ------- | -------------- |
| **Envelope** | frame | yes | one shared module | the framing changes (rare) |
| **Metadata** | descriptor (hash spec + structural params) | yes | one shared module | the hash profile or a sketch's params change |
| **Payload** | one per sketch | **no** | each sketch | that sketch's raw encoding changes |

Every serialized sketch carries its own envelope, metadata, and payload.
What differs is **who authors each part**: the envelope framing and the metadata schema are shared and sketch-agnostic (one module, identical across all sketches), while the payload layout is defined per sketch.
Values still vary per sketch: each blob carries its own precision, rows/cols, register bytes, and so on.

```text
+-------------------------------+
| Envelope | Metadata | Payload |
+-------------------------------+
```

### Guiding principle

In the byte stream, `kind_id` and `metadata` come **before** the `payload`.
By the time the decoder reaches the payload it already knows both, and together they fix the payload's structure completely.
So the payload carries **raw state only**: no field names, no tag that `kind_id` or the metadata already carries, no derived quantities.
If a payload looks complicated, either the sketch genuinely has that much state, or something derivable/redundant leaked in and should be removed.

### Structure

A serialized sketch is one envelope, then one metadata, then one payload.

The diagram fixes the framing, which every kind shares. Its four `PAYLOAD` branches are **four examples, not the whole set**: Section 3 carries one subsection per kind_id, and the Section 1 registry is the complete list.

```mermaid
erDiagram
    SerializedSketch {
        bytes envelope "1st, framing"
        msgpack_map metadata "2nd, descriptor"
        msgpack_array payload "3rd, raw state"
    }
    SerializedSketch ||--|| ENVELOPE : carries-one
    SerializedSketch ||--|| METADATA : carries-one
    SerializedSketch ||--|| PAYLOAD : carries-one
    PAYLOAD ||--o| HLL_PAYLOAD : example-kind-0x0101-0x0102
    PAYLOAD ||--o| HLL_HIP_PAYLOAD : example-kind-0x0104
    PAYLOAD ||--o| COUNTMIN_PAYLOAD : example-kind-0x0200
    PAYLOAD ||--o| KLL_PAYLOAD : example-kind-0x0600-0x0601
    ENVELOPE {
        bytes magic
        u8 version
        u8 kind_id_len
        bytes kind_id
        u32be metadata_len
        u32be payload_len
    }
    METADATA {
        u8 metadata_version
        string hash_profile_id
        string hash_algorithm
        string seed_derivation
        string input_encoding
        array seed_list
        u32 seed_index "hash-spec group, per-sketch; absent for a non-hashing sketch and for a fixed algorithmic index"
        mixed structural_params "structural group, per-sketch: precision(HLL); rows+cols+counter_type+mode(CMS); k+m+item_type(KLL); one set per kind, Section 2"
    }
    PAYLOAD {
        msgpack_array raw_state
    }
    HLL_PAYLOAD {
        bin registers
    }
    HLL_HIP_PAYLOAD {
        bin registers
        f64 hip_est
    }
    COUNTMIN_PAYLOAD {
        array counts
    }
    KLL_PAYLOAD {
        array levels
        array items
        array coin
    }
```

---

## Section 1: Envelope

A flat, sketch-agnostic frame.
It answers, with zero knowledge of the sketch: *is this ours?* (magic), *how do I parse the frame?* (version), *what algorithm?* (kind_id).
The envelope is essentially **constant** across sketches; only `kind_id` and the two length fields differ.

### Layout

```md
[ magic:6 | version:u8 | kind_id_len:u8 | kind_id:bytes
          | metadata_len:u32_be | payload_len:u32_be
          | metadata:msgpack | payload:msgpack ]
```

| Field | Type | Value / range | Notes |
| ------- | ------ | --------------- | ------- |
| `magic` | 6 bytes | `41 53 41 50 76 31` = `b"ASAPv1"` | fixed sentinel |
| `version` | u8 | `0x01` | envelope layout version; this doc = `0x01` |
| `kind_id_len` | u8 | `2` today (<=255) | length of `kind_id` |
| `kind_id` | bytes | see registry | which algorithm |
| `metadata_len` | u32 be | varies | byte length of the metadata block |
| `payload_len` | u32 be | varies | byte length of the payload |
| `metadata` | msgpack map | varies | Section 2 |
| `payload` | msgpack array | varies | Section 3 |

**`payload_len`** makes the envelope a self-delimiting record (needed to ever place a sketch inside a larger container).
`metadata_len` is variable only because the metadata is a variable-length msgpack map (Section 2); the length fields are pure framing and do not depend on the sketch.

### The `kind_id` scheme

#### Design choice: `kind_id` refers to **algorithm level**

Count-Min is **one** kind_id: its counter type (i64/f64) and mode (fast/regular) live in the metadata, so the id stays the same across them.
Classic and Ertl-MLE have byte-identical payloads but are separate ids because `kind_id` also selects the *estimator* to apply.

#### Design choice: a numeric `kind_id` (string form left open)

The wire carries the compact `kind_id` and resolves the algorithm name through the registry below; it does not encode a raw string like `"HyperLogLog-Classic"`.
The registry is the single place that maps id to name; the door is left open to switch to a string scheme later if it ever earns its keep.

#### `kind_id` structure

Today `kind_id` is `[family, variant]` and names the sketch's **algorithm** (its parameters live in the metadata):

- **family** (byte 1) picks the sketch type: `0x01` = HLL, `0x02` = Count-Min, and so on.
- **variant** (byte 2) picks the algorithm within that family; for HLL, Classic vs Ertl-MLE vs HIP. Its top bit marks a delta: variant `0x80 | v` is the delta of state variant `v` (§3.22, §3.23), so state variants are `0x00`-`0x7f`.

**Allocation rules:**

- `kind_id` is **variable-length** (`kind_id_len` is a u8), so the id space is effectively unbounded; it can keep growing forever, and we will never run out.
- A `kind_id` is **allocated once and never recycled.** When an algorithm is retired, its id stays reserved permanently; reusing a retired number would make a new decoder silently misread old bytes.
- A **new incompatible payload encoding gets a new `kind_id`** (Q-VER: versioning lives in the id, which keeps payloads minimal; the payload has no version field of its own).

### kind_id registry (single source of truth, mirrored verbatim in `sketchlib-go`)

The **family** bytes match `sketchlib-go`'s `wire/asapmsgpack/magic_ids.go` verbatim; `0x0a`+ are new allocations for sketches in [`apis.md`](./apis.md) that Go has not assigned yet.
Rows marked *implemented* or *designed* have a Section 3 payload; every other row is a reservation with payload **TBD**.

A family carries one variant sub-id per algorithm being built under it — HLL's estimators, KLL's two forms, Hydra's counter types — and the rest of each family's variant range stays reserved until a concrete combination is taken up.

This registry is the master list of algorithms still to design payloads for, and of the ids no algorithm may take.

| kind_id | Sketch | Algorithm / variant | Payload | Status |
| --------- | -------- | --------- | --------- | -------- |
| `0x01 0x00` | HLL | Unspecified | - | reserved |
| `0x01 0x01` | HLL | Classic ("Regular") | Section 3.1 | implemented |
| `0x01 0x02` | HLL | Ertl-MLE ("Datafusion") | Section 3.1 | implemented |
| `0x01 0x03` | HLL | HIP with `hip_kxq0` / `hip_kxq1` | Section 3.1 | retired: decoded (`hip_kxq0` / `hip_kxq1` dropped), never encoded |
| `0x01 0x04` | HLL | HIP | Section 3.1 | implemented |
| `0x01 0x05` | HLL | Classic, sparse phase (exact hash set) | Section 3.1 | implemented (Rust) |
| `0x01 0x81` | HLL | Classic delta | Section 3.23 | implemented |
| `0x01 0x82` | HLL | Ertl-MLE delta | Section 3.23 | implemented |
| `0x02 0x00` | Count-Min | Count-Min | Section 3.2 | implemented |
| `0x02 0x80` | Count-Min | Count-Min delta | Section 3.23 | implemented |
| `0x03 0x00` | Count-Min-with-heap (CountMinSketchWithHeap) | Count-Min + top-k heap | Section 3.7 | implemented |
| `0x03 0x80` | Count-Min-with-heap (CountMinSketchWithHeap) | CountMinSketchWithHeap delta | Section 3.23 | implemented |
| `0x04 0x00` | Count Sketch | Count Sketch | Section 3.6 | implemented |
| `0x04 0x80` | Count Sketch | Count Sketch delta | Section 3.23 | implemented |
| `0x05 0x00` | DDSketch | Logarithmic bucket stores with `sum` / `min` / `max` | Section 3.8 | retired: decoded (scalars dropped), never encoded |
| `0x05 0x01` | DDSketch | Logarithmic bucket stores | Section 3.8 | implemented |
| `0x05 0x80` | DDSketch | DDSketch delta of `0x05 0x00` | Section 3.23 | retired: decoded, never encoded |
| `0x05 0x81` | DDSketch | DDSketch delta | Section 3.23 | implemented |
| `0x06 0x00` | KLL | Compact | Section 3.3 | implemented |
| `0x06 0x01` | KLL dynamic | Dynamic | Section 3.3 | implemented |
| `0x07 0x00` | Hydra | KLL counter | Section 3.9 | implemented |
| `0x07 0x01` | Hydra | Count-Min counter | Section 3.9 | implemented |
| `0x07 0x02` | Hydra | Count Sketch counter | Section 3.9 | implemented |
| `0x07 0x03` | Hydra | HyperLogLog counter | Section 3.9 | implemented |
| `0x07 0x04` | Hydra | UnivMon counter, cells carrying `l2` | Section 3.9 | retired: decoded, `l2` dropped; never encoded |
| `0x07 0x05` | Hydra | UnivMon counter | Section 3.9 | implemented |
| `0x08 0x00` | SetAggregator | Exact string set | Section 3.21 | implemented |
| `0x08 0x80` | SetAggregator | SetAggregator delta | Section 3.22 | implemented |
| `0x09 0x00` | - | - | TBD | retired / permanently reserved, never reassign |
| `0x0a 0x00` | Count-Sketch-with-heap (CountSketchWithHeap) | Count Sketch + top-k heap | Section 3.10 | implemented |
| `0x0a 0x80` | Count-Sketch-with-heap (CountSketchWithHeap) | CountSketchWithHeap delta | Section 3.23 | implemented |
| `0x0b 0x00` | Elastic | Heavy/light | Section 3.11 | implemented |
| `0x0c 0x00` | Coco | CocoSketch | Section 3.12 | implemented |
| `0x0d 0x00` | UniformSampling (`Unstable`) | Priority sampling | Section 3.13 | implemented |
| `0x0e 0x00` | KMV (`Unstable`) | k-minimum-values | Section 3.14 | implemented |
| `0x0f 0x00` | HashSketchEnsemble | - | TBD | reserved / not designed |
| `0x10 0x00` | UnivMon | Pyramid carrying `l2` | Section 3.15 | retired: decoded, `l2` dropped; never encoded |
| `0x10 0x01` | UnivMon | Pyramid | Section 3.15 | implemented |
| `0x10 0x02` | UnivMon | Pyramid whose rows span several key hashes | Section 3.15 | implemented |
| `0x11 0x00` | Two-tier UnivMon (`UnivMonTwoTier`) | Two-tier pyramid carrying `l2` | Section 3.16 | retired: decoded, `l2` dropped; never encoded |
| `0x11 0x01` | Two-tier UnivMon (`UnivMonTwoTier`) | Two-tier pyramid | Section 3.16 | implemented |
| `0x12 0x00` | NitroBatch | - | TBD | reserved / not designed |
| `0x13 0x00` | ExponentialHistogram | Sliding window over sketch buckets | Section 3.17 | implemented |
| `0x14 0x00` | EhBucketSketch | Nested-sketch union | Section 3.18 | implemented |
| `0x15 0x00` | ExponentialHistogramUnivMon (`Unstable`) | - | TBD | reserved / not designed |
| `0x16 0x00` | OctoSketch | - | TBD | reserved / not designed |
| `0x17 0x00` | Bloom | Partitioned, with the `inserted` counter | Section 3.4 | retired: decoded (counter dropped), never encoded |
| `0x17 0x01` | Bloom | Partitioned | Section 3.4 | implemented |
| `0x18 0x00` | Space-Saving | Stream-Summary with `total` | Section 3.5 | retired: decoded (`total` dropped), never encoded |
| `0x18 0x01` | Space-Saving | Stream-Summary | Section 3.5 | implemented |
| `0x19 0x00` | Count-Sketch-with-L2-norm (`CountSketchWithL2Norm`) | Count Sketch carrying its L2 accumulators | Section 3.19 | retired: decoded, `l2` dropped; never encoded |
| `0x19 0x01` | Count-Sketch-with-L2-norm (`CountSketchWithL2Norm`) | Count Sketch counters (L2 recomputed) | Section 3.19 | implemented |
| `0x1a 0x00` | UnivMon-Q (`UnivMonQ`) | Quantile pyramid | Section 3.20 | implemented |
| `0x1b 0x00` | CountMinSketchFold | - | TBD | reserved / not designed |
| `0x1c 0x00` | CountSketchFold | - | TBD | reserved / not designed |
| `0x1d 0x00` | - | - | TBD | retired / permanently reserved, never reassign |
| `0x1e 0x00` | Count-Min-with-Space-Saving (CountMinSketchWithSpaceSaving, `Unstable`) | Count-Min + Space-Saving candidates with `total` | Section 3.24 | retired: decoded (`total` dropped), never encoded |
| `0x1e 0x01` | Count-Min-with-Space-Saving (CountMinSketchWithSpaceSaving, `Unstable`) | Count-Min + Space-Saving candidates | Section 3.24 | implemented |
| `0x1f 0x00` | Count-Sketch-with-Space-Saving (CountSketchWithSpaceSaving, `Unstable`) | Count Sketch + Space-Saving candidates with `total` | Section 3.25 | retired: decoded (`total` dropped), never encoded |
| `0x1f 0x01` | Count-Sketch-with-Space-Saving (CountSketchWithSpaceSaving, `Unstable`) | Count Sketch + Space-Saving candidates | Section 3.25 | implemented |

**Mapping notes** (mismatches between `apis.md` and Go's `magic_ids.go`):

- **CountMinSketchWithHeap vs CountSketchWithHeap.** Go's `MagicCountMinSketchWithHeap` (`0x03`) is the Count-*Min*-with-heap sketch (`apis.md` to CountMinSketchWithHeap). The Count-*Sketch*-with-heap sketch (`apis.md` to CountSketchWithHeap) is a distinct family and gets a fresh byte (`0x0a`), separate from `0x03`.
- **Hydra.** `apis.md` lists the "Hydra" framework; Go's only Hydra id is `MagicHydraKLLSketch` (`0x07`), so Hydra maps here to the `0x07` family. Each base sketch under Hydra has its own variant: `0x07 0x00` KLL, `0x07 0x01` Count-Min, `0x07 0x02` Count Sketch, `0x07 0x03` HyperLogLog, `0x07 0x05` UnivMon. `0x07 0x04` was the UnivMon counter while its cells carried each layer's `l2`; it is retired (Q-VER), and since the variant byte is the only version Hydra has, the new cell payload took the next free variant, `0x07 0x05`. `0x07 0x06`-`0x07 0x7f` are **reserved for Hydra over further base sketches**; a concrete variant is allocated when that combination's payload is designed.
- **SetAggregator / SetAggregatorDelta** (`0x08 0x00` / `0x08 0x80`) are exact string sets, not sketches, so `apis.md` does not list them.
- **`0x19`-`0x1c`, `0x1e`-`0x1f`.** CountSketchWithL2Norm, UnivMon-Q, CountMinSketchFold, CountSketchFold, CountMinSketchWithSpaceSaving and CountSketchWithSpaceSaving have no counterpart in Go's `magic_ids.go`; their family bytes are allocated here first, and Go mirrors them from this registry.
- **`Unstable`** rows mirror the `Unstable` status those sketches carry in `apis.md`. The kind_id is permanent either way; the payload and the sketch API may still change, and a change to the payload takes a new id (Q-VER).

### Decoder rules

1. `len >= 6+1+1+0+4+4` before reading anything, then `len >= 6+1+1+kind_id_len+4+4` before reading the length fields, then `len >= 6+1+1+kind_id_len+4+4+metadata_len+payload_len`. The metadata map fills exactly `metadata_len` bytes and the payload array exactly `payload_len` bytes; bytes after the payload are ignored.
2. `magic` matches, else reject.
3. `version` is known, else reject (no best-effort parse).
4. Read `kind_id`; the per-sketch decoder rejects any `kind_id` it does not own.
5. Read `metadata`; validate it against the target type's profile (Section 5, Validation).
6. Cross-check metadata against `kind_id` and the payload, so structural params stay consistent (Section 5, Validation).
7. Hand the payload to the per-sketch payload decoder.
8. Fail **closed** on any inconsistency; never merge or query a sketch whose hash spec did not validate.

> Implementation note: the shared envelope module (`src/asapv1/envelope.rs`) owns rules 1-3 and the byte framing (`encode` / `split`); it is sketch-agnostic and does not know the registry.
> Rule 4 (and metadata/kind_id validation) happens in each sketch's decoder, which checks the `kind_id` against the ones it owns.
> `peek_kind_id` checks rules 2-3 and the length checks of rule 1, not that each block is filled exactly, then returns the `kind_id` bytes; otherwise it fails.

---

## Section 2: Metadata

The **descriptor**: the configuration of a sketch algorithm.
Two groups of fields:

- **Hash spec**: how keys were hashed (so two sketches can be checked mergeable and a query key hashed the same way). Profile-derived.
- **Structural params**: parameters that shape the payload (HLL precision, CMS counter type, CMS mode). Per-sketch, per-algorithm.

**Simple rule:** anything you configure when creating a sketch goes in the metadata.

### Encoding: msgpack **map** keyed by field name

- Metadata is a **msgpack map**, so a consumer reads fields by name (`"hash_profile_id"`) with no positional guesswork.
- The schema is fixed and closed: **each sketch has its own fixed metadata schema** (in Rust, one struct per sketch with `#[serde(deny_unknown_fields)]`).
- The field *set* differs per sketch: HLL carries `precision` + `canonical_seed_index`; Count-Min carries `rows`, `cols`, `counter_type`, `mode` + `matrix_seed_index`.
- Within a given sketch **every field is required** except KLL's `compaction_seed` and `admission_rate`: a missing key, or an unexpected extra key, is **rejected (fail closed)**, never silently defaulted or skipped.
- **`seed_list` is inlined**, so the bytes self-describe the hash; a consumer reads the exact seeds straight from the binary, with no registry. (It costs ~130 bytes; resolving seeds from `hash_profile_id` via a registry is a v2 space optimization.)

### Fields

The metadata map opens with `metadata_version`, then carries **two groups** of fields in this order: Hash spec first, then Structural params. A sampled state closes the map with [`admission_rate`](#admission-rate-admission_rate).

| Group | Role | Fields |
| ----- | ---- | ------ |
| **`metadata_version`** | schema version of the metadata block | `metadata_version`, first key of **every** kind's map without exception |
| **Hash spec** | how keys were hashed (check mergeability + re-hash a query key) | `hash_profile_id`, `hash_algorithm`, `seed_derivation`, `input_encoding`, `seed_list`, + the seed index(es) it uses |
| **Structural params** | parameters that shape the payload | one fixed set per kind: `precision` (HLL); `rows`, `cols`, `counter_type`, `mode` (Count-Min); `k`, `m`, `item_type`, optional `compaction_seed` (KLL); and so on through the registry |

`metadata_version` is listed in the hash-spec table below because it is written first and the hash-spec keys follow it, **not** because it belongs to that group. It is universal: a kind that omits the hash-spec group still carries it.

The two tables below are the field-by-field detail of each group.

> **Non-hashing sketches omit the hash-spec group entirely** (Q-KLL, generalized as Q-NOHASH). The hash spec answers "how were keys hashed"; a sketch that does not hash its inputs has no truthful answer. Seven kinds are in this class: **KLL** (§3.3), **DDSketch** (§3.8) and **UniformSampling** (§3.13), none of which hashes its inputs at all; **ExponentialHistogram** (§3.17) and **EhBucketSketch** (§3.18), whose hashing all belongs to the sketch nested inside them; and **SetAggregator** (§3.21) and **SetAggregatorDelta** (§3.22), which carry their members verbatim. Each drops the six hash-spec keys and the seed index, keeps `metadata_version`, and has a metadata schema that is not built from a `HashProfile` the way HLL's and Count-Min's are. KLL is the worked example: comparison-based — it orders raw numeric values with `total_cmp` and never invokes a hasher — so its map is `metadata_version`, `k`, `m`, `item_type`, and an optional `compaction_seed`. A consumer that does not use it (including Go) MUST still preserve it verbatim on re-encode so the bytes round-trip identically.

**Hash spec**

| Key | Type | Required | Meaning |
| ------- | ------ | -------- | --------- |
| `metadata_version` | u8 | yes | schema version of *this block* (`1`). Independent of envelope `version`. |
| `hash_profile_id` | string | yes | stable global id `"projectasap.xxh3.seedlist.v1"`; authoritative |
| `hash_algorithm` | string | yes | `"xxh3_64_128"` |
| `seed_derivation` | string | yes | `"seed_list_index_scaled"` |
| `input_encoding` | string | yes | `"projectasap.input.v1"` |
| `seed_list` | `array<u64>` | **yes (inlined)** | the 20 seeds, carried inline so the bytes self-describe the hash |
| `canonical_seed_index` | u32 | **per-sketch** | index into `seed_list` (`5`); HLL, KMV and Hydra's HLL counter use it |
| `matrix_seed_index` | u32 | **per-sketch** | `0`; Count-Min, Count Sketch, CountMinSketchWithHeap, CountSketchWithHeap, CountMinSketchWithSpaceSaving, CountSketchWithSpaceSaving, Bloom, Elastic and Hydra's matrix counters use it |

These two are the only seed-index keys, because `HashProfile` declares exactly two seed-index constants — `CANONICAL_SEED_INDEX` and `MATRIX_SEED_INDEX` — and a sketch's key is derived from one of them.

**A sketch carries a seed-index key only for a hash whose index it reads off the profile.** An index fixed by the algorithm gets no key: Space-Saving and the summaries of CountMinSketchWithSpaceSaving and CountSketchWithSpaceSaving hash at `0`, Coco hashes array `i` at index `i`, Elastic's heavy table hashes at the canonical index, Hydra fans a record out at `HYDRA_SEED_INDEX`, and the UnivMon family finds a bottom layer at `UNIVMON_BOTTOM_LAYER_SEED_INDEX`. No key would describe those truthfully, and a field that can be wrong is worse than none. A sketch that mixes the two carries a key for the profile-derived hash alone: Elastic carries `matrix_seed_index` for its inlined light Count-Min and nothing for its heavy table.

**Structural params**

| Key | Type | Applies to | Meaning |
| ------- | ------ | -------- | --------- |
| `precision` | u8 | HLL | `12` / `14` / `16`; register count = `2^precision` |
| `rows` | u32 | Count-Min, Count Sketch, CountMinSketchWithHeap, CountSketchWithHeap, CountMinSketchWithSpaceSaving, CountSketchWithSpaceSaving, Bloom, Coco, CountSketchWithL2Norm, Hydra, UnivMon, UnivMon-Q | matrix depth; for Bloom the number of slices; for Coco the arrays an insert scans; for Hydra the grid depth |
| `cols` | u32 | Count-Min, Count Sketch, CountMinSketchWithHeap, CountSketchWithHeap, CountMinSketchWithSpaceSaving, CountSketchWithSpaceSaving, Bloom, Coco, CountSketchWithL2Norm, Hydra, UnivMon | matrix width; for Bloom the bits per slice; for Coco the buckets per array; for Hydra the grid width |
| `counter_type` | string | Count-Min, CountMinSketchWithHeap, CountMinSketchWithSpaceSaving | `"i32"`, `"i64"` or `"f64"`; element type of `counts`, never widened |
| `counter_type` | string | Count Sketch, CountSketchWithHeap, CountSketchWithSpaceSaving | `"i32"`, `"i64"` or `"f64"`; signed cells, never widened |
| `counter_type` | string | UnivMon-Q | `"i32"` or `"i64"`; signed cells. Names a **runtime** counter width rather than a Rust type parameter, so it is echoed back rather than pinned and a relabel between the two widths decodes (§3.20, rule 2) |
| `mode` | string | Count-Min, CountMinSketchWithHeap, CountMinSketchWithSpaceSaving, Bloom | `"fast"` or `"regular"`; the key-to-column derivation |
| `mode` | string | Count Sketch, CountSketchWithHeap, CountSketchWithSpaceSaving | `"fast"` or `"regular"`; the key-to-column derivation **and the sign derivation** — the two paths take the `±` from different bits (§3.6) |
| `k` | u32 | KLL | compactor capacity (accuracy parameter) |
| `k` | u32 | KMV, ExponentialHistogram | a retention bound: the digests kept, or the histogram's merge parameter |
| `heap_size` | u32 | CountMinSketchWithHeap, CountSketchWithHeap, UnivMon, Two-tier UnivMon, UnivMon-Q | entries a heap keeps: the top-k heap, each layer's heap, or each layer's candidate table |
| `layers` | u32 | UnivMon, Two-tier UnivMon, UnivMon-Q | number of layers |
| `m` | u32 | KLL | minimum level capacity |
| `item_type` | string | KLL | `"f64"` or `"i64"`; element type of `items` |
| `item_type` | string | UniformSampling | `"f64"`; element type of `values` |
| `capacity` | u32 | Space-Saving, CountMinSketchWithSpaceSaving, CountSketchWithSpaceSaving | monitored-counter budget |
| `key_type` | string | Space-Saving, CountMinSketchWithHeap, CountSketchWithHeap, CountMinSketchWithSpaceSaving, CountSketchWithSpaceSaving, UnivMon, Two-tier UnivMon | exact `OwnedDataInput` variant of `keys`, never widened (Section 3.5) |
| `seed_index` | u32 | CountSketchWithL2Norm, UnivMon-Q | a per-instance seed offset the caller chose; a structural param, not a profile constant |
| `alpha` | f64 | DDSketch | relative accuracy, in `(0, 1)`; every bucket index derives from it |
| `sample_rate` | f64 | UniformSampling | the construction rate, in `(0, 1]` |
| `schema` | array | Hydra | the key-column labels; the escaped forms are rebuilt from them |
| `window` | u64 | ExponentialHistogram | the sliding window's span |
| `compaction_seed` | u64 | KLL | **optional**; present only when the sketch carries one, else the key is omitted. Compact KLL only (`KllDynamic` never emits it). |

The names above are the ones more than one kind shares. **Each kind's full structural-param set, in its canonical wire order, is in that kind's Section 3 subsection** — including the params no other kind uses and the prefixed forms a kind gives an inlined sub-sketch's: Elastic's `heavy_buckets` / `light_rows` / `light_cols` / `light_counter_type` / `light_mode` (§3.11); Hydra's `cell_*` (§3.9); Two-tier UnivMon's `elephant_layers` / `elephant_rows` / `elephant_cols` / `mouse_rows` / `mouse_cols` (§3.16); and UnivMon-Q's `top_layer_cols` / `cols_halving_period` / `ordered_samples` (§3.20).

Count-Min's matrix dimensions are **configuration** (they shape the payload, like HLL's `precision`), so per the config-to-metadata rule they live here.
Count-Min's canonical structural-param order is `... matrix_seed_index, rows, cols, counter_type, mode`; this is the wire contract and Go must mirror it verbatim.

### Admission rate (`admission_rate`)

`admission_rate` is an optional f64 `p`. The producer admits each update with probability `p`; the payload holds the admitted updates alone, unweighted. The key is written only when `p < 1`; an absent key means `p = 1`. A state whose counters already carry a `1/p` weight carries no key.

Only these kinds carry it. A consumer multiplies these estimates by `1/p` and reads every other unchanged:

| Kind | Rescaled by `1/p` |
| ---- | ----------------- |
| HLL | cardinality |
| Count-Min | a key's frequency; a row's total |
| Count Sketch | a key's frequency |
| DDSketch | `count` |

HLL admits by key: all updates of a key are admitted or none are.

**Encode.** A `p` outside `(0, 1]` fails to serialize.

**Decode rules** (all fail closed):

1. `0 < admission_rate < 1`; `NaN` is rejected.
2. Decode echoes `admission_rate` back; it is not pinned.

**Merge.** States merge only when their `admission_rate` are equal, an absent key counting as `1`.

A sketch nested in another kind's state holds `p = 1`.

### Tuple keys

A key made of several typed columns, such as one GROUP BY row, is a `"bytes"` key (§3.5) holding its columns encoded in order and concatenated. Each column is a tag byte and a value:

| Tag | Column | Value |
| --- | ------ | ----- |
| `0x00` | null | none |
| `0x01` | `false` | none |
| `0x02` | `true` | none |
| `0x03` | i64 | 8 bytes, big-endian two's complement |
| `0x04` | f64 | 8 bytes, big-endian IEEE-754 bits; `-0.0` is written as `0.0`, and every `NaN` as `0x7ff8000000000000` |
| `0x05` | string | u32 big-endian byte length, then that many bytes of UTF-8 |

Each column delimits itself, so the column count is not written; the empty tuple is the empty byte string. A tuple has one encoding, so equal tuples are equal keys. A string longer than `2^32 - 1` bytes fails to encode.

**Decode rules** (all fail closed): an unknown tag, a value cut short, a string that is not UTF-8, and an f64 written as `-0.0` or as a `NaN` other than `0x7ff8000000000000` are rejected.

Nothing on the wire marks a `"bytes"` key as a tuple key.

### Standard ProjectASAP profile (reference values)

The hash-spec field *values* are read live from the hasher's `HashProfile`: `hll_metadata::<H>` / `cms_metadata::<H>` read `PROFILE_ID`, `ALGORITHM`, `SEED_DERIVATION`, `INPUT_ENCODING`, `seed_list()`, and the seed index straight off `H`.
The block below is the **standard profile**, the one `DefaultXxHasher` declares (the single source of truth for these values); it is also what the registry resolves `hash_profile_id` to.
A single sketch's metadata carries `hash_profile_id` plus only the subset of indices/params it uses.
The `seedlist` in `hash_profile_id`'s value is part of the fixed id and does not follow the `seed_list` key's spelling.

```md
metadata_version = 1
hash_profile_id  = "projectasap.xxh3.seedlist.v1"
hash_algorithm   = "xxh3_64_128"
seed_derivation  = "seed_list_index_scaled"
input_encoding   = "projectasap.input.v1"
seed_list        = [0xcafe3553, 0xade3415118, 0x8cc70208, 0x2f024b2b, 0x451a3df5,
                    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f,
                    0x9b05688c, 0x1f83d9ab, 0x5be0cd19, 0xcbbb9d5d, 0x629a292a,
                    0x9159015a, 0x152fecd8, 0x67332667, 0x8eb44a87, 0xdb0c2e0d]
canonical_seed_index            = 5
matrix_seed_index               = 0
```

The block is in wire order, which is the hash-spec table's order above: `seed_derivation` and `input_encoding` before `seed_list`, the seed indices after it. The table is the order authority for the hash-spec keys, and each kind's Section 3 subsection is the authority for the structural params that follow them (Section 4).

Seed index `i` hashes with seed `seed_list[i % 20] * (i / 20 + 1) + i / 20`, in wrapping `u64` arithmetic, so an index below 20 hashes with its `seed_list` entry.

The seed list also holds the two indices the algorithms fix for themselves — `HYDRA_SEED_INDEX` at `6` and `UNIVMON_BOTTOM_LAYER_SEED_INDEX` at `19`. Neither is a `HashProfile` constant and neither reaches the metadata as a key: a sketch hashing at a fixed index carries no seed-index key at all (see above).

### Custom hash profiles

Because the metadata is `HashProfile`-derived, a hasher that declares its own profile (a different `PROFILE_ID` / `seed_list()` / seed index) serializes **truthfully**; its own values land in the metadata.
Since `seed_list` is inlined, those bytes are **fully self-describing**: a consumer reads the exact seeds and algorithm straight from the binary, with no registry, even for a hash it has never seen.
This is safe on both ends because serialization **fails closed**:

- **Encode side (compile-time).** `to_asapv1` is bounded on `H: HashProfile`, so a hasher that does *not* declare a profile simply cannot serialize; mislabeled bytes are impossible by construction.
- **Decode side (runtime).** Decode validates the metadata against the *target* type's `HashProfile`, so bytes hashed under profile A cannot be decoded into a profile-B-typed sketch; they are rejected (see Section 5, Validation).
- **Merge.** Merge compatibility requires hash-spec equality (same `hash_profile_id` + seeds). A custom-profile sketch is not mergeable with a standard-profile one.

---

## Section 3: Payload

Per sketch. **Raw state only**, a **positional msgpack array** in the order its kind_id implies. Rules:

- No field that `kind_id` or the metadata already determines (no variant tag, no precision, no counter type, no mode).
- No field derivable from another (no HLL `precision`; no CMS `l1`/`l2`, which are `sum(count)` / `sum(count^2)` and are recomputed on decode; no CountSketchWithL2Norm or UnivMon-layer `l2`, which is each row's `sum(counts[row]^2)` saturated at `i64::MAX` and is recomputed on decode, §3.19). Nothing derivable rides the wire.
- msgpack array (positional), never a keyed map. The exact msgpack types are in "Wire encoding rules".

### 3.1: HLL payload (`0x01 0x01` / `0x01 0x02` / `0x01 0x04` / `0x01 0x05`)

The variant is in `kind_id`, precision is in the metadata (and equals `log2(register count)`), so the only real state is the register bytes (plus the running estimate for HIP).

**Classic / Ertl-MLE** (`0x01 0x01`, `0x01 0x02`), identical layout:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `registers` | bin | one byte per register; length is `2^precision` |

**HIP** (`0x01 0x04`):

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `registers` | bin | one byte per register |
| 1 | `hip_est` | f64 | the running HIP estimate |

**`hip_est` is carried, `kxq0` / `kxq1` are not.** HIP adds `2^precision / (kxq0 + kxq1)` to `hip_est` each time an insert raises a register, so the estimate depends on the order the registers rose in and no walk of the registers reproduces it. `kxq0` and `kxq1` are the sums of `2^-r` over the registers `r` below 32 and over those of 32 or more; a decoder recomputes them from the registers. Every term is a power of two, so every partial sum is a multiple of the smallest term: `kxq0` is exact for precision up to 22 and `kxq1` at every precision. Within that bound the recomputed values equal the ones the encoder kept incrementally, bit for bit, and a decoded sketch that keeps inserting reaches the same `hip_est` as one that never left memory.

**Classic, sparse phase** (`0x01 0x05`), written by `HyperLogLogSparse` while it holds at most `2^precision / 8` distinct item hashes; past that it is dense and writes `0x01 0x01` (the same bytes a classic sketch with those registers writes), and its decoder also accepts `0x01 0x01`. Metadata is the Classic metadata (no admission rate: the state admits every update).

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `hashes` | bin | the distinct 64-bit item hashes (`canonical_seed_index` hash), each little-endian, strictly ascending; at most `2^precision / 8` of them |

A decoder rejects a bin whose length is not a multiple of 8, more than `2^precision / 8` hashes, or hashes not strictly ascending.

**The retired `0x01 0x03`.** It carried `hip_kxq0` and `hip_kxq1` as two f64 fields between `registers` and `hip_est` (four fields in all). A decoder still accepts it, reads the two sums as float64 (Section 4) and drops them for the recomputed ones, and the result re-encodes as `0x01 0x04`. Nothing encodes `0x01 0x03`; per Q-VER the id is never reused. HIP has no delta kind.

**Decode rules** (all fail closed, per Section 1's decoder rules):

1. `kind_id` is the variant's own — `0x01 0x01` Classic, `0x01 0x02` Ertl-MLE, `0x01 0x04` HIP (or the retired `0x01 0x03` with its four-field payload). Each decoder owns its own ids and rejects its siblings'.
2. The metadata map must equal the target type's own, `precision` included. Precision is a type parameter of the register storage rather than a property of the stored sketch, so it is **pinned**, not echoed back: p12 bytes do not decode into a p14 sketch.
3. `len(registers) == 2^precision` exactly.
4. No register byte exceeds `RANK_HASH_BITS + 1`, which is `65 - precision` — **53** at p12, **51** at p14, **49** at p16. An insert writes `leading_zeros((hash << precision) + INDEX_MASK) + 1`: the shift shoves the `precision` bucket-index bits off the top and the `+ INDEX_MASK` refills them, so the run being counted is only the `RANK_HASH_BITS = 64 - precision` bits the index leaves, and the largest rank reachable is one past that. A higher byte names a rank no hash could have produced, and it would inflate every estimate the sketch reports.
5. An optional `admission_rate` is accepted (Section 2, [admission rate](#admission-rate-admission_rate)).

Rule 4 is enforced on the **encode** side too: a sketch holding an out-of-range register has no encoding and fails to serialize, so the format never emits bytes it would refuse to read back.

### 3.2: Count-Min payload (`0x02 0x00`)

The `CountMinSketch` struct is generic in memory (counter `i32`/`i64`/`i128`/`f64`, `RegularPath`/`FastPath`, Nitro, and so on).
**That freedom is kept in memory; nothing is forbidden.**
The wire supports a fixed set. The two parameters that shape it, **counter type** (`"i32"`/`"i64"`/`"f64"`) and **mode** (`"fast"`/`"regular"`), live in the metadata, so the payload itself is just shape and counters:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | packed **row-major**, `rows*cols` cells; element type = `counter_type` |

`rows` and `cols` live in the metadata as structural params (Section 2), so the payload omits them.
The payload is a **1-element positional array `[counts]`**, mirroring HLL Classic's `[registers]`.

Wire counter types are `"i32"`, `"i64"` and `"f64"` (`i128` and exotic counters are not wire types). `i32` is carried at its own width, not widened, and the decoder pins it: `i32` bytes do not decode into an `i64` sketch, or the reverse.
`mode` records `RegularPath` vs `FastPath` because they place a key in different columns (compare `cm_regular_path_correctness` vs `cm_fast_path_correctness`), so a reader must know which to reproduce a query.
A counter type other than i32/i64/f64, or non-`Vector2D` storage, must be converted first; see Section 5, "Converting an exotic in-memory sketch".
Both modes, `FastPath` and `RegularPath`, serialize directly (you'd only "convert" a mode to *change* it, which needs re-inserting the data).

**Nitro sampling state is dropped, not refused.** Every `Vector2D` carries a Nitro block — the sampling rate, the skip cursor, the per-slot weight and the stochastic-rounding RNG word. The payload is the counters alone, so an encode discards that block and a decode starts the rebuilt storage at Nitro's default (sampling off). A sketch mid-Nitro-run serializes successfully and comes back with its counters intact and its schedule reset; nothing rejects it and nothing warns.
What that costs depends on who owns the storage. The block is **live state** in exactly two places, the only two with a Nitro insert path: the fast-path `Vector2D<i32>` Count-Min here and the fast-path `Vector2D<i32>` Count Sketch (§3.6). There, a decoded sketch resumes at a different point in the skip schedule than the uninterrupted run would have. Everywhere else a `Vector2D` carries the block and nothing reads it — Elastic's regular-path light layer (§3.11), Coco's table (§3.12), CountSketchWithL2Norm (§3.19) and the top-k sketches' base matrices (§3.7, §3.10) — so nothing observable is lost there at all.

**Wire-eligible geometries.** `1 <= rows <= 20` (`MATRIX_MAX_ROWS`, the seed list length) and `cols` non-zero.
On the **regular** path row `r` draws its own hash at seed index `r`.
On the **fast** path one hash serves the whole matrix wherever it can: the layout reserves `ceil_log2(cols) + 1` bits per row and takes a single 64-bit hash while `rows` of them fit 64 bits, a single 128-bit hash while they fit 128, and only past that falls back to one seeded hash per row.
In the two packed layouts the rows are **bit fields of one hash**, not independent draws. `rows <= 20` is declared and enforced on **both** doors whichever layout a geometry selects, so one geometry rule covers the format.
`with_dimensions` is free to build a wider matrix in memory; such a sketch is rejected on **both** sides, so the format never emits bytes it would refuse to read back.

The same `1 <= rows <= 20` bound is declared by **every matrix-shaped payload**, under whichever name that payload's rows carry: Bloom's slices (`0x17 0x01`, §3.4, as `BLOOM_MAX_SLICES`), Count Sketch (`0x04 0x00`, §3.6), CountMinSketchWithHeap (`0x03 0x00`), CountSketchWithHeap (`0x0a 0x00`), CountMinSketchWithSpaceSaving (`0x1e 0x01`) and CountSketchWithSpaceSaving (`0x1f 0x01`) with their base matrix, CountSketchWithL2Norm (`0x19 0x01`), Coco's table (`0x0c 0x00`), Elastic's light layer (`0x0b 0x00`), Hydra's grid and its matrix counters (`0x07 0x01` / `0x07 0x02`), and every UnivMon (`0x10 0x01`) and Two-tier UnivMon (`0x11 0x01`) layer.

**CountSketchWithL2Norm never draws per row**, and neither do the UnivMon layers built from it. One `hash128_seeded(seed_index, key)` supplies every row: the column bits at `r * ceil_log2(cols)` and the sign at bit `127 - r`. It still declares `rows <= 20`, and it carries the second bound the packed layout makes binding — `(ceil_log2(cols) + 1) * rows <= 128`, the bits one 128-bit hash has to give out (§3.19).

UnivMon-Q (`0x1a 0x00`) is the one payload that declares no `rows <= 20` bound. Its rows are bit fields of one 128-bit hash, so its `rows` answers to two limits instead: a hard `rows <= 64`, which protects a fixed 64-element scratch array and holds whatever `top_layer_cols` is, and the hash budget `(ceil_log2(top_layer_cols) + 1) * rows + (layers - 1) <= 128`, which binds only at a large `top_layer_cols`.
At the loosest config (`top_layer_cols = 1`, `layers = 2`) the budget allows 127 rows and the hard ceiling plus the odd-`rows` rule cut that to **63**; at the default config (`top_layer_cols = 4096`, `layers = 10`) the budget itself cuts it to **9**. See §3.20.

**Decode rules** (all fail closed, per Section 1's decoder rules):

1. `kind_id` is `0x02 0x00`; any other id is rejected.
2. The metadata's hash spec, `counter_type` and `mode` must equal the target type's own, with `rows` / `cols` echoed back since those are structural and the matrix is sized from them.
3. `rows` and `cols` are both non-zero and `rows <= 20`. Checked before the matrix is built: the column mask is derived from `cols.ilog2()`, which panics on `cols == 0`.
4. `len(counts) == rows * cols` exactly, checked **before** the allocation, so crafted dimensions cannot drive a huge reserve.
5. An optional `admission_rate` is accepted (Section 2, [admission rate](#admission-rate-admission_rate)).

### 3.3: KLL payload (`0x06 0x00` compact / `0x06 0x01` dynamic)

Both KLL variants (the compact fixed-buffer `Kll` and the growable `KllDynamic`) share **one payload shape**; they differ only by `kind_id` (like HLL's Classic vs Ertl-MLE), because their in-memory buffers differ but the serialized quantile state is the same. The accuracy params `k` / `m`, the `item_type`, and the optional `compaction_seed` live in the metadata (§2), so the payload is just the retained state:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `levels` | array | level boundary indices, length `num_levels + 1`; `levels[0] == 0`, `levels[last] == len(items)` |
| 1 | `items` | array | retained samples in level order; element type = `item_type` |
| 2 | `coin` | array | compaction RNG state `[state:u64, bit_cache:u64, remaining_bits:u32]` |

`num_levels` is `levels.len() - 1` (derived, so not stored). The `coin` is the randomized-compaction RNG; it is carried so a decoded sketch can keep compacting deterministically (a query-only consumer may ignore it). It is a nested 3-element array mirroring `sketchlib-go`'s `CoinState`.

**Item order (cross-language contract).** `levels` / `items` use the **top-most-level-first** layout, byte-for-byte matching `sketchlib-go`'s `KLLState`: index `i` in `levels` maps to compactor level `num_levels - 1 - i`, and level 0's run is in **input order**. The compact `Kll` grows its buffer leftward and stores level 0 reverse-input, so its encoder reverses level 0 back to input order (and its decoder reverses it in); `KllDynamic` already stores this layout natively. Within a level, order past the first compaction is not guaranteed byte-identical across the two Rust variants (or across languages), but the retained set and quantiles agree — see the caveat on `Kll::items_top_down`.

**Wire widths.** `levels` is `u32` on the wire, widened to `usize` in memory. The coin's `remaining_bits` is `u32` on the wire but `u8` in memory, so rule 8 below is what makes the narrowing safe; `state` and `bit_cache` are `u64` on both sides.

**Decode rules** (all fail closed, per Section 1's decoder rules). Rules 1 to 10 are shared by both variants; rule 11 is compact-only:

1. `kind_id` is `0x06 0x00` for the compact `Kll` and `0x06 0x01` for `KllDynamic`; either id is rejected by the other type's decoder.
2. The metadata must equal the target type's own, with `k` / `m` / `compaction_seed` echoed back since the sketch is sized from them — so `metadata_version` and `item_type` are what this check pins.
3. `2 <= m <= k <= 26602` (`MAX_K`). Checked in the envelope split, **before** anything is sized: `k` and `m` are echoed, so rule 2 cannot pin them, and a crafted `k` near `u32::MAX` would drive `compute_max_capacity` into a multi-terabyte allocation. A legitimately serialized sketch is always in range because the constructor clamps to it.
4. `len(levels) >= 2` — a decoded sketch has at least one level.
5. `num_levels`, which is `len(levels) - 1`, is at most `61` (`MAX_LEVELS`).
6. `levels[0] == 0`.
7. `levels` is non-decreasing.
8. `levels[last] == len(items)`.
9. `coin.remaining_bits <= 64`.
10. The per-level sizes must not overflow the weighted count. A layout can satisfy rules 4 to 8 and still park many items at a high compactor level, where each carries weight `2^h`; that overflows `count()` / `rank()` / `cdf()` at query time rather than at decode, so it is rejected here.
11. Compact `Kll` only: `len(items) <= compute_max_capacity(k, m)`, checked **before** the buffer is allocated. `KllDynamic` grows its buffer, so it has no such ceiling.

### 3.4: Bloom payload (`0x17 0x01`)

`Bloom` is the *partitioned* filter: `rows` slices of `cols` bits over the same `rows x cols` grid Count-Min probes, one bit set per slice.
Its structural parameters — the grid dimensions (`rows` / `cols`) and the column-derivation **mode** (`"fast"` / `"regular"`) — live in the metadata exactly as Count-Min's do, so the payload is the packed bits alone:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `words` | array | the bit grid packed into `u64`s, **row-major**; each row padded out to whole words, so the stride is `ceil(cols / 64)` and the length is `rows * ceil(cols / 64)`. Column `c` of row `r` is bit `c mod 64` (bit 0 the least significant) of `words[r * ceil(cols / 64) + floor(c / 64)]` |

`rows` and `cols` are metadata structural params (Section 2), so the payload omits them and the decoder derives the word stride from `cols`.
`mode` records `RegularPath` vs `FastPath` for the same reason Count-Min does: the two paths fold a key into different columns on most geometries, so a filter read back on the wrong path answers no about its own members.
Everything the filter reports is derived from the bits and the dimensions, and none of it appears: `fill_ratio` and `estimated_fpp` are recomputed from the bits and the dimensions, and `predicted_fpp` reads no bits at all — it is the closed form `(1 - e^(-n/cols))^rows` over the two dimensions and a distinct-item count `n` the caller supplies, which the filter neither stores nor knows.

**Metadata vs payload.** The filter's descriptor keys, in canonical wire order (hash-spec group first, then structural params; Go must mirror it verbatim):

```md
metadata_version, hash_profile_id, hash_algorithm, seed_derivation, input_encoding,
seed_list, matrix_seed_index, rows, cols, mode
```

`matrix_seed_index` is the profile's own row seed index, the one Count-Min carries (§2); `rows` / `cols` / `mode` are Count-Min's structural params minus `counter_type`, which a bit grid has no use for.

**No `inserted` counter.** A count of `update` calls is not a membership readout: `contains`, `fill_ratio` and `estimated_fpp` read the bits, and `predicted_fpp` takes its distinct-item count from the caller. A caller that needs the number of inserts keeps a separate exact count beside the filter.

**The retired `0x17 0x00`.** It carried `inserted` (u64, `update` calls the filter had seen, duplicates included) as a second payload field after `words`. A decoder still accepts it, reads the counter and drops it, and the result re-encodes as `0x17 0x01`. Nothing encodes `0x17 0x00`; per Q-VER the id is never reused.

**Wire-eligible geometries.** The wire covers what `Bloom::with_capacity` produces: `1 <= rows <= 20` (`BLOOM_MAX_SLICES`, defined as `MATRIX_MAX_ROWS`, the seed list length), a **power-of-two** `cols`, and `rows * cols <= 2^31` (`BLOOM_MAX_BITS`).
`Bloom::with_dimensions` is free to build a modulo-folded width, which is outside that subset and rejected on **both** sides, so the format never emits bytes it would refuse to read back.
This mirrors Count-Min, whose wire covers i32/i64/f64 counters while the in-memory type stays freer (Section 3.2, Section 5).

**Decode rules** (all fail closed, per Section 1's decoder rules):

1. `kind_id` is `0x17 0x01` with the one-field payload `[words]`, or the retired `0x17 0x00` with its two-field payload `[words, inserted]`; any other id, or a payload of the other kind's length, is rejected.
2. The metadata's hash spec and `mode` must equal the target type's own, with `rows` / `cols` echoed back since those are structural and the filter is sized from them. Cross-profile and cross-mode bytes are rejected.
3. `rows` and `cols` are both non-zero, `cols` is a power of two, `rows <= 20`, and `rows * cols` neither overflows nor exceeds `2^31`. Checked **before** anything is sized from the declared dimensions, so a hostile geometry never reaches an allocation.
4. `len(words) == rows * ceil(cols / 64)` exactly, and that product must not overflow.
5. No bit may be set in a row's **trailing padding**, positions `cols .. 64*ceil(cols/64)`. A query cannot reach those bits, but `count_ones` sums them, so a crafted payload could skew every rate the filter reports — `fill_ratio`, `estimated_fpp`, `is_empty` — while every membership answer still looked normal. No encoder can produce them, so the rule never rejects real bytes, and it makes the decoded form canonical: a round trip re-serializes byte-identically.

### 3.5: Space-Saving payload (`0x18 0x01`)

`SpaceSaving` monitors a fixed number of keys in a Stream-Summary: a doubly linked list of count buckets, a counter arena, and a key index into it.
**None of that structure reaches the wire.** Every link and index is derivable from the `(key, count, error)` triples the summary answers with, so the payload carries the triples plus the ceiling `discarded_max` and the decoder rebuilds the arenas. The structure is also the reason to do it this way: with no arena index on the wire, no crafted payload can point one out of bounds or into a cycle.

The counter budget `capacity` and the `key_type` are configuration and live in the metadata (Section 2), so the payload is:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `keys` | array | one monitored key per counter; element type = `key_type`; homogeneous |
| 1 | `counts` | array | u64 recorded count, parallel to `keys` |
| 2 | `errors` | array | u64 error allowance, parallel to `keys`; `errors[i] <= counts[i]` |
| 3 | `discarded_max` | u64 | the largest count known to have left the summary |

The three arrays are parallel and equal-length; the number of monitored keys is `len(keys)` (derived, so not stored).
`min_count` is **not** stored either, and it is recomputed on load. It is `discarded_max` on its own while the summary still has a spare counter, and `max(discarded_max, smallest count still held)` only once every counter is in use — `len(keys) == capacity` with a non-empty bucket list. A summary holding two counters against a capacity of `u32::MAX` reports `min_count == 0` however large its smallest held count is: no key has been turned away, so nothing bounds a key the summary does not monitor.

`discarded_max`, by contrast, is **not** derivable from the triples — it records what an eviction or a merge dropped, and a merged summary can hold fewer keys than its capacity and still be missing keys the other side had already discarded. A payload carrying only the triples would decode such a summary with no ceiling at all, silently reporting `upper_bound == 0` for exactly the keys the ceiling exists to bound. So it is carried.

**No `total`.** The weight a summary recorded is a sum over the stream, not a Space-Saving readout: `estimate`, `error`, `upper_bound`, `min_count`, `is_guaranteed` and `top_k` read the triples and `discarded_max` alone. It is not derivable from the state either — after a merge the counts include the `min_count` each side added for keys the other did not hold, and a trim drops counted weight — so a caller that needs it keeps a separate exact count beside the summary.

**The retired `0x18 0x00`.** It carried a u64 `total` at position 3, before `discarded_max` (five fields in all), and its decode required `sum(counts[i] - errors[i]) <= total` (saturating). A decoder still accepts it, reads `total` as an integer (Section 4), drops it without that check, and the result re-encodes as `0x18 0x01`. Nothing encodes `0x18 0x00`; per Q-VER the id is never reused.

**Metadata vs payload.** `capacity` is the summary's one sizing parameter, chosen at construction, so per the config-to-metadata rule it belongs in the descriptor (like HLL's `precision` or Count-Min's `rows`/`cols`). `key_type` is a structural param in the Count-Min `counter_type` / KLL `item_type` sense: it fixes the element type of the payload's `keys` array, and the payload cannot be read without it.

Space-Saving carries the hash-spec group — it hashes, and a consumer must reproduce that hash to query a key — but carries **no seed-index key**. It hashes every key at seed index `0` unconditionally: that is a fixed part of the algorithm, not a profile choice, so neither `canonical_seed_index` nor `matrix_seed_index` would describe it truthfully, and a metadata field that can be wrong is worse than none.

**`key_type` names the exact key variant, and is never widened.**
Count-Min's counter type is a Rust type parameter, fixed at compile time. A Space-Saving key's type is a **runtime** property: keys are stored as `OwnedDataInput`, a 16-variant enum, and one summary's keys are whatever the caller inserted. So one `key_type` names the exact variant present and `keys` is homogeneous in it:

| `key_type` | `OwnedDataInput` variant | msgpack element type |
| ------- | ------- | ------- |
| `"i8"` / `"i16"` / `"i32"` / `"i64"` / `"isize"` | `I8` / `I16` / `I32` / `I64` / `ISIZE` | integer, family + width per Section 4 |
| `"u8"` / `"u16"` / `"u32"` / `"u64"` / `"usize"` | `U8` / `U16` / `U32` / `U64` / `USIZE` | integer, family + width per Section 4 |
| `"f32"` | `F32` | float32 (`0xca`) |
| `"f64"` | `F64` | float64 (`0xcb`) |
| `"string"` | `String` | `str` |
| `"bytes"` | `Bytes` | `bin` |

**`"isize"` / `"usize"` are platform-width, and the wire does not widen them.** The other twelve names fix a width the same on every target; these two are whatever the encoding host's pointer is. A `usize` key of `1 << 33` encodes on a 64-bit host and fails to decode on a 32-bit one, and a language whose integer types have no pointer-width member — Go among them — has no type to map them to at all. They are wire-eligible because `OwnedDataInput` has the variants and an identity must be recorded exactly, not because they are portable; a producer that needs the bytes to travel should insert `i64` / `u64` keys instead.

A key of several typed columns is a `"bytes"` key holding a [tuple key](#tuple-keys). `"bytes"` is written as msgpack `bin`, never `str`: a `Bytes` key is an arbitrary byte array with no encoding, so `str` would refuse the byte strings that are not UTF-8 and lose the distinction from a `String` key for the ones that are. `"string"` and `"bytes"` are different key types for the same reason a widened integer is not the key it came from — `OwnedDataInput::Bytes(b"abc")` does **not** equal `DataInput::Str("abc")`, so a summary holding both has no single `key_type` and fails to serialize.

**Why a key is never widened (e.g. `i32` to `i64`).** A counter is a number, and its width is a storage choice. A Space-Saving key is an *identity*, and the variant is part of it. `OwnedDataInput`'s equality against a query `DataInput` is variant-exact — `OwnedDataInput::I64(5)` does **not** equal `DataInput::I32(5)`. The digest, however, is variant-blind: the whole signed family hashes its value widened to `u64`, so a widened key lands in the **same index slot** and then fails the equality check. The result is not an error; it is `estimate` returning `0` for a key the summary is holding, with nothing anywhere to indicate a problem. So the wire records the variant exactly and the decoder rebuilds it exactly.

Two summaries have no encoding and **fail to serialize** rather than being coerced:

- **Mixed variants.** A summary whose monitored keys are of different `OwnedDataInput` variants has no single `key_type`. Coercing them to a common type would silently break the keys that were coerced (above), so the encode fails with an error naming the mismatch.
- **128-bit keys.** `OwnedDataInput::I128` / `U128` have no msgpack integer form (msgpack integers stop at 64 bits), so they are not wire types — the same line Count-Min draws at `i128` counters. Convert to a wire-eligible key type first; only the owner knows whether the mapping is lossless (Section 5).

**Empty summary.** A summary that monitors nothing has no variant to report. It emits `key_type = "u64"` with three empty arrays, so an empty summary has exactly one encoding rather than one per producer; a decoder rejects an empty summary under any other `key_type`.

**Emitted order (cross-language contract).** The payload is **order-defined**: entries are written in **descending `count`**, ties broken by **heap key order**, ascending over the key read as unsigned bits:

| `key_type` | Heap key order |
| ------- | ------- |
| `"u8"` / `"u16"` / `"u32"` / `"u64"` / `"usize"` | the value |
| `"i8"` / `"i16"` / `"i32"` / `"i64"` / `"isize"` | the two's-complement bits: `0, 1, …, MAX, MIN, …, -1` |
| `"f32"` / `"f64"` | the IEEE-754 bits |
| `"string"` / `"bytes"` | lexicographic over the bytes |

This is required, not cosmetic: `entries()` order follows the counter arena and `top_k` order follows the bucket walk, and neither survives a rebuild, so an unordered payload would re-serialize to different bytes than it decoded from. With the order pinned, two summaries holding the same triples emit the same bytes whatever order they were seated in, and re-serializing a decoded summary reproduces its bytes exactly.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x18 0x01`, or the retired `0x18 0x00` with its five-field payload; any other id is rejected.
2. The hash-spec group matches the **target hasher's** `HashProfile`. `capacity` and `key_type` are properties of the *stored* summary rather than of the target type, so they are echoed back into the expected metadata rather than pinned — the same treatment Count-Min gives `rows`/`cols`.
3. `key_type` is one of the fourteen names above; anything else is rejected. The `keys` array is then read **as** that type, so every relabel of a non-empty `keys` fails except one integer name as another (Section 4). That one decodes whenever every key is in the new name's range, since a msgpack integer carries its value and not its type, and the summary then answers `0` for every key it holds (see "Why a key is never widened"). Only the producer can get this right. An empty `keys` array requires `key_type` `"u64"`.
4. `keys`, `counts` and `errors` have equal length.
5. `capacity >= 1`, and `len(keys) <= capacity`.
6. Every `counts[i] >= 1` (a counter at zero is not a state the algorithm reaches) and `errors[i] <= counts[i]`.
7. No key appears twice, judged by heap key order: two bit-identical `NaN`s are one key twice.
8. `capacity` **never sizes an allocation.** The counter arena and the key index both reserve from `len(keys)`, so a payload declaring `capacity = 2^32 - 1` with two counters costs two counters. A decoder must not preallocate from a declared size.
9. `discarded_max <= min(counts)`. The ceiling records what left the summary, and the algorithm only ever evicts a *smallest* counter, so a ceiling above a count still held describes no reachable state — and it would make `upper_bound` read lower than the count beside it. The comparison uses `0` as the smallest count of an empty summary, so an empty summary carrying a non-zero `discarded_max` is rejected too.
10. Entries are in the emitted order above; any other order is rejected.

Rule 9 is a hard rejection, not a repair: a Go decoder must mirror it.

The encode side refuses a summary holding one key twice, judged as rule 7 judges it: `NaN` never equals itself, so a `NaN` key offered twice seats two counters, and that state has no encoding.

`min_count`, the bucket list, the counter arena and the key index are then recomputed from the validated triples; nothing about them is trusted from the wire.

### 3.6: Count Sketch payload (`0x04 0x00`)

Same shape as Count-Min (§3.2): the matrix dimensions (`rows` / `cols`), the **counter type** and the **mode** (`"fast"`/`"regular"`) live in the metadata, so the payload is just the counters. `mode` carries more here than it does for Count-Min — it fixes the sign derivation as well as the column — see below.

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | packed **row-major**, `rows*cols` cells; element type = `counter_type`, **signed** |

The payload is a **1-element positional array `[counts]`**.

Wire counter types are Count-Min's: **`"i32"`, `"i64"` and `"f64"`** (§3.2). A counter type outside that set, or non-`Vector2D` storage, must be converted first; see Section 5, "Converting an exotic in-memory sketch".

**`i32` is carried at its own width, not widened to `i64`**, exactly as Count-Min's is (§3.2). The `Vector2D<i32>` variants of `HydraCounter` and `EhBucketSketch` are *nested* sketches, decoded back into the enum variant they were stored as, so the width is part of the identity; the decoder pins it, and `i32` bytes do not decode into an `i64` sketch, or the reverse.

Cells carry a sign: Count Sketch adds `±weight`, so a counter may be negative and a decoder must not assume monotonicity.

**`mode` selects the sign, not just the column.** Count-Min needs `mode` only to place a key in a column; Count Sketch needs it for that *and* for the `±` each row applies, and the two derivations differ. On the **regular** path row `r` draws its own `hash64_seeded(r, key)`, folds the low 32 bits to a column, and takes **bit 63** of that same hash as the sign. On the **fast** path one hash serves the matrix (§3.2): the column is the row's own bit field, and the sign is **bit `63 - r`** of a packed 64-bit hash, **bit `127 - r`** of a packed 128-bit one, and bit 63 of row `r`'s own hash in the per-row fallback. A reader that reproduced only the column derivation would read back the negation of what was written on roughly half the rows, and the median estimator would answer with no sign that anything was wrong.

**Metadata vs payload.** The descriptor keys, in canonical wire order (hash-spec group first, then structural params; Go must mirror it verbatim):

```md
metadata_version, hash_profile_id, hash_algorithm, seed_derivation, input_encoding,
seed_list, matrix_seed_index, rows, cols, counter_type, mode
```

This is Count-Min's list exactly (§3.2, Q-CMS-DIMS), key for key and in the same order.

**Decode rules** (all fail closed, per Section 1's decoder rules):

1. `kind_id` is `0x04 0x00`; any other id is rejected.
2. The metadata's hash spec, `counter_type` and `mode` must equal the target type's own, with `rows` / `cols` echoed back since those are structural and the matrix is sized from them. `counter_type` is required: a map missing it does not decode, so it can never be silently defaulted.
3. `rows` and `cols` are both non-zero and `rows <= 20` (`MATRIX_MAX_ROWS`, the seed list length — §3.2's wire-eligible geometries, the same line Count-Min draws). Checked before the matrix is built: the column mask is derived from `cols.ilog2()`, which panics on `cols == 0`.
4. `len(counts) == rows * cols` exactly, checked **before** the allocation, so crafted dimensions cannot drive a huge reserve.
5. An optional `admission_rate` is accepted (Section 2, [admission rate](#admission-rate-admission_rate)).

Rules 3 and 4 are enforced on the **encode** side too: a matrix past `MATRIX_MAX_ROWS`, one with a zero dimension, and one whose cell count disagrees with its own dimensions (`Vector2D::unfilled` reserves without filling) all fail to serialize. `cols` must also fit the metadata's `u32` field, so a matrix wider than `u32::MAX` fails the encode rather than emitting a width no decode would read back. The format never emits bytes it would refuse to read back.

### 3.7: CountMinSketchWithHeap payload (`0x03 0x00`)

`CountMinSketchWithHeap` is a Count-Min sketch (§3.2) paired with an `TopKHeap` of the keys it has seen most. The base sketch's counters are **inlined** rather than nested in an envelope of their own, so the payload is Count-Min's `counts` array followed by the heap's two parallel arrays:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | the Count-Min matrix, packed **row-major**, `rows*cols` cells; element type = `counter_type` |
| 1 | `keys` | array | one key per heap entry; element type = `key_type`; homogeneous |
| 2 | `heap_counts` | array | parallel to `keys`; `f64` when `counter_type` is `"f64"`, else `i64` |

**The heap's index does not reach the wire.** `TopKHeap` is a capacity-bounded min-heap beside a digest-to-position index; `slots` and `positions` are rebuilt from the entries on load, so the payload carries the entries only — the same argument §3.5 makes for Space-Saving's arenas, with the same benefit: with no index on the wire, no crafted payload can point one out of bounds or into a cycle. The entry count is `len(keys)` (derived, so not stored), and the heap's array order and its `is_full` state are recomputed.

**Metadata vs payload.** Everything the payload's structure depends on is configuration and lives in the metadata, in this canonical order (hash-spec group first, then structural params; Go must mirror it verbatim):

```md
metadata_version, hash_profile_id, hash_algorithm, seed_derivation, input_encoding,
seed_list, matrix_seed_index, rows, cols, counter_type, mode, heap_size, key_type
```

`rows` / `cols` / `counter_type` / `mode` are exactly Count-Min's (§3.2, Q-CMS-DIMS), in exactly Count-Min's order; `heap_size` and `key_type` are the heap's and follow them. `heap_size` is the heap's one sizing parameter, chosen at construction, so per the config-to-metadata rule it is a descriptor field, like `capacity` in §3.5. It is a `u32`; a heap whose `heap_size` exceeds that fails the encode rather than emitting a capacity no decode would accept.

Wire counter types are the base Count-Min's: **`"i32"`, `"i64"` and `"f64"`**. `mode` records `RegularPath` vs `FastPath` because they place a key in different columns. A counter type outside that set, or non-`Vector2D` storage, must be converted first (Section 5).

**Heap counts.** Under `"f64"` an entry's count is the base sketch's estimate when the heap last updated it, not rounded, and the emitted order compares counts by `f64::total_cmp`. A decoder accepts any `f64` heap count, `NaN` and the infinities included.

**`key_type` names the exact key variant, and is never widened.** This is §3.5's rule, and the fourteen names and their `OwnedDataInput` variants are the table there. A heap whose keys are of different variants has no single `key_type` and **fails to serialize** with an error naming the mismatch; `OwnedDataInput::I128` / `U128` have no msgpack integer form and are not wire types. An empty heap has no variant to report: it emits `key_type = "u64"` with two empty arrays, so an empty heap has exactly one encoding rather than one per producer.

**Emitted order (cross-language contract).** `counts` is row-major. Heap entries are written in **descending `heap_counts`**, ties broken by heap key order (§3.5). This is required, not cosmetic: the heap's in-memory array order follows the sift path taken while it filled, and that order does not survive a rebuild, so an unordered payload would re-serialize to different bytes than it decoded from. With the order pinned, two heaps holding the same entries emit the same bytes whatever order they were seated in. Go must mirror the same comparator.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x03 0x00`; any other id is rejected — including `0x0a 0x00` (a CountSketchWithHeap), whose metadata map is structurally identical because both share one schema (§3.10), and `0x02 0x00` (a plain Count-Min), whose is not: Count-Min's map is eleven keys with no `heap_size` and no `key_type`, and its payload is a one-element array. Either way the id check is what separates them, so a decoder must not fall back on telling the maps apart.
2. The metadata's hash spec, `counter_type` and `mode` must equal the target type's own, with `rows` / `cols` / `heap_size` / `key_type` echoed back since those are properties of the stored sketch rather than of the target. Every key is required: a map missing one, or carrying an unknown one, does not decode.
3. `rows` and `cols` are both non-zero and `rows <= 20` (`MATRIX_MAX_ROWS`, §3.2 — the base matrix is Count-Min's, and declares Count-Min's bound), checked **before** the matrix is built: the column mask is derived from `cols.ilog2()`, which panics on `cols == 0`.
4. `key_type` is one of §3.5's fourteen names; anything else is rejected before the payload is read. The `keys` array is then read **as** that type; every relabel fails except one integer name as another (§3.5, rule 3). An empty heap requires `key_type` `"u64"`.
5. `keys` and `heap_counts` have equal length.
6. `len(counts) == rows * cols` exactly, checked **before** the allocation, so crafted dimensions cannot drive a huge reserve.
7. `len(keys) <= heap_size`, and no key appears twice. Duplication is judged **before any entry is seated**, by heap key order (§3.5): two bit-identical `NaN`s are one key twice and are rejected, while `+0.0` and `-0.0` are two keys and pass. The seated count is compared against the entry count afterwards, as a second net for a pair that is distinct on the wire but equal to the heap.
8. `heap_size` **never sizes an allocation.** Rule 7 is checked before the heap is built, and the heap then reserves from the **entry count** rather than from `heap_size`: its array, its per-entry digest column and its digest index each reserve `min(len(keys), heap_size, 1024)` and grow from there as the entries are seated. So a payload declaring `heap_size = 2^32 - 1` with two entries costs two entries, and even an honest `heap_size` never reserves more than 1024 slots up front. `heap_size` still fixes the decoded heap's capacity — it is what `is_full` and every later eviction answer to — it just does not fix its allocation.
9. Heap entries are in the emitted order above; any other order is rejected.

`slots`, `positions` and the heap array are recomputed from the validated entries; nothing about them is trusted from the wire. Rules 6, 7 and 9 are enforced on the **encode** side too — a matrix whose cell count disagrees with its own dimensions (`Vector2D::unfilled` reserves without filling) fails to serialize, and so does a heap holding the same key twice, judged as rule 7 judges it — as is the `heap_size` bound. `cols` must fit the metadata's `u32` field on the way out as well. So the format never emits bytes it would refuse to read back.

**A producer-side constraint: a `NaN` key.** `TopKHeap` finds a resident by digest and then compares with `PartialEq`, and `NaN` never equals itself, so offering the same `NaN` key twice seats **two** entries rather than rescoring one. That state is reachable in memory and has **no encoding**: the encode-side duplicate check reads the two keys' bits, sees one key twice, and fails with the same complaint the decoder would make. Nothing repairs it on either door — a producer that inserts float keys must keep `NaN` out of a heap it intends to serialize.

### 3.8: DDSketch payload (`0x05 0x01`)

`DdSketch` maps the magnitude of a value `v` to the bucket index `floor(ln(|v|) / ln(gamma))`. The state is the buckets alone; every payload carries all five fields:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | positive store: dense per-bucket sample counts, u64; the bucket index of `counts[i]` is `offset + i`. Carried verbatim, growth padding included |
| 1 | `offset` | int | absolute bucket index of `counts[0]`; **signed**. `0` when `counts` is empty |
| 2 | `negative_counts` | array | negative store, by magnitude: u64; the bucket index of `negative_counts[i]` is `negative_offset + i`. Carried verbatim, growth padding included. Empty when the sketch holds no negative value |
| 3 | `negative_offset` | int | absolute bucket index of `negative_counts[0]`; **signed**. `0` when `negative_counts` is empty |
| 4 | `zero_count` | u64 | number of values counted as zero |

**Metadata vs payload.** `alpha` shapes every bucket index and is chosen at construction, so per the config-to-metadata rule it is a structural param, like HLL's `precision`. `gamma`, `log_gamma` and `inv_log_gamma` are derived from it (`gamma = (1 + alpha) / (1 - alpha)`) and appear nowhere: the decoder re-derives them exactly as `DdSketch::new` does. The metadata is `metadata_version` then `alpha`.

**DDSketch carries no hash-spec group.** It never hashes: it maps a raw `f64` through a logarithm and carries no hasher type parameter at all. The hash spec answers "how were keys hashed", and a sketch that does not hash has no truthful answer, so the group is omitted entirely. This is the Q-KLL precedent, and the reason DDSketch's metadata schema is not `HashProfile`-derived the way HLL's and Count-Min's are.

**No `sum`, `min` or `max`.** Every DDSketch readout comes from the buckets: a quantile, `q = 0` and `q = 1` included, is its bucket's representative and within `alpha` of a sample of indexable magnitude (a nonzero magnitude below the indexable range is counted as zero and reads `0.0`). A sum, minimum or maximum of the values is not a DDSketch readout but a separate exact aggregate kept beside the sketch. Carrying them in the state would also break deltas: a delta names buckets, not values, so a receiver could only fold in bucket representatives and would end with different scalars than the producer.

**The retired `0x05 0x00`.** It carried `sum` / `min` / `max` as three f64 fields between `offset` and `negative_counts` (eight fields in all). A decoder still accepts it, reads the three scalars as float64 (Section 4) and drops them, and the result re-encodes as `0x05 0x01`. Nothing encodes `0x05 0x00`; per Q-VER the id is never reused.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x05 0x01`, or the retired `0x05 0x00` with its eight-field payload; any other id is rejected.
2. The metadata map is exact: `metadata_version` and `alpha` are both required, `metadata_version` is `1`, and no other key is accepted except `admission_rate` (rule 7). `alpha` is a property of the *stored* sketch rather than of the target type, so it is echoed back into the expected block rather than pinned — the same treatment Count-Min gives `rows` / `cols`.
3. `alpha` is finite and strictly inside `(0, 1)` — both endpoints excluded, and `NaN` and the infinities rejected with them. Checked **before** the payload is read, so a crafted accuracy never reaches the store. Outside that range the `gamma` derivation is non-positive or infinite and every bucket index is meaningless.
4. An empty `counts` sits at `offset == 0` and an empty `negative_counts` at `negative_offset == 0`.
5. Each populated store has its highest bucket index (`offset + len - 1`, `negative_offset + len - 1`) representable as an `i32`, checked in `i64` so the check itself cannot overflow. Applied from the declared offset and the array length alone, **before** the store is rebuilt.
6. The total sample count is the **checked** sum `sum(counts) + sum(negative_counts) + zero_count`; an overflowing total is rejected rather than wrapping into a count the quantile walk would disagree with.
7. An optional `admission_rate` is accepted (Section 2, [admission rate](#admission-rate-admission_rate)).

Rules 3, 4, 5 and 6 are enforced on the **encode** side too, so the format never emits bytes it would refuse to read back.

### 3.9: Hydra payload (`0x07 0x00`-`0x07 0x05`)

A Hydra is a `rows x cols` grid of counters over a fixed set of named key columns; each record fans out into its `2^D - 1` subpopulations, and each subkey is hashed to one column per row. **The kind_id names the counter variant**, so the five current ids are one algorithm over five cell types: `0x07 0x00` KLL, `0x07 0x01` Count-Min, `0x07 0x02` Count Sketch, `0x07 0x03` HyperLogLog, `0x07 0x05` UnivMon. The retired `0x07 0x04` is the UnivMon counter whose cells were in the retired §3.15 shape that also carries `l2`; it still decodes (each cell's `l2` read and dropped, then recomputed) and is never encoded. The payload carries no variant tag, per cell or otherwise, and a grid mixing variants has no encoding.

**Counters are inlined, not nested.** A cell's raw state goes straight into Hydra's positional array in the shape that counter's own section fixes; no cell carries an envelope, a magic or a metadata map of its own.

**`0x07 0x01` Count-Min counter, `0x07 0x02` Count Sketch counter** — the fixed-size matrix counters tile one array:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | the cells' counters packed **grid row-major**, `rows*cols` runs of `cell_rows*cell_cols`, each run **row-major** inside itself; element type `i32` for **both** ids |

The two ids share one payload type: one `Vec<i32>` through one encoder, read back as a signed msgpack integer either way. `0x07 0x02`'s cells are routinely negative, since a Count Sketch adds `±weight`; nothing in the encoding marks the difference, and a decoder must not read `0x07 0x01`'s cells as unsigned.

**`0x07 0x03` HyperLogLog counter:**

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `registers` | bin | the cells' register runs packed **grid row-major**; one byte per register, length `rows*cols*2^cell_precision` |

**`0x07 0x00` KLL counter:**

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `cells` | array | one element per grid cell, **row-major**; each element is that cell's §3.3 array `[levels, items, coin]`, with `items` typed by `cell_item_type` |

**`0x07 0x05` UnivMon counter:**

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `cells` | array | one element per grid cell, **row-major**; each element is that cell's §3.15 pyramid array `[counts, heap_lens, keys, heap_counts, candidate_complete, bucket_size, update_mode]`, with `keys` typed by `cell_key_type` |

The retired `0x07 0x04` has the same metadata and the same `cells`, each cell in the retired §3.15 shape `[counts, l2, heap_lens, keys, heap_counts, candidate_complete, bucket_size, update_mode]`.

A fixed-size counter tiles one array whose length the metadata fixes exactly (`rows*cols*per_cell`, overflow-checked before anything is sized from it). A variable-size counter has no such stride, so its cells are carried one element each, in the counter's own payload shape.

**Metadata vs payload.** Everything a Hydra is *configured* with is metadata: the grid `rows` / `cols`, the key-column `schema`, and the counter's structural params. The payload is state alone. The counter geometry is carried once rather than per cell, because every cell is a clone of one prototype. The five kind_ids use **four** metadata schemas, each closed and fully required — Count-Min and Count Sketch share one, exactly as the two KLL kind_ids share one:

| kind_id | Hash-spec group | Structural params (canonical order) |
| --- | --- | --- |
| `0x07 0x00` KLL | yes, no seed index | `rows`, `cols`, `schema`, `cell_k`, `cell_m`, `cell_item_type` |
| `0x07 0x01` / `0x07 0x02` | yes, `matrix_seed_index` | `rows`, `cols`, `schema`, `cell_rows`, `cell_cols`, `cell_counter_type`, `cell_mode` |
| `0x07 0x03` HLL | yes, `canonical_seed_index` | `rows`, `cols`, `schema`, `cell_precision` |
| `0x07 0x05` UnivMon (and the retired `0x07 0x04`) | yes, no seed index | `rows`, `cols`, `schema`, `cell_layers`, `cell_rows`, `cell_cols`, `cell_heap_size`, `cell_key_type` |

`schema` is carried as the label list alone. `KeySchema` holds `labels` plus a pre-escaped cache; the cache is a pure function of the labels (the `\`, `:` and `;` escape), so only `labels` reaches the wire and `TryFrom<Vec<String>>` rebuilds and re-validates the rest. `schema` must round-trip exactly: changing it would invalidate every subkey already hashed into the grid.

Hydra always hashes — it hashes every subkey to place it in the grid — so every schema carries the hash-spec group, and that group describes **Hydra's own** subkey hash. `0x07 0x00` is therefore a hashing sketch holding non-hashing counters: what the KLL counter contributes is only its structural params, with no hash spec of its own, exactly as §3.3 prescribes. Hydra fans a record out at `HYDRA_SEED_INDEX`, a fixed index rather than a profile choice, so no seed-index key names it; the `matrix_seed_index` on `0x07 0x01` / `0x07 0x02` and the `canonical_seed_index` on `0x07 0x03` describe the **counters'** own hashing, which does read the profile.

The KLL counter's optional `compaction_seed` is not carried, so the bounded cost Q-KLL-SEED describes applies to a Hydra KLL cell: only a decoded-then-`clear()`ed cell loses cross-run byte reproducibility, never correctness.

`cell_counter_type`, `cell_mode`, `cell_item_type` and `cell_precision` are carried although the kind_id fixes them, because they name the element type and column derivation a reader needs to cut and interpret the payload without resolving a Rust enum definition — the job `light_counter_type` / `light_mode` do for Elastic's inlined Count-Min (§3.11). `HydraCounter::CountMinSketch` and `::CS` both hold `Vector2D<i32>` on the fast path, so both read `"i32"` / `"fast"`, and `i32` is carried at its own width.

**Emitted order (cross-language contract).** Cells are emitted **row-major over the grid** and, within a cell, in the order that counter's own section fixes: §3.2 / §3.6 row-major counters, §3.1 register bytes, §3.3 top-most-level-first `levels` / `items`, §3.15's order. A decoded Hydra re-serializes byte-identically.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is one of the five, or the retired `0x07 0x04`; the decoder routes on it, each variant's decoder owns exactly one current id, and the UnivMon decoder also reads the retired `0x07 0x04`.
2. The hash-spec group matches the target's `HashProfile` (Hydra hashes through the crate default, `DefaultXxHasher`). `cell_counter_type` (`"i32"`), `cell_mode` (`"fast"`), `cell_item_type` (`"f64"`) and `cell_precision` are pinned, since the counter variant fixes them; `rows` / `cols` / `schema` and the counter *dimensions* — `cell_rows` / `cell_cols`, `cell_k` / `cell_m`, `cell_layers`, `cell_heap_size` — are properties of the *stored* grid, so they are echoed back and then validated on their own. `0x07 0x05`'s `cell_key_type` belongs to neither list: it is not pinned (the cells' keys are whatever the caller inserted, as §3.5 describes) and it is not a dimension (nothing is sized from it). It is echoed back like the dimensions and validated by rule 5.
3. `rows` and `cols` are non-zero, `rows <= 20` (`MATRIX_MAX_ROWS`, §3.2 — the grid places a subkey the way a Count-Min matrix does, and declares the same bound) and `rows * cols` is overflow-checked. For the tiled variants the counter dimensions are non-zero, `cell_rows <= 20` for the two matrix counters and `rows * cols * per_cell` is overflow-checked too, and for `0x07 0x05` every one of `cell_layers` / `cell_rows` / `cell_cols` / `cell_heap_size` is non-zero. All **before** anything is sized from them.
4. The payload's length is measured against the declared geometry — `len(counts) == rows*cols*cell_rows*cell_cols`, `len(registers) == rows*cols*2^cell_precision`, `len(cells) == rows*cols` — before any grid or matrix is allocated. A declared grid larger than the payload carries costs nothing.
5. `0x07 0x05` (and the retired `0x07 0x04`) reads `cells` as `cell_key_type`, which must be one of §3.5's fourteen names, with §3.5 rule 3's relabel limits. A grid whose cells hold no key requires `cell_key_type` `"u64"`, and a cell holding no key is handed to the UnivMon decoder under `"u64"`.
6. The three variable-size counters rebuild each cell **through that counter's own decoder** — the cell's blocks are wrapped back into the counter's envelope and handed to it — so every rule that decoder enforces holds for a Hydra cell too: KLL's level layout and `k` / `m` bounds (`0x07 0x00`), HLL's register count (`0x07 0x03`), UnivMon's per-layer geometry and heap runs (`0x07 0x05`; a retired `0x07 0x04` cell is first rewritten in the current §3.15 shape, its `l2` dropped). The two tiled matrix variants (`0x07 0x01` / `0x07 0x02`) do not: their cells are cut out of the flat `counts` run and built directly from storage, never through the counter's own `from_asapv1`, so what guards them is rule 3's geometry bounds and rule 4's length check and nothing further. There is nothing left for a counter decoder to check — a fixed-size matrix has no state beyond its cells — but a Go implementer must not expect a nested decode to run there.
7. `schema` is re-validated through `KeySchema::try_from`: non-empty, at most `MAX_KEY_COLUMNS` labels, no duplicates.
8. `prototype` is rebuilt as a fresh counter of the declared geometry; nothing about it is read from the payload.

Rules 3 and 4 are enforced on the **encode** side too, along with a grid whose declared `rows` / `cols` disagree with its storage, a grid mixing counter variants, a cell whose geometry differs from the prototype's, UnivMon cells mixing `OwnedDataInput` key variants, and a `prototype` holding data. So the format never emits bytes it would refuse to read back.

### 3.10: CountSketchWithHeap payload (`0x0a 0x00`)

`CountSketchWithHeap` is a Count Sketch (§3.6) paired with an `TopKHeap`, and its payload is §3.7's:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | the Count Sketch matrix, packed **row-major**, `rows*cols` cells; element type = `counter_type`, **signed** |
| 1 | `keys` | array | heap keys; element type = `key_type`; homogeneous (§3.7) |
| 2 | `heap_counts` | array | parallel to `keys`, §3.7's `heap_counts` |

**Metadata vs payload.** One schema serves both top-k sketches, with §3.7's canonical key order:

```md
metadata_version, hash_profile_id, hash_algorithm, seed_derivation, input_encoding,
seed_list, matrix_seed_index, rows, cols, counter_type, mode, heap_size, key_type
```

Wire counter types are the base Count Sketch's: **`"i32"`, `"i64"` and `"f64"`** (§3.6, Q-CS). `i32` is carried at its own width and the decoder pins it: i32 bytes do not decode into an i64 sketch, or the reverse.

**Both signed columns.** Cells and heap counts carry a sign, so a decoder must not assume monotonicity. A CountSketchWithHeap entry's count is `CountSketch::estimate`, the **median of signed cells**: under `"i32"` and `"i64"` truncated toward zero and saturating at the `i64` bounds, under `"f64"` not rounded (§3.7).

**Emitted order (cross-language contract).** §3.7's.

**Decode rules.** §3.7's rules 2 through 9 apply verbatim, with one difference:

1. `kind_id` is `0x0a 0x00`; any other id is rejected — including `0x04 0x00` (a plain Count Sketch) and `0x03 0x00` (a CountMinSketchWithHeap).

The same encode-side checks apply — the wire-representation duplicate-key check and the `cols` `u32` bound included — so the format never emits bytes it would refuse to read back. §3.7's `NaN` producer-side constraint holds here too: a heap holding the same `NaN` twice is reachable in memory and has no encoding.

`CountSketchWithL2Norm` (`countsketch_l2_norm.rs`) is a different algorithm with its own kind_id (§3.19) and is not serialized here.

### 3.11: Elastic payload (`0x0b 0x00`)

`ElasticSketch` is a heavy/light frequency estimator: a heavy hash table of `<flow_id, vote+, vote-, eviction>` buckets over a Count-Min light layer that absorbs evicted and unelected flows. Both parts are sized at construction, so both geometries live in the metadata and the payload is the two parts' raw state plus the one flag nothing else determines:

| Pos | Field | Type | Notes |
| --- | ----- | ---- | ----- |
| 0 | `flow_ids` | array | one entry per heavy bucket, dense in bucket index order; `nil` when the bucket is free, `str` otherwise; length `heavy_buckets` |
| 1 | `vote_pos` | array | i32 positive votes, parallel to `flow_ids`; `0` exactly when the bucket is free |
| 2 | `vote_neg` | array | i32 negative votes, parallel to `flow_ids` |
| 3 | `evictions` | array | bool light-layer flag, parallel to `flow_ids` |
| 4 | `stale_copies` | bool | pre-expansion copies may still sit in the half they no longer hash to |
| 5 | `light_counts` | array | the light Count-Min's counters, packed **row-major**, `light_rows*light_cols` cells; element type `i32` |

**Metadata vs payload.** The heavy table's bucket count and the light layer's dimensions are sizing parameters chosen at construction, so per the config-to-metadata rule they are descriptor fields. `light_counter_type` and `light_mode` are structural params in the Count-Min `counter_type` / `mode` sense: they fix the element type of `light_counts` and the column derivation a reader must reproduce to query it. Structural-param order is `... matrix_seed_index, heavy_buckets, light_rows, light_cols, light_counter_type, light_mode`; this is the wire contract and Go must mirror it verbatim.

**The light layer is inlined, not nested.** `ElasticSketch::light` is a `CountMinSketch<Vector2D<i32>, RegularPath, H>`. Its counters are inlined into `light_counts` and its structural params into this metadata, so an Elastic binary is **one** envelope; a nested envelope would repeat a magic, a version and a hash-spec map the outer one already carries.

**Seed indices.** Elastic hashes, so it carries the hash-spec group, derived live from the hasher's `HashProfile`. It carries exactly one seed-index key, `matrix_seed_index`, the inlined Count-Min's. The heavy part hashes every flow id at the fixed canonical seed index, a part of the algorithm rather than a profile choice, so no `canonical_seed_index` would describe it truthfully (§2).

**A free heavy bucket is msgpack `nil`.** A bucket holds a flow exactly while `vote_pos != 0` (`HeavyBucket::is_vacant`), and `ElasticSketch::update` accepts any `String`, `""` included. So an inserted empty flow id is a **reachable and genuinely occupied** bucket that `query("")` answers for, and it must not share an encoding with a free slot. `flow_ids[i]` is `nil` (`0xc0`) for a free bucket and a `str` otherwise. In every state the algorithm reaches, a free bucket's `flow_id` is empty, so the encoding is lossless. **Consequence for `sketchlib-go`:** `flow_ids` must be modelled as a nullable string slice, never as `[]string` with `""` standing in for absent.

**`stale_copies` is carried.** `expand_heavy` appends a copy of the table, doubles `heavy_buckets` and sets the flag; every duplicated resident then sits in both halves, and the half it no longer hashes to is a stale copy, dropped lazily. `stale_at` is `stale_copies && !is_vacant() && bucket_index(flow_id) != idx`, so the flag **gates** that test and nothing in the buckets replaces it: right after a `compress_heavy` or a `merge` the flag is false while buckets whose resident hashes elsewhere still legitimately exist. A decoder that ignored it would report every expanded flow **twice** from `resident_flows`, so `heavy_hitters` and `heavy_changes` double-report, and `update` would add votes to a dead copy instead of seating the arrival over it.

**`heavy_buckets` is derived, not carried.** It is the heavy table's sizing parameter and appears in the descriptor as `heavy_buckets`; the payload omits it and the decoder sets `heavy_buckets = heavy_buckets`. `heavy_buckets` is a public field, so an out-of-step value is constructible, and the encode side rejects it rather than emitting bytes with two different lengths in them.

**Emitted order (cross-language contract).** The four heavy arrays are dense over the whole table in **bucket index order**, and `light_counts` is **row-major**, the layout Count-Min packs `counts` in. Every bucket is emitted, free ones included, so two sketches holding the same state emit the same bytes and a decoded sketch re-serializes byte-identically.

**Wire-eligible configuration.** `ElasticSketch<H>` fixes its light layer to `Vector2D<i32>` + `RegularPath` in the struct definition, so the wire covers exactly that one configuration. The two names are still written into the metadata and **pinned on both sides**: `light_counter_type` reads `"i32"` and `light_mode` reads `"regular"`, so bytes from any other light layer are rejected rather than misread. `i32` is carried at its own width.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x0b 0x00`; any other id is rejected.
2. The metadata's hash spec, `light_counter_type` and `light_mode` must equal the target type's own, with `heavy_buckets` / `light_rows` / `light_cols` echoed back since those are structural and both parts are sized from them. Cross-profile bytes are rejected.
3. `heavy_buckets`, `light_rows` and `light_cols` are all non-zero, `light_rows <= 20` (`MATRIX_MAX_ROWS`, §3.2 — the light Count-Min is seeded per row), `heavy_buckets` fits an `i32` (`heavy_buckets`'s type), and `light_rows * light_cols` does not overflow. Checked **before** anything is sized from the declared geometry, so a hostile geometry never reaches an allocation.
4. `len(flow_ids) == len(vote_pos) == len(vote_neg) == len(evictions) == heavy_buckets`, and `len(light_counts) == light_rows * light_cols`, both checked before the table and the matrix are built.
5. `flow_ids[i]` is `nil` **exactly when** `vote_pos[i] == 0`. The two encode the same fact, occupancy, and a payload where they disagree describes a table no insert could produce.

Rules 3, 4 and 5 are enforced on the **encode** side too, along with `heavy_buckets == heavy.len()` and a light layer whose cell count agrees with its own dimensions (`Vector2D::unfilled` reserves without filling), so the format never emits bytes it would refuse to read back.

### 3.12: Coco payload (`0x0c 0x00`)

`CocoSketch` is the CocoSketch of SIGCOMM '21 section 4.1: a `rows x cols` table of buckets, each holding the one key it currently represents and the mass attributed to it. The table geometry is construction config, so it lives in the metadata as `rows` (the sketch's `d`, the arrays an insert scans) and `cols` (its `w`, the buckets per array), named the way Count-Min and Bloom name their grid. The payload is the bucket state alone:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `keys` | array | one entry per bucket, packed **row-major**, `rows*cols` entries; `nil` for an unoccupied bucket, `str` for an occupied one |
| 1 | `values` | array | u64 mass attributed to that bucket, parallel to `keys`; `values[i] == 0` wherever `keys[i]` is `nil` |

The two arrays are parallel, dense and equal-length. Nothing else in the struct reaches the wire: every query the sketch answers — `estimate`, `recorded_flows`, `group_by`, `estimate_with_udf`, `estimate_projected` and `estimate_substring` — is recomputed from the buckets on demand, so there is no summary to carry.

**Metadata vs payload.** `rows` and `cols` are the sketch's only construction parameters, so per the config-to-metadata rule they belong in the descriptor and the decoder sizes the table from them. Structural-param order is `... seed_list, rows, cols`. There is **no `key_type`**: a Coco key is a `String` at every entry point (`update_weighted(&str, u64)`), so the kind_id already fixes the element type of `keys`, and a field the kind_id determines does not belong on the wire.

Coco carries the hash-spec group — it hashes, and a consumer must reproduce that hash to query a key — but carries **no seed-index key**. Array `i` is hashed with `hash64_seeded(i, ..)`, starting at index `0` and walking the seed list, which is a fixed part of the algorithm rather than a profile choice (§2).

**Emitted order (cross-language contract).** The payload is dense over the whole table in **row-major index order**: bucket `(r, c)` is at position `r*cols + c` in both arrays, the same layout Count-Min packs `counts` in. Every bucket is emitted, occupied or not, so the order is the table's own and nothing has to be sorted. A decoded sketch re-serializes byte-identically.

**An unoccupied bucket is msgpack `nil`, never an empty string.** A bucket's key is `Option<String>` in memory, and `update` accepts any `&str`, `""` included. An inserted `""` produces `Some("")`: a genuinely occupied bucket that `estimate("")` answers for and that `recorded_flows` yields. Encoding a free bucket as `""` would make the two indistinguishable on the wire, and a decoder would resurrect an empty-string flow holding the free bucket's mass. So `keys[i]` is msgpack `nil` (`0xc0`) when the bucket is free and a msgpack `str` (`0xa0` for the empty key) when it is occupied. **Consequence for `sketchlib-go`:** the `keys` array is heterogeneous — nil or str — and must be modelled as `[]*string` or an equivalent nullable string, never as `[]string` with `""` standing in for absent.

**Bucket values are never negative.** Mass is `u64` and only ever grows by `+= v`, so every `values[i]` goes in the msgpack **uint** family per Section 4. Coco has nothing like Count Sketch's signed cells.

**Wire-eligible geometries.** `1 <= rows <= 20` (`MATRIX_MAX_ROWS`, §3.2) and `cols >= 1`. `cols == 0` is not representable at all — `Vector2D` derives its column mask through `cols.ilog2()`, which panics on zero — and a table with no arrays records nothing. Each is rejected on **both** sides. There is no power-of-two constraint on `cols`, since Coco folds with `% w` rather than a mask.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x0c 0x00`; any other id is rejected.
2. The metadata's hash spec must equal the target type's own, with `rows` / `cols` echoed back since those are structural and the table is sized from them. Cross-profile bytes are rejected.
3. `rows` and `cols` are both non-zero and `rows <= 20` (`MATRIX_MAX_ROWS`, §3.2 — row `i` hashes at seed index `i`). Checked **before** anything is sized from the declared geometry, so a hostile geometry never reaches an allocation and never reaches `cols.ilog2()`.
4. `len(keys) == len(values) == rows * cols` exactly, and that product must not overflow. Checked **before** the table is built, so crafted dimensions cannot drive a huge reserve.
5. `values[i] == 0` wherever `keys[i]` is `nil`. An unoccupied bucket holds no mass — `update` always elects a key into the bucket it credits — so no encoder can produce such an entry, and rejecting it keeps the decoded table canonical. This mirrors Bloom's trailing-padding rule (§3.4, rule 5).
6. **Every occupied bucket sits where its own key hashes.** Writing `(r, c)` for `(i / cols, i % cols)`, every `keys[i]` that is not `nil` satisfies `hash64_seeded(r, key) % cols == c`. `update` scans the `rows` buckets a key maps to and elects one of them, so a key can only ever be seated in the column its row folds it into; a bucket holding a key that maps elsewhere describes a table no insert could produce, and one whose mass `estimate` would never find again.
7. **No key occupies two buckets**, table-wide. An insert elects exactly one of the `rows` buckets a key maps to, so a key held twice is likewise unreachable, and it would make `recorded_flows` report one flow twice with two different masses. Rules 6 and 7 are one scan of the payload, run after rule 4 so the scan is bounded by the buckets the sender actually shipped.

Rules 3, 4, 6 and 7 are enforced on the **encode** side too: a zero dimension, a table whose bucket count disagrees with the sketch's own dimensions, and a table violating placement or uniqueness all fail to serialize. `table` is a public field, so a hand-built table is constructible; it fails here rather than on the way back in.

**What the placement check proves, and what it does not.** It is parameterized by the hasher: it recomputes `H::hash64_seeded(r, key)` for the target `CocoSketch<H>` and asks whether each key sits in the column **that** profile maps it to. So what it establishes is that the table is consistent with `H` — not that this library built it. It also cuts the other way: a table placed under one hash profile and then serialized, or decoded, under another reads as misplaced and is refused on **both** doors. For decode that is a second, independent reason on top of the metadata's hash-spec pin; for encode it is the only one, since the encoder writes whatever profile it is asked to. Nothing re-seats a misplaced table.

### 3.13: UniformSampling payload (`0x0d 0x00`)

`UniformSampling` is a priority-sampling reservoir: each update draws a 64-bit priority, the entry is inserted into a priority-ordered list, and the list is truncated to `ceil(total_seen * sample_rate)`. The retained state is the `(priority, value)` pairs plus the two running scalars nothing else determines:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `priorities` | array | u64 draw per retained entry, **ascending**; parallel to `values` |
| 1 | `values` | array | the retained samples, parallel to `priorities`; element type = `item_type` |
| 2 | `total_seen` | u64 | stream elements offered to the sampler, saturating at `u64::MAX` |
| 3 | `rng_state` | u64 | the SplitMix64 word the next priority is drawn from |

The two arrays are parallel and equal-length; the number of retained samples is `len(values)` (derived, so not stored), and the target size `ceil(total_seen * sample_rate)` is derived from the metadata and position 2.

`priorities` is **not** derivable from `values` and is carried: `merge` re-sorts both sides by priority and truncates, and `update` binary-searches the list on that key, so a payload carrying only the values would decode into a sampler that made different retention decisions from the one that was encoded. `total_seen` is likewise not derivable — two samplers holding the same 100 samples at rate `0.1` differ in their next update's target size if they have seen different stream lengths.

**Metadata vs payload.** The metadata is structural params only, in the order `metadata_version`, `sample_rate`, `item_type`:

| Key | Type | Meaning |
| ------- | ------ | --------- |
| `metadata_version` | u8 | `1` |
| `sample_rate` | f64 | the construction rate, in `(0, 1]`; with `total_seen` it fixes the retained-sample bound |
| `item_type` | string | `"f64"`; the element type of `values` |

`sample_rate` is the sampler's one sizing parameter, chosen at construction, so per the config-to-metadata rule it belongs in the descriptor. It is a property of the *stored* sampler rather than of the target type, so decode echoes it back rather than pinning it — the same treatment Count Sketch gives `rows` / `cols`. `metadata_version` and `item_type` are pinned by that comparison.

**UniformSampling omits the hash-spec group entirely.** It never hashes: `update_input` widens a numeric `DataInput` to `f64` and `update` draws a SplitMix64 priority from the sampler's own RNG. No hasher is ever invoked and the type carries no `H: HashProfile` parameter, so `hash_profile_id`, `seed_list` and a seed index have no truthful value here. This is the Q-KLL precedent.

**`item_type` is `"f64"`, exact and never widened.** The sampler stores every retained sample as `f64`; `update` takes an `f64` and `update_input` widens one to it from exactly six `DataInput` variants — `I32`, `I64`, `U32`, `U64`, `F32`, `F64` — and rejects every other, the narrow and 128-bit numeric variants (`I8`, `I16`, `I128`, `ISIZE`, `U8`, `U16`, `U128`, `USIZE`) included. The accepted set is a list, not the numeric family: a `u8` is as numeric as a `u32` and is refused all the same. The key is carried and pinned: decode rejects any other name, so `values` is read as float64 (`0xcb`) per Section 4 without a Go decoder needing the registry's element-type detail out of band.

**`rng_state` is resumable, not opaque.** It is the SplitMix64 **pre-increment** state — the word the next draw adds the golden gamma `0x9E3779B97F4A7C15` to — with the reference constants `0xBF58476D1CE4E5B9` and `0x94D049BB133111EB` and the shifts 30 / 27 / 31, all wrapping. A decoded sampler continues the same draw sequence rather than reseeding, so it retains the same samples the original would have. `merge` mixes the two states as `state ^ rotate_left(other, 19)`, falling back to the golden gamma when the result is `0`; Go must mirror both. There is no metadata `seed` key: `with_seed` writes its argument into `rng_state` with one substitution — a `seed` of `0` is stored as the golden gamma `0x9E3779B97F4A7C15`, so `with_seed(rate, 0)` and `new(rate)` open the same draw sequence — and the state evolves from there, with no `clear()` to re-seed from. That substitution is on the constructor's argument, not on the wire: `rng_state == 0` is a legal payload value, since `next_random`'s wrapping add can land on it mid-stream and SplitMix64 has no bad state, and a decoder must carry a zero through rather than repeat the constructor's substitution.

**Emitted order (cross-language contract).** Entries are written in **ascending `priority`**, ties broken by `f64::total_cmp` on the parallel value. This is required, not cosmetic: the in-memory list is priority-ordered, but the position of two entries drawing the *same* priority depends on insertion history, so an unpinned order would let a decoded sampler re-serialize to different bytes than it decoded from. Decode requires the order, which also keeps `insert_entry`'s binary search intact on the next update. An empty sampler has exactly one encoding for a given rate and RNG position.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x0d 0x00`; any other id is rejected.
2. `sample_rate` is finite and in `(0, 1]`. Checked **before** anything is derived from it: `0.0`, a negative, a value above `1`, `NaN` and the infinities are all rejected, matching the constructor's own assertion, so a crafted rate can never reach the target-size computation.
3. `metadata_version == 1` and `item_type == "f64"`; `sample_rate` is echoed back rather than pinned.
4. `priorities` and `values` have equal length.
5. `len(values) <= ceil(total_seen * sample_rate)` — the retention bound the algorithm maintains after every `update` and `merge`. More retained samples than the declared stream length and rate allow is not a state the algorithm reaches.
6. The entries are in ascending `priority`, ties ordered by `total_cmp` of the parallel value. Anything else is rejected, which makes the decoded form canonical.
7. `total_seen` and `sample_rate` **never size an allocation.** The entry vector is sized from `len(values)`, so a payload declaring `total_seen = u64::MAX` at rate `1.0` with two samples costs two samples (§3.5, rule 8).

Rules 2 and 5 are enforced on the **encode** side too, so the format never emits bytes it would refuse to read back.

A `NaN` sample is legal: `update(f64::NAN)` is legal in memory and `total_cmp` gives it a total order, so it round-trips rather than being rejected.

### 3.14: KMV payload (`0x0e 0x00`)

`Kmv` is the k-minimum-values distinct-count estimator: it hashes each key once and retains the `k` smallest 64-bit digests it has seen. The retention bound `k` is construction config and lives in the metadata, so the payload is the retained digests alone:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `hashes` | array | the retained 64-bit digests, **strictly ascending**; `len(hashes) <= k` |

The payload is a **1-element positional array `[hashes]`**, mirroring Count-Min's `[counts]`. How many digests are retained is `len(hashes)` (derived, so not stored), and the estimate is a closed form over `k` and the largest retained digest, so it is not carried either. KMV keeps no insertion counter, no displaced-weight scalar and no eviction ceiling: unlike Space-Saving's `discarded_max`, there is no running state the retained set does not already determine.

**Metadata vs payload.** `k` is the sketch's one sizing parameter, chosen at construction, so per the config-to-metadata rule it belongs in the descriptor. It is carried as a `u32`; a `k` past that field fails to serialize rather than being truncated. Structural-param order is `... canonical_seed_index, k`.

KMV carries the **hash-spec group** — it hashes, and a consumer must reproduce that hash to fold a key in — and it carries `canonical_seed_index`. It hashes each key exactly once with `hash64_seeded(DEFAULT_CANONICAL_SEED_INDEX, ..)`, the same single-digest call HLL makes, and `HashProfile::CANONICAL_SEED_INDEX` is defined as the index a single-hash sketch uses.

**Hash width.** Retained values are the 64-bit digests `hash64_seeded` returns and travel at that width, neither widened to `u128` nor narrowed. `hashes` is a msgpack array of unsigned integers under Section 4's family/width rule; a digest above `2^63` is still `uint`, never the `int` family.

**Emitted order (cross-language contract).** The retained set lives in a bounded max-heap whose array order follows the sequence the keys arrived in and does not survive a rebuild, so an unordered payload would re-serialize to different bytes than it decoded from. `hashes` is therefore written in **strictly ascending** digest order. Two sketches holding the same retained set emit the same bytes whatever order they were inserted in. Strict ascent also makes the duplicate check free: `update_with_hash` never seats the same digest twice, so equal neighbours are rejected. A decoder rebuilds the heap by reversing the run — a descending run already satisfies the max-heap invariant — so no re-heapify is needed and the rebuilt root is the largest retained digest. A sketch that retains nothing emits an empty `hashes` array beside its `k`, so an empty KMV has exactly one encoding.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x0e 0x00`; any other id is rejected.
2. The hash-spec group matches the **target hasher's** `HashProfile`. `k` is a property of the *stored* sketch rather than of the target type, so it is echoed back into the expected metadata rather than pinned — the same treatment Count-Min gives `rows` / `cols` and Space-Saving gives `capacity`.
3. `k >= 1`, checked before anything is sized. A `k` of zero has no estimate defined.
4. `len(hashes) <= k`.
5. `hashes` is strictly ascending, which rejects both a wrong order and a repeated digest.
6. `k` **never sizes an allocation.** The heap's backing vector is sized from `len(hashes)`, so a payload declaring `k = 2^32 - 1` with two digests costs two digests. The bound still governs the decoded sketch: a further digest is appended, not evicted.

The encode side enforces rules 3 and 4 as well, and rejects a sketch holding the same digest twice. It also rejects a sketch whose `k` disagrees with the retained heap's own bound: `k` and the heap are both public fields, so an out-of-step pair is constructible, and it would put a retention bound on the wire that the sketch it came from was not keeping — the treatment Elastic gives `heavy_buckets` (§3.11). So the format never emits bytes it would refuse to read back.

### 3.15: UnivMon payload (`0x10 0x01`, `0x10 0x02`; retired `0x10 0x00`)

`UnivMon` is a pyramid of `layers` layers, each a `CountSketchWithL2Norm` (§3.19) of `rows x cols` plus an `TopKHeap` of capacity `heap_size`. Every layer has the same dimensions and the same heap capacity, and layer `i` hashes at seed index `i`, so all of that is metadata or derived and the payload is the layers' raw state:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | the layers' `CountSketchWithL2Norm` counters concatenated in layer order, each layer row-major; length `layers * rows * cols` |
| 1 | `heap_lens` | array | u32 entries held by each layer's heap, one per layer |
| 2 | `keys` | array | every layer's heap keys concatenated, cut by `heap_lens`; element type = `key_type`; homogeneous |
| 3 | `heap_counts` | array | i64 heap count, parallel to `keys` |
| 4 | `candidate_complete` | array | one bool per layer |
| 5 | `bucket_size` | u64 | total weight recorded |
| 6 | `update_mode` | u8 | `0` unset, `1` standard, `2` terminal-only |

The layers' L2 accumulators are not carried: each is its row's sum of squared counters (§3.19), recomputed on decode. The retired `0x10 0x00` has the same metadata and an eight-element payload with `l2` (the layers' accumulators concatenated in layer order, `i64`) at position 1 and the fields above shifted by one; a decoder reads it, drops `l2`, and recomputes. It is never encoded.

**A layer's `CountSketchWithL2Norm` is inlined, not nested.** The layer's `counts` are appended to the outer sketch's own positional arrays, and its `rows` / `cols` / `seed_index` come from the outer metadata plus the layer's position. No nested envelope, magic, version or metadata map is emitted per layer.

**Metadata vs payload.** `layers`, `rows`, `cols` and `heap_size` are `new`'s four arguments — configuration that shapes the payload, so the descriptor carries them and every derived length is checked rather than re-stored. `key_type` is a structural param in the §3.5 sense: it fixes the element type of `keys`, and the payload cannot be read without it. One `key_type` covers every layer; a pyramid whose layers mix `OwnedDataInput` variants has no single one and fails to serialize, as a Space-Saving summary does. Structural-param order is `layers, rows, cols, heap_size, key_type`.

**Rows past one key hash (`0x10 0x02`).** A row reads its column from a `ceil_log2(cols)`-bit slice and its sign from one bit of a 128-bit key hash, so one hash serves `rows_per_key_hash = floor(128 / (ceil_log2(cols) + 1))` rows. A pyramid with more rows than that, or more than `MATRIX_MAX_ROWS` (20), cuts each layer's rows into blocks of `rows_per_key_hash`: block `b` of layer `i` hashes the key at seed index `i + 20 b` (seed `seed_list[i] * (b + 1) + b`, wrapping `u64`) and places its rows exactly as block 0 does, so every row is an independent draw. Such a pyramid is kind `0x10 0x02`: the payload above unchanged, and metadata version 2 = the `0x10 0x01` map followed by `rows_per_key_hash` (u32) and `key_hash_seeds` (array of u64: every layer's block seeds, layer-major, block 0 first). `1 <= rows <= UNIVMON_MAX_ROWS` (64). A decoder refuses seeds other than these. Every pyramid within one hash and 20 rows is still `0x10 0x01`, byte for byte.

UnivMon carries the hash-spec group — it hashes, and a consumer must reproduce that hash to query a key — but carries **no seed-index key**. It hashes the bottom-layer finder at `UNIVMON_BOTTOM_LAYER_SEED_INDEX` unconditionally: a fixed part of the algorithm, not a profile choice, exactly as Space-Saving's index 0 is (§3.5). The per-layer counter seed index *is* a real value, but it equals the layer's position, so it is derived and not stored, and the encoder rejects a layer whose seed index is not its position. `UnivMon` has no hasher type parameter, so its metadata is derived from `DefaultXxHasher`'s `HashProfile` — read live, never hardcoded — and a custom-profile envelope is different bytes and is rejected on decode.

`update_mode` and `candidate_complete` are both **carried**:

- `update_mode` is acquired from the first update rather than configured, and it selects the query recurrence (`calc_terminal_g_sum` versus the standard layer recurrence). A decoder that guessed it would answer entropy and cardinality from the wrong reconstruction.
- `candidate_complete` is not derivable. `len < heap_size` implies complete, but a full heap is ambiguous — exactly-filled-never-evicted and evicted-since look identical — and `mark_candidates_incomplete`, the OctoSketch delta path, lowers the flag with no observable trace. A decoder that re-derived it from heap fullness would call an evicted-from layer complete: `top_layer_complete()` would report it, and terminal-mode g-sums with `count_every_key = false` (entropy) would drop their `l2 / sqrt(heap_size)` threshold.

`bucket_size` is the exact L1 and is not recoverable from the counters, so it is carried. Everything else UnivMon reports — the layers' `l2`, `estimate_l2`, `estimate_entropy`, `estimate_cardinality` — is recomputed from the layers and appears nowhere.

**Every layer is a CountSketchWithL2Norm.** `kind_id` fixes the per-layer counter, so the wire spells out each layer's CountSketchWithL2Norm state directly with no tag — the same rule that keeps a variant tag out of every other payload. Another per-layer counter needs either a new metadata structural param naming it, as Count-Min does with `counter_type`, or a new `kind_id`.

**Emitted order (cross-language contract).** Layers ascend, `0 .. layers`, in every array. Within a layer, heap entries are in descending `count`, ties broken by heap key order (§3.5). This is required, not cosmetic: `TopKHeap`'s array order follows the sift path and does not survive a rebuild, so an unordered payload would re-serialize to different bytes than it decoded from. The heap's digest index (`slots`, `positions`) is rebuilt from the entries, so no index reaches the wire and no crafted payload can point one out of bounds or into a cycle.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x10 0x01`, or the retired `0x10 0x00`, which selects the eight-element layout; any other id is rejected.
2. The hash-spec group matches `DefaultXxHasher`'s `HashProfile`. `layers`, `rows`, `cols`, `heap_size` and `key_type` are properties of the stored sketch, so they are echoed back rather than pinned.
3. `layers`, `rows`, `cols` and `heap_size` are **all non-zero**, and `layers <= 19` (`UNIVMON_MAX_LAYERS`). All of it is checked **before** the per-layer geometry vector is built, so it is the first thing standing between a declared shape and an allocation. The ceiling is a seed bound: layer `i` hashes at seed index `i`, and the layer finder hashes at `UNIVMON_BOTTOM_LAYER_SEED_INDEX` (19), so a 20th layer would share the finder's seed. The ceiling is checked on **both** doors; the four non-zero checks are the decode door's, since only a decoder is handed a shape it did not build.
4. `key_type` is one of §3.5's fourteen names; the `keys` array is read **as** that type, with §3.5 rule 3's relabel limits; and `keys` and `heap_counts` have equal length. A pyramid whose heaps hold no key requires `key_type` `"u64"`.
5. A declared `layers` far larger than the payload carries costs nothing: rule 3's ceiling caps the per-layer geometry vector before it is built, and rule 6 measures its total cell count against `len(counts)` before any matrix is. (A retired `0x10 0x00` payload's `l2` is not measured; it is dropped.)
6. `len(heap_lens) == len(candidate_complete) == layers`; every layer's `rows` and `cols` are non-zero and `rows <= 20` (`MATRIX_MAX_ROWS`, §3.2 — a layer is a CountSketchWithL2Norm matrix; `cols.ilog2()` panics on zero) and its geometry fits the 128-bit key hash, `(ceil_log2(cols) + 1) * rows <= 128` (§3.19); the layers' total cell count is computed with checked arithmetic and must equal `len(counts)`; and `len(keys) == len(heap_counts) == sum(heap_lens)`.
7. Each layer's entry count is `<= heap_size`, and no key appears twice within a layer — judged on the key's wire representation before any entry is seated, exactly as §3.7's rule 7 describes, since a layer's heap is rebuilt through the same code. `heap_size` **never sizes an allocation**: each heap reserves `min(entries this layer carries, heap_size, 1024)` and grows from there, so a crafted `heap_size` costs nothing and an honest one reserves no more than 1024 slots up front. It still fixes the decoded heap's capacity.
8. Every layer's L2 accumulators are recomputed from its counters, as §3.19's rule 7 does for a stand-alone CountSketchWithL2Norm; the encoder rejects a layer whose cached accumulator disagrees.
9. `bucket_size` fits this target's `usize`.
10. `update_mode` is `0`, `1` or `2`; any other value is rejected.
11. Each layer's heap entries are in the emitted order above; any other order is rejected.

The encode side enforces the same shape rules — a `layers` past 64, a layer that is not the declared size, a layer hashing at another layer's seed index, mixed or 128-bit keys, a layer count that disagrees with the declared `layers` — and rule 7, so the format never emits bytes it would refuse to read back: a layer heap holding the same `NaN` twice (§3.7's producer-side constraint) fails to serialize.

### 3.16: Two-tier UnivMon payload (`0x11 0x01`; retired `0x11 0x00`)

`UnivMonTwoTier` is UnivMon with two tiers: layers `0 .. elephant_layers` use `elephant_rows x elephant_cols` counters and the rest use `mouse_rows x mouse_cols`. Nothing else about it differs, so it **shares §3.15's payload byte for byte** and differs only in its metadata — the way HLL Classic and Ertl-MLE share one payload and differ only by `kind_id`:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | the layers' `CountSketchWithL2Norm` counters concatenated in layer order, each layer row-major; length is the layers' total cell count under the two-tier layout |
| 1 | `heap_lens` | array | u32 entries held by each layer's heap, one per layer |
| 2 | `keys` | array | every layer's heap keys concatenated, cut by `heap_lens`; element type = `key_type`; homogeneous |
| 3 | `heap_counts` | array | i64 heap count, parallel to `keys` |
| 4 | `candidate_complete` | array | one bool per layer |
| 5 | `bucket_size` | u64 | total weight recorded |
| 6 | `update_mode` | u8 | `0` unset, `1` standard, `2` terminal-only |

The retired `0x11 0x00` is to this section what the retired `0x10 0x00` is to §3.15: the same metadata, with the layers' `l2` accumulators at payload position 1, read and dropped on decode and never encoded.

**Metadata vs payload.** `UnivMonTwoTier::new`'s arguments are the configuration, so the descriptor carries `layers`, `elephant_layers`, `elephant_rows`, `elephant_cols`, `mouse_rows`, `mouse_cols` and `heap_size`, in that order, followed by the heaps' `key_type`. Layer `i`'s dimensions are the elephant pair while `i < elephant_layers` and the mouse pair after — **derived**, so no per-layer geometry is stored, and a pyramid whose every layer is an elephant falls out of the same rule with no special case. The hash-spec discussion, the absent seed-index key, the `L2HH` no-variant-tag rule and the treatment of `update_mode` / `candidate_complete` / `bucket_size` are all exactly §3.15's.

**Emitted order (cross-language contract).** Identical to §3.15's. A decoded pyramid re-serializes byte-identically.

**One state, more than one encoding.** The round trip above is exact, but the reverse is not: two pyramids in identical layer state can emit different bytes. `elephant_layers` reaches the layout only through `min(elephant_layers, layers)`, so every value at or above `layers` builds the same all-elephant pyramid while writing a different number into the descriptor; and the mouse pair is written whether or not a mouse layer exists, so an all-elephant pyramid still carries `mouse_rows` / `mouse_cols` on the wire. Neither is canonicalized on either door. A consumer comparing two pyramids must compare the decoded layers, not the bytes.

**Decode rules.** §3.15's rules, with the two-tier layout in place of the single geometry:

1. `kind_id` is `0x11 0x01`, or the retired `0x11 0x00`, which selects the eight-element layout; any other id is rejected.
2. The hash-spec group matches `DefaultXxHasher`'s `HashProfile`; the seven layout fields and `key_type` are echoed back rather than pinned.
3. `layers`, `heap_size` and **all four** tier dimensions — `elephant_rows`, `elephant_cols`, `mouse_rows`, `mouse_cols` — are non-zero, and `layers <= 19` (`UNIVMON_MAX_LAYERS`, §3.15's rule 3: the same seed ceiling, split across the doors the same way — the ceiling on both, the non-zero checks on the decode door). All of it is checked before the per-layer geometry is built. **A tier no layer materializes must still declare non-zero dimensions.** An all-elephant pyramid carries a `mouse_rows` / `mouse_cols` pair on the wire all the same (see "One state, more than one encoding"), and a pyramid decoded with a zero pair panics the first time it is merged against a normally built one, whose constructor asserts all four are positive. `elephant_layers` carries no bound of its own; it only ever reaches the layout through `min(elephant_layers, layers)`.
4. Rule 3's ceiling caps the derived per-layer geometry before it is built, and §3.15's rule 6 measures its total cell count against `len(counts)` before any matrix is, so a crafted `layers` or tier width costs nothing.
5. §3.15's rules 4, 6, 7, 8, 9, 10 and 11 apply verbatim over the derived per-layer geometry — including the recomputed per-layer L2 accumulators and the per-layer 128-bit hash-budget check (§3.19).

The encode side enforces §3.15's shape rules and rule 7 over the two-tier layout, the `layers <= 19` ceiling included.

**`UnivMonPool` is not a wire kind.** It is a `Vec<UnivMon>` free list of pre-allocated scratch `UnivMon`s — `0x10 0x01`'s type, not this section's — beside a `total_allocated` counter: an allocator, not a sketch, with nothing an observer could query. `0x11 0x01` is `UnivMonTwoTier`'s alone.

### 3.17: ExponentialHistogram payload (`0x13 0x00`)

`ExponentialHistogram` is a sliding window over sketch-bearing buckets. `window` and `k` are chosen at construction, so per the config-to-metadata rule they live in the metadata, whose keys are `metadata_version`, `window`, `k`. The payload is the buckets and what the buckets themselves record:

| Pos | Field | Type | Notes |
| --- | ----- | ---- | ----- |
| 0 | `buckets` | array | one inlined EhBucketSketch triple per bucket (§3.18), **oldest to newest** |
| 1 | `sizes` | array | u64 aggregate size, parallel to `buckets`; each `>= 1` |
| 2 | `min_times` | array | u64 earliest timestamp, parallel to `buckets` |
| 3 | `max_times` | array | u64 latest timestamp, parallel to `buckets`; `min_times[i] <= max_times[i]` |
| 4 | `prototype` | array | the EhBucketSketch triple new buckets are cloned from |

The four bucket arrays are parallel and equal-length. **The bucket count is not carried**: it is `len(buckets)`, derived, so no declared count exists for a crafted payload to inflate.

**Metadata vs payload.** `window` and `k` are the histogram's two construction parameters — they shape the merge policy the way Count-Min's `rows` / `cols` shape its matrix — so they are the descriptor, in the order `metadata_version`, `window`, `k`. Both are properties of the *stored* histogram rather than of the target, so decode echoes them back rather than pinning them, and `k >= 1` is enforced by range on both sides.

**No hash-spec group.** The histogram itself never hashes. Its buckets' sketches do, differently per variant, and three variants do not hash at all — so no single hash spec on `0x13 0x00` could be truthful, and per Q-KLL a field with no truthful value must not exist. The hash spec that matters is the one inside each bucket's own `descriptor`, written by the sketch that owns it and validated by that sketch's decoder.

**`size` is genuine state.** It counts the updates folded into a bucket — 1 on creation, summed on merge — and is not recoverable from the sketch: an HLL bucket that saw the same key five times has `size = 5` and cardinality 1.

**`l2_mass` and `merge_norm` are derived and are not carried.** `compute_l2_mass(s)` is `s.eh_l2_mass().unwrap_or(0.0)`, and `eh_l2_mass` answers `Some` only for the `CountSketchWithL2Norm` and `UnivMon` arms; both are pure functions of the sketch's decoded state, and both call sites that write the field assign exactly `compute_l2_mass(&bucket)`. `infer_merge_norm(&prototype)` reads `supports_norm` and is a pure function of the prototype's variant. So the decoder recomputes both, per the derived-field rule that keeps Count-Min's `l1` / `l2` off the wire, and the encoder rejects a histogram whose cached `l2_mass` disagrees with its sketch or whose `merge_norm` disagrees with its prototype.

**The prototype carries its full state.** Nothing constrains it to be empty: `new(k, window, eh_type)` takes whatever the caller hands it, and `update_with` clones it for every new bucket without ever mutating it. A prototype seeded with data therefore seeds every future bucket, so it is carried as a full EhBucketSketch triple, the same shape a bucket uses.

**Emitted order (cross-language contract).** Buckets are emitted **oldest to newest**, the order `ExponentialHistogram::payload` maintains and the order the merge rules depend on: `merge_volumes_l1` walks the vector backwards comparing adjacent sizes, and `find_l2_merge_candidate` accumulates the mass of everything newer. Reversing or reordering would change which buckets merge next. `sizes`, `min_times` and `max_times` follow the same index order, and each bucket's triple is emitted at its own index, so a decoded histogram re-serializes byte-identically.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x13 0x00`; any other id is rejected.
2. The metadata is exactly `{metadata_version, window, k}`; an unknown key or a missing key is rejected. `window` and `k` are properties of the stored histogram rather than of the target, so they are echoed back into the expected block.
3. `k >= 1`.
4. `len(sizes) == len(min_times) == len(max_times) == len(buckets)`. Checked before any bucket is rebuilt.
5. Each `sizes[i] >= 1` — a bucket enters the histogram at size 1 and only grows by merging — each `sizes[i]` fits this target's `usize`, and `min_times[i] <= max_times[i]`.
6. **The buckets are oldest to newest**: a bucket may not begin before its predecessor ends. With rule 5's `min_times[i] <= max_times[i]` beside it, that pins the whole chain — `min_time[i] <= max_time[i] <= min_time[i+1]` over every adjacent pair. The emitted order above says why it matters; this is the door that enforces it, one adjacent pair at a time as the buckets are rebuilt.
7. Each bucket triple and the prototype are decoded by §3.18's rules, so a feature-gated id, an unknown id, a crafted geometry or a foreign hash profile inside any bucket rejects the whole histogram.
8. **Every bucket's nested `kind_id` equals the prototype's.** Every bucket is a clone of the prototype, so one naming a different algorithm could never have been produced — and it would refuse to merge on the first query that reached it.
9. Nothing is sized from a declared count. `k` sizes no allocation, and the bucket count is the payload's own array length, so a hostile `k` or a hostile parallel-array length costs nothing.
10. `l2_mass` and `merge_norm` are recomputed, never read.

Rules 3, 5 and 6 are enforced on the **encode** side too, along with rule 10's two consistency checks. Rule 8 is the decode door's alone: `payload` and `prototype` are public fields, so a histogram whose buckets do not match its prototype can be assembled by hand, and it serializes — the bytes are refused when they are read back. Rule 4 needs no encode-side check: the four arrays are built by three walks of the same bucket vector — one that fills `buckets` and `sizes` together, then one each for `min_times` and `max_times` — and every walk visits every bucket, so the four come out parallel by construction whatever order they are built in.

### 3.18: EhBucketSketch payload (`0x14 0x00`)

`EhBucketSketch` is a union over ten sketch algorithms. Its encoding is one positional triple, and that triple is the unit that travels wherever an `EhBucketSketch` appears:

| Pos | Field | Type | Notes |
| --- | ----- | ---- | ----- |
| 0 | `kind_id` | bin | the nested variant's own registry `kind_id`, the same bytes the envelope would carry (2 bytes today) |
| 1 | `descriptor` | bin | that variant's own ASAPv1 metadata block, verbatim |
| 2 | `state` | bin | that variant's own ASAPv1 payload block, verbatim |

All three are msgpack `bin` (`0xc4` family) — never `str`, never an array of integers. The standalone `0x14 0x00` payload **is** this triple; an `ExponentialHistogram` bucket inlines the same triple as a nested 3-element array. One encoding, two places.

**A nested block is the variant's own envelope with the framing stripped.** `magic`, `version`, `kind_id_len`, `metadata_len` and `payload_len` are dropped, since the enclosing msgpack supplies the lengths; `kind_id`, `metadata` and `payload` survive unchanged. Two consequences a reader must act on:

- The encoding of each variant is, byte for byte, the section that variant already has. There is nothing new to specify per variant.
- Every geometry check, allocation guard, structural-param cross-check and hash-profile pin the variant already enforces runs on a nested block untouched. Bytes hashed under a different profile do not decode into an `EhBucketSketch`, exactly as they do not decode into the bare sketch.

The `kind_id` is carried rather than a name, because Section 1's registry is already the single place that maps an algorithm to an id: a parallel name namespace would be a second place to keep in sync. A bucket's `descriptor` repeats that sketch's metadata map, which is not pure redundancy — a bucket's descriptor genuinely varies per bucket, since `UnivMon`'s `key_type` is derived from the keys its heaps hold, so two buckets of the same histogram can legitimately carry different descriptors.

**Metadata vs payload.** The union has no construction configuration of its own: which algorithm it holds, and that algorithm's configuration, both belong to the value being carried rather than to the wrapper. So `0x14 0x00`'s metadata is `metadata_version` alone, and `kind_id` sits at position 0 of the payload — read before `descriptor` and `state`, which is all a positional decoder needs. This is what keeps the encoding identical in both places: an EH bucket has no metadata map of its own to put an id in.

**No hash-spec group.** `EhBucketSketch` does not hash; the sketch inside it does, each in its own way, and three of the ten — `Kll`, `DdSketch`, `UniformSampling` — do not hash at all. A hash-spec group on the wrapper would have no truthful value, so per Q-KLL it does not exist. Every hash spec on the wire is the one inside a `descriptor`, written by the variant that owns it.

**Nested kind_ids**

| Nested `kind_id` | Registry name | Rust arm | Build |
| ---------------- | ------------- | -------- | ----- |
| `0x01 0x02` | HLL Ertl-MLE | `Hll(HyperLogLog<Ertl>)` | always |
| `0x02 0x00` | Count-Min | `CountMinSketch(CountMinSketch<Vector2D<i32>, FastPath>)` | always |
| `0x04 0x00` | Count Sketch | `CountSketch(CountSketch<Vector2D<i32>, FastPath>)` | always |
| `0x05 0x01` | DDSketch | `DdSketch(DdSketch)` | always |
| `0x05 0x00` | DDSketch, retired: decoded into the same arm, never encoded | `DdSketch(DdSketch)` | always |
| `0x06 0x00` | KLL compact | `Kll(Kll)` | always |
| `0x0b 0x00` | Elastic | `ElasticSketch(ElasticSketch)` | always |
| `0x0c 0x00` | Coco | `CocoSketch(CocoSketch)` | always |
| `0x0d 0x00` | UniformSampling | `Uniform(UniformSampling)` | `experimental` |
| `0x10 0x01` | UnivMon | `UnivMon(UnivMon)` | always |
| `0x19 0x01` | CountSketchWithL2Norm | `CountSketchWithL2Norm(CountSketchWithL2Norm)` | always |

The retired `0x10 0x00` and `0x19 0x00` (§3.15, §3.19), which also carried `l2`, still decode into the `UnivMon` and `CountSketchWithL2Norm` arms through those variants' own decoders, `l2` dropped and recomputed; the encoder writes only `0x10 0x01` and `0x19 0x01`. They are the same arms, not further entries among the ten.

**Each id names one algorithm, and its siblings are not it.** `0x01 0x01`, `0x01 0x03`, `0x01 0x04` and `0x06 0x01` are rejected as unknown here: the arms hold `HyperLogLog<Ertl>` and the compact `Kll` and nothing else. `CountMinSketch` and `CountSketch` both hold `Vector2D<i32>` on the `FastPath`, so their descriptors carry `counter_type = "i32"` and `mode = "fast"`; `i32` is never widened, since a nested sketch must decode back into the arm it was stored as (Q-CS).

**Feature-gating contract (cross-language; Go must honour it).**

1. The nested-id namespace is **fixed and identical in every build**. All thirteen ids (the ten encoded ones plus the retired `0x05 0x00`, `0x10 0x00` and `0x19 0x00`, which decode into the DDSketch, UnivMon and CountSketchWithL2Norm arms) dispatch whether or not the `experimental` feature is on. An id is registry bytes, never an enum ordinal and never a discriminant, so no id's meaning can shift because a variant is compiled out.
2. A decoder built **without** `experimental` that meets `0x0d 0x00` **fails closed**, before the blocks are assembled into anything, with an error naming the variant (`UniformSampling`) **and** the feature. It never misparses, skips, substitutes another variant, or falls through the unknown-id path.
3. An encoder built **without** `experimental` can never emit that id: the enum arm does not exist.
4. An id outside the thirteen is rejected as unknown.
5. The id-to-name lookup exists for **error messages only**. Encoding and decoding both dispatch on the bytes; the name influences neither.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x14 0x00`; any other id is rejected. The metadata is `metadata_version = 1` and nothing else; an unknown key or a missing key is rejected.
2. The nested `kind_id` is one of the ten encoded ids or the three retired ones (`0x05 0x00` in the table, and `0x10 0x00` / `0x19 0x00` above); anything else, **including a sibling algorithm's id within the same family**, is rejected as unknown — and rejected **before** the triple is assembled into an envelope. Nothing is ever built from an id the table does not carry, so an id too long for the envelope's one-byte `kind_id_len` field never reaches the framing that would have to hold it: it draws the same unknown-id error as any other stranger.
3. A nested id this build does not carry is rejected before `descriptor` and `state` are assembled into anything, with an error naming the variant and the feature. The availability check runs **first**, ahead of rule 2's: a feature-gated id is a known id, so `0x0d 0x00` in a build without `experimental` always draws the feature error and never the unknown-id one.
4. `descriptor` and `state` are handed to that variant's own decoder, wrapped in the variant's own `kind_id`. Every check that decoder makes applies here: geometry bounds, length agreement, allocation guards, and the hash-profile pin.
5. A `descriptor` / `state` pair that does not belong to the declared id fails inside that variant's decoder; no partial state is produced.
6. A `descriptor` carries no `admission_rate`.

The encode side re-splits the bytes the variant produced and rejects an id that is not the arm's own, so the tag and the blocks can never disagree.

### 3.19: Count-Sketch-with-L2-norm payload (`0x19 0x01`; retired `0x19 0x00`)

`CountSketchWithL2Norm` is a Count Sketch whose rows also keep a running L2 accumulator in memory. Its counters are always `i64` and its column derivation is fixed by the algorithm, so — unlike Count-Min (§3.2) and Count Sketch (§3.6) — its metadata carries neither a `counter_type` nor a `mode`: `kind_id` already determines both. What is left is the geometry and the seed-list index it hashes with:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | packed **row-major**, `rows*cols` cells; `i64`, **signed** |

The retired `0x19 0x00` has the same metadata and the payload `[counts, l2]`, `l2` one `i64` accumulator per row. A decoder reads it, drops `l2` unchecked, and recomputes; it is never encoded.

**Metadata vs payload.** `rows`, `cols` and `seed_index` are chosen at construction (`CountSketchWithL2Norm::with_dimensions_and_seed_index`), so per the config-to-metadata rule they live in the descriptor and the payload omits them. Structural-param order is `seed_index, rows, cols`, mirroring Count-Min's `matrix_seed_index, rows, cols, ...`.

`seed_index` is **not** a profile constant. Count-Min's `matrix_seed_index` is `H::MATRIX_SEED_INDEX`, read off the hasher; a CountSketchWithL2Norm's seed offset is per-instance state a caller chose, and UnivMon gives layer `i` the value `i`. So it is a **structural param echoed back on decode**, not a hash-spec field pinned against the target — the same treatment `rows` / `cols` get.

**`l2` is recomputed, not carried.** In memory each row keeps an exact `i128` sum of its counters' squares, each square capped at `2^63`; every write removes the old counter's term and adds the new one's in O(1), and `merge` recomputes the sum from the counters. Read clamped at `i64::MAX` it is `min(sum(counts[row]^2), i64::MAX)`: a capped term alone already reaches `i64::MAX`, so the cap changes nothing once clamped, and a decrement after saturation lands on the true value. No path moves counters without the accumulator. So the decoder recomputes each row's accumulator from `counts`, and the encoder rejects a cached value that disagrees (Q-DERIVED).

**The shared sub-payload.** Position 0 is the CountSketchWithL2Norm sub-payload. When a CountSketchWithL2Norm is a UnivMon layer it is **inlined**, not wrapped: the layer's `counts` are appended to the outer sketch's own positional arrays, and its `rows` / `cols` / `seed_index` are derived from the outer metadata plus the layer's position.

**Emitted order (cross-language contract).** `counts` is row-major, row 0 first. There is one encoding per state, so a decoded sketch re-serializes byte-identically, and an empty sketch has exactly one encoding.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x19 0x01`, or the retired `0x19 0x00`, which selects the `[counts, l2]` layout; any other id is rejected.
2. The hash-spec group matches the **target hasher's** `HashProfile`. `seed_index`, `rows` and `cols` are properties of the *stored* sketch, so they are echoed back into the expected metadata rather than pinned.
3. `rows` and `cols` are both non-zero and `rows <= 20` (`MATRIX_MAX_ROWS`, §3.2). Checked before the matrix is built: the column mask is derived from `cols.ilog2()`, which panics on `cols == 0`.
4. The geometry fits one key hash: `(ceil_log2(cols) + 1) * rows <= 128`. CountSketchWithL2Norm never draws per row — one `hash128_seeded(seed_index, key)` supplies every row, `ceil_log2(cols)` column bits at offset `r * ceil_log2(cols)` and one sign bit at `127 - r` — so a geometry needing more bits than the hash carries has no valid cell mapping at all (§3.2).
5. `len(counts) == rows * cols` exactly, checked **before** the allocation, so crafted dimensions cannot drive a huge reserve.
6. (Retired `0x19 0x00` only.) `l2` is read as an array of `i64` and dropped; its length and values are not checked, since nothing is built from it.
7. Each row's L2 accumulator is recomputed as `min(sum(counts[row]^2), i64::MAX)`. On the encode side, a cached accumulator that differs from this value is rejected.
8. `seed_index` is **less than the declared `seed_list`'s length**. This is the stand-alone sketch's rule, on both doors. It does not reach an **inlined** UnivMon layer, whose index is its own position (§3.15) and is checked against that instead.

Rules 3, 4, 5, 7 and 8 are enforced on the **encode** side too — a matrix whose cell count disagrees with its own dimensions fails to serialize, as Count Sketch's does, and so do a geometry that outruns the 128-bit hash budget and a seed index past the hasher's seed list — so the format never emits bytes it would refuse to read back.

### 3.20: UnivMon-Q payload (`0x1a 0x00`)

`UnivMonQ` encodes each numeric value into an order-preserving `u64` key, keeps one `PackedCountSketch` and one bounded candidate table per layer, and keeps a coordinated bottom-k sample of stream *occurrences* keyed by `(source_id, local_sequence)`. The whole `UnivMonQConfig` is construction config, so the per-layer column counts, the hash layout and each layer's candidate capacity are all derived and the payload is raw state only:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counters` | array | the layers' Count Sketch rows concatenated in layer order; layer `i`'s run is `rows` rows of `cols(i)` counters each, **row-major**, so its row stride is `cols(i)` and its run is `cols(i) * rows` long; element type = `counter_type` |
| 1 | `candidate_lens` | array | u32 candidates held at each layer, one per layer |
| 2 | `candidate_keys` | array | u64 candidate keys concatenated, cut by `candidate_lens` |
| 3 | `candidate_scores` | array | u64 recorded score, parallel to `candidate_keys` |
| 4 | `ever_evicted` | array | one bool per layer |
| 5 | `count` | u64 | observations recorded, duplicates included |
| 6 | `min` | u64 or nil | order-preserving encoding of the exact minimum; nil when empty |
| 7 | `max` | u64 or nil | order-preserving encoding of the exact maximum; nil when empty |
| 8 | `source_id` | u64 | identity the occurrence priorities are drawn from |
| 9 | `next_sequence` | u64 | next local sequence number |
| 10 | `occurrence_priority_high` | array | u64 high word of each retained occurrence's 128-bit priority |
| 11 | `occurrence_priority_low` | array | u64 low word, parallel |
| 12 | `occurrence_keys` | array | u64 key, parallel |

**Metadata vs payload.** Everything in `UnivMonQConfig` shapes the payload and is chosen at construction, so it all lives in the descriptor, in the order `seed_index`, `layers`, `top_layer_cols`, `cols_halving_period`, `rows`, `counter_type`, `heap_size`, `ordered_samples`. Every per-layer column count and the whole hash layout follow from those, so neither is stored.

**Layer `i`'s column count, `cols(i)`, in full**, since no combination of the field names gives it away:

```md
shift    = (cols_halving_period == 0) ? 0 : i / cols_halving_period
cols(i)  = max(top_layer_cols >> shift, min(heap_size, top_layer_cols))
```

Two parts a reader has to get exactly right. A `cols_halving_period` of `0` means **no halving at all**, not "halve every layer" — the shift is forced to zero and every layer has `top_layer_cols` columns. And the `max` against `min(heap_size, top_layer_cols)` is a **recovery floor**: however deep the halving goes, a layer never narrows below the number of candidates it must be able to recover, and never above `top_layer_cols`. A shift of 64 or more folds `top_layer_cols >> shift` to `0`, so the floor is what remains. Get either wrong and `len(counters)` disagrees with the declared config on some layer, and rule 5 rejects the payload.

`counter_type` is `"i32"` or `"i64"` and names the element type of `counters`, exactly as Count Sketch's does (§3.6). The domain is two names because the in-memory counter block has exactly two arms, `I32` and `I64`, and `counter_bits` accepts only `32` or `64`: there is no wider or floating arm to name. It stands in for `counter_bits` rather than joining it, since carrying both would be one field derivable from the other. Like `seed_index` for CountSketchWithL2Norm (§3.19), the hash seed here is a config value rather than a profile constant, so it is a structural param echoed back on decode.

`min` and `max` are exact stream extrema and are **not** derivable from the sketch, so they are carried; absent is msgpack **nil**, the encoding Coco already uses for a free bucket. They are nil exactly when `count == 0`, and that biconditional is checked on both sides.

`source_id` and `next_sequence` are genuinely-carried sequence state. An occurrence's priority is `hash128(seed_index ^ domain, (source_id << 64) | sequence)`, so a decoded sketch that restarted its sequence would re-draw identities it had already used and corrupt the coordinated sample the moment it was merged. `ever_evicted` is carried for the same reason `candidate_complete` is on §3.15: it is not derivable from the table beside it, and guessing it wrong is silent.

Read the flag precisely. It goes up whenever the table was **full and a key was turned away**, which includes the branch where the incumbent wins and the **incoming** key is the one dropped — nothing was displaced, and the flag is set all the same. It also goes up on a merge whose combined candidate set exceeded the capacity. So "ever evicted" means "a key has been refused a seat", not "a resident was replaced"; a table that filled exactly and has turned nothing away still reads `false`.

Two things read it, and neither is a stored threshold. A layer's flag joins the suffix scan that decides whether a terminal stratum's recovery is `complete`; when it is not, the recovered set is cut to the candidates clearing `2 * sqrt(F2 / heap_size)`, a threshold computed from the sketch at query time rather than carried. And the flags of every layer together answer `candidate_recovery_complete`, which selects the entropy estimator — the universal recurrence when recovery is complete, the coordinated occurrence sample when it is not. A decoder that re-derived the flag from table fullness would call an evicted-from layer complete, skip the cut and take the wrong estimator, with nothing anywhere to indicate a problem.

**Emitted order (cross-language contract).** Layers ascend, `0 .. layers`, in every array. Within a layer, candidates are written **ascending by key**. Occurrences are written **ascending by `(priority_high, priority_low, key)`**, the record's own total order. Both are required, not cosmetic: the candidate min-heap and the ordered sample are array orders that do not survive a rebuild — the same argument §3.5 makes for Space-Saving's arenas and §3.7 makes for `TopKHeap`. Both heaps are rebuilt from the ordered arrays on decode, so no heap index reaches the wire and a decoded sketch re-serializes byte-identically.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x1a 0x00`; any other id is rejected.
2. `counter_type` is `"i32"` or `"i64"`; any other name is rejected, and `counters` is read **as** that type, so the counters are never read at a width the metadata does not name. It does **not** follow that a relabelled payload fails. Count-Min's and Count Sketch's counter type is a Rust type parameter of the target, so their metadata comparison pins it; UnivMon-Q's is the runtime config field `counter_bits`, and the expected metadata is built from the config read out of **these same bytes**, so rule 3's comparison is satisfied by construction and cannot see a relabel. An `i32` payload relabelled `"i64"` decodes into a 64-bit sketch, and an `i64` payload relabelled `"i32"` decodes whenever every counter fits `i32`. The width is recorded, not enforced.
3. The hash-spec group matches the target's `HashProfile`; the config is echoed back rather than pinned.
4. The config is valid on its own terms before anything is sized from it: `2 <= layers <= 63`, `top_layer_cols >= 1`, `rows` odd and non-zero, and `heap_size >= 1`. Checked **before** the hash layout is built, whose `top_layer_cols - 1` underflows on `top_layer_cols == 0`. The layout then imposes two further bounds on `rows`, and they are independent:
   - `rows <= 64`, a **hard ceiling** that holds whatever `top_layer_cols` is. It guards a fixed 64-element scratch array the row estimates are read into, so it binds even where the hash has bits to spare.
   - `(ceil_log2(top_layer_cols) + 1) * rows + (layers - 1) <= 128`, the hash budget: `ceil_log2(top_layer_cols)` bucket bits plus one sign bit per row, then `layers - 1` bits for the terminal-layer field, all cut from one 128-bit key hash.

   The budget binds only at a large `top_layer_cols`. At the loosest config — `top_layer_cols = 1`, `layers = 2` — it allows 127 rows and the hard ceiling plus the odd-`rows` rule cut that to **63**. At the default config — `top_layer_cols = 4096`, `layers = 10` — the budget itself cuts it to **9**. An implementation that derived the ceiling from the hash budget alone would accept a `rows` of 127 at `top_layer_cols = 1`; the hard ceiling is what stops it.
5. `len(counters)` equals the sum over layers of `cols(i) * rows`, computed with checked arithmetic, **before** any layer is built.
6. `len(candidate_lens) == len(ever_evicted) == layers`, every `candidate_lens[i] <= heap_size`, and `len(candidate_keys) == len(candidate_scores) == sum(candidate_lens)`.
7. The three occurrence arrays are parallel and equal-length, `len <= ordered_samples`, no occurrence repeats, and an `ordered_samples == 0` config carries none.
8. `count == 0` if and only if `min` and `max` are both nil, and `min <= max` when both are present.
9. `heap_size` and `ordered_samples` **never size an allocation.** Each layer's candidate map and heap are sized from the run the payload carries, and the ordered heap is built from the occurrences it carries, so a payload declaring `heap_size = 2^32 - 1` with two candidates costs two candidates. The sketch is built field by field rather than through `with_hasher_and_source_id`, which reserves from the declared capacities.
10. No candidate key repeats within a layer, and each candidate's key hashes into the layer it is stored at.
11. Candidates are strictly ascending by key within each layer, and occurrences strictly ascending by `(priority_high, priority_low, key)`; any other order is rejected.

The encode side refuses the same states: a layer count that disagrees with the config, a layer whose Count Sketch layout is not the declared one, layers mixing counter widths, an over-capacity candidate table, a candidate at the wrong terminal layer, a duplicate or over-capacity occurrence, and an inconsistent `count` / `min` / `max` triple. So the format never emits bytes it would refuse to read back.

### 3.21: SetAggregator payload (`0x08 0x00`)

`SetAggregator` is an exact set of strings; its payload is the members:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `values` | array | the members, `str`; strictly ascending |

**Emitted order (cross-language contract).** Members are in ascending lexicographic order of their UTF-8 bytes.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x08 0x00`; any other id is rejected.
2. The metadata map is exactly `{metadata_version: 1}`.
3. Every element of `values` is a msgpack `str` holding valid UTF-8.
4. `values` is strictly ascending in that order.

The encode side refuses a member that is not valid UTF-8.

### 3.22: SetAggregatorDelta payload (`0x08 0x80`)

`SetAggregatorDelta` is the change from one `SetAggregator` snapshot to the next:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `added` | array | members only in the later snapshot, `str`; strictly ascending |
| 1 | `removed` | array | members only in the earlier snapshot, `str`; strictly ascending |

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x08 0x80`; any other id is rejected.
2. The metadata map is exactly `{metadata_version: 1}`.
3. Every element of `added` and `removed` is a msgpack `str` holding valid UTF-8.
4. `added` and `removed` are each strictly ascending in §3.21's order.
5. No member is in both `added` and `removed`.

The encode side refuses a member that is not valid UTF-8 and a delta that breaks rule 5.

### 3.23: Delta payloads (`0x01 0x81`, `0x01 0x82`, `0x02 0x80`, `0x03 0x80`, `0x04 0x80`, `0x05 0x81`, `0x0a 0x80`)

A delta is a change to the state of its **state kind**, the kind_id with the variant's top bit cleared (Section 1).

**Metadata.** A delta's metadata is its state kind's map, in that kind's order (Section 4).

**HLL** (`0x01 0x81`, `0x01 0x82`):

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `indices` | array | register indices |
| 1 | `registers` | bin | one byte per index, the register's new value |

Apply: `register[i] = max(register[i], value)`.

**Count-Min, Count Sketch** (`0x02 0x80`, `0x04 0x80`):

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `indices` | array | cell index `row * cols + col` |
| 1 | `deltas` | array | one value per index, added to that cell; element type = `counter_type` |

Apply: `counts[i] += delta`.

**CountMinSketchWithHeap, CountSketchWithHeap** (`0x03 0x80`, `0x0a 0x80`):

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `indices` | array | as Count-Min's |
| 1 | `deltas` | array | as Count-Min's |
| 2 | `keys` | array | the producer's whole heap, as §3.7's `keys`, in §3.7's order |
| 3 | `heap_counts` | array | parallel to `keys`, §3.7's `heap_counts` |

Apply: the matrix as Count-Min's; the state's heap and `key_type` become the delta's.

**DDSketch** (`0x05 0x81`; the retired `0x05 0x80` has the same payload and still decodes):

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `indices` | array | positive-store bucket indices, **signed** |
| 1 | `deltas` | array | one u64 count per index |
| 2 | `negative_indices` | array | negative-store bucket indices, **signed** |
| 3 | `negative_deltas` | array | one u64 count per index |
| 4 | `zero_count` | u64 | added to the zero count |

Apply: for each `k` in `indices`, then each `k` in `negative_indices`, the count is added to bucket `k` of its store, and `zero_count` is added to the zero count. Nothing else changes, so a receiver fed deltas holds, bucket for bucket, the state the producer built from the same samples.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is the decoder's own; any other id is rejected.
2. The metadata passes its state kind's metadata rules (§3.1, §3.2, §3.6, §3.7, §3.8, §3.10).
3. Each index array and its value array have equal length, at most the index range of rule 5, checked **before** any allocation.
4. Each index array is strictly ascending.
5. Every index is in range: `< 2^precision` (HLL); `< rows * cols` (Count-Min, Count Sketch, CountMinSketchWithHeap, CountSketchWithHeap); for DDSketch, `key(min_v) <= index <= key(max_v)`, where `key(v) = floor(ln(v) · g)`, `g = 1 / ln(gamma)`, `min_v = max(exp(-2^31 / g + 1), 2^-1022 · gamma)` and `max_v = min(exp((2^31 - 1) / g - 1), exp(709) / (2 · gamma) · (gamma + 1))`.
6. Every HLL register value is non-zero and within §3.1 rule 4's bound. Every `deltas` and `negative_deltas` element is non-zero.
7. CountMinSketchWithHeap and CountSketchWithHeap: `keys` and `heap_counts` pass §3.7's rules 4, 5, 7, 8 and 9.

Rules 3 through 7 are enforced on the **encode** side too, so the format never emits bytes it would refuse to read back.

**Apply rules.** Fail **closed** on each; a rejected delta leaves the state unchanged:

1. The state's kind_id is the delta's with the top bit cleared.
2. The state's metadata equals the delta's, key for key, `key_type` excepted for CountMinSketchWithHeap and CountSketchWithHeap.
3. An integer add that overflows rejects the delta: a `counter_type` cell, or DDSketch's total count (§3.8 rule 6).

**Exactness of a receiver.** A receiver fed a producer's deltas holds the producer's cells exactly when `counter_type` is `"i32"` or `"i64"`: integer adds are exact, and an add that would overflow rejects the delta. When `counter_type` is `"f64"` (Count-Min, Count Sketch, CountMinSketchWithHeap, CountSketchWithHeap) it holds them only up to floating-point rounding, and exactly only in special cases such as every cell and delta being an integer of magnitude below `2^53`. Each apply is one IEEE-754 add rounded to nearest, off by at most `u * |result|` with `u = 2^-53`. For a receiver that starts equal to the producer and applies `n` deltas to a cell, the cell differs from the producer's by at most the sum over `i` of `e_i + u * |r_i|`, where `r_i` is the receiver's cell after apply `i` and `e_i` is how far delta `i` is from the producer's true change in that cell; this holds provided every cell, delta and sum is finite. How large `e_i` is depends on how the producer forms the delta: one that forms `d_i` as `new - old` of its own `f64` cells has `e_i <= u * |d_i|`, so the sum is at most `2 * n * u * M` where `M` bounds every `|d_i|` and `|r_i|`; one that accumulates updates in a separate `f64` buffer carries that buffer's own summation error in `e_i`. Equality is not guaranteed, even for one apply (`old = 1.0`, `new = 1e-17`: the delta rounds to `-1.0`, the receiver holds `0.0`), and `f64` adds are not associative, so the order of applies matters. The heap of the two heap kinds is replaced, not added, and carries no such error. A consumer needing cell-for-cell equality uses `"i32"` or `"i64"` counters.

### 3.24: CountMinSketchWithSpaceSaving payload (`0x1e 0x01`)

`CountMinSketchWithSpaceSaving` is a Count-Min sketch (§3.2) paired with a Space-Saving summary (§3.5). Every update reaches both. A top-k query ranks the summary's monitored keys by their Count-Min estimate: the summary nominates the candidates and the matrix counts them. Both are **inlined**, so the payload is Count-Min's `counts` followed by §3.5's payload, its `counts` renamed `summary_counts`:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | the Count-Min matrix, packed **row-major**, `rows*cols` cells; element type = `counter_type` |
| 1 | `keys` | array | one monitored key per counter; element type = `key_type`; homogeneous (§3.5) |
| 2 | `summary_counts` | array | u64 recorded count, parallel to `keys` |
| 3 | `errors` | array | u64 error allowance, parallel to `keys`; `errors[i] <= summary_counts[i]` |
| 4 | `discarded_max` | u64 | the largest count known to have left the summary |

The summary's arenas and key index are rebuilt from the triples, and `min_count` is recomputed, exactly as in §3.5. The summary carries no `total` (§3.5). The retired `0x1e 0x00` carried a u64 `total` at position 4, before `discarded_max`; a decoder still accepts it, reads `total` and drops it, and the result re-encodes as `0x1e 0x01`. Nothing encodes `0x1e 0x00`.

**Metadata vs payload.** The descriptor keys, in canonical wire order:

```md
metadata_version, hash_profile_id, hash_algorithm, seed_derivation, input_encoding,
seed_list, matrix_seed_index, rows, cols, counter_type, mode, capacity, key_type
```

`rows` / `cols` / `counter_type` / `mode` are Count-Min's (§3.2), in Count-Min's order; `capacity` and `key_type` are §3.5's and follow them. `matrix_seed_index` describes the matrix. The summary hashes every key at seed index `0`, fixed by the algorithm, so it adds no seed-index key (§2). `capacity` is a `u32`; a summary whose capacity exceeds it fails to encode.

Wire counter types are Count-Min's: **`"i32"`, `"i64"` and `"f64"`**, pinned on decode.

**Summary weight.** An update of weight `w` adds `w` to the matrix and `ceil(w)` to the summary, saturating at `2^64 - 1`. A `w` that is not positive adds nothing to the summary.

**No `admission_rate`.** The matrix is a nested sketch and holds `p = 1` (Section 2); a sketch whose matrix holds `p != 1` fails to serialize.

**No delta kind.** CountMinSketchWithSpaceSaving has no delta.

**Emitted order (cross-language contract).** `counts` is row-major. Summary entries are in §3.5's emitted order: descending `summary_counts`, ties broken by heap key order.

**Decode rules.** Fail **closed** on each, with an error and never a panic:

1. `kind_id` is `0x1e 0x01`, or the retired `0x1e 0x00` with its six-field payload; any other id is rejected — including `0x1f 0x01` / `0x1f 0x00` (a CountSketchWithSpaceSaving, whose metadata schema is this one), `0x03 0x00` (a CountMinSketchWithHeap), `0x02 0x00` (a Count-Min) and `0x18 0x01` / `0x18 0x00` (a Space-Saving).
2. The metadata's hash spec, `counter_type` and `mode` must equal the target type's own, with `rows` / `cols` / `capacity` / `key_type` echoed back. Every key is required: a map missing one, or carrying an unknown one (`admission_rate` included), does not decode.
3. `rows` and `cols` are both non-zero and `rows <= 20` (`MATRIX_MAX_ROWS`, §3.2), checked **before** the matrix is built.
4. `key_type` is one of §3.5's fourteen names; anything else is rejected before the payload is read. The `keys` array is then read **as** that type, with §3.5 rule 3's relabel limits. An empty summary requires `key_type` `"u64"`.
5. `keys`, `summary_counts` and `errors` have equal length.
6. `len(counts) == rows * cols` exactly, checked **before** the allocation.
7. §3.5's rules 5, 6, 7, 8 and 9 hold over `capacity`, `keys`, `summary_counts`, `errors` and `discarded_max`. Duplication (rule 7) is judged **before any entry is seated**, by heap key order (§3.5), as §3.7's rule 7 judges it: two bit-identical `NaN`s are one key twice, and `+0.0` and `-0.0` are two keys. `capacity` never sizes an allocation.
8. Summary entries are in the emitted order above; any other order is rejected.

Rules 3, 6 and 7's duplicate check are enforced on the **encode** side too, as are §3.5's mixed-variant and 128-bit-key refusals and the `u32` bounds on `capacity` and `cols`. A summary seats a `NaN` key anew on every insert, since `NaN` never finds itself; a summary holding the same `NaN` twice has no encoding and fails to serialize.

### 3.25: CountSketchWithSpaceSaving payload (`0x1f 0x01`)

`CountSketchWithSpaceSaving` is a Count Sketch (§3.6) paired with a Space-Saving summary, and its payload is §3.24's with the Count Sketch matrix as `counts`:

| Pos | Field | Type | Notes |
| ----- | ------- | ------ | ------- |
| 0 | `counts` | array | the Count Sketch matrix, packed **row-major**, `rows*cols` cells; element type = `counter_type`, **signed** |
| 1-4 | `keys`, `summary_counts`, `errors`, `discarded_max` | | §3.24's |

The retired `0x1f 0x00` carried §3.24's retired `total` at position 4; a decoder still accepts it, drops `total`, and the result re-encodes as `0x1f 0x01`. Nothing encodes `0x1f 0x00`.

**Metadata vs payload.** §3.24's schema and canonical key order. Wire counter types are Count Sketch's: **`"i32"`, `"i64"` and `"f64"`** (§3.6), pinned on decode; `mode` fixes the sign derivation as well as the column (§3.6).

A top-k query ranks the summary's keys by the Count Sketch estimate, the median of signed cells. §3.24's summary weight holds: a negative update moves the matrix alone.

**No `admission_rate`, no delta kind**, as in §3.24.

**Emitted order (cross-language contract).** §3.24's.

**Decode rules.** §3.24's rules 2 through 8 apply verbatim, with one difference:

1. `kind_id` is `0x1f 0x01`, or the retired `0x1f 0x00` with its six-field payload; any other id is rejected — including `0x1e 0x01` / `0x1e 0x00` (a CountMinSketchWithSpaceSaving), `0x0a 0x00` (a CountSketchWithHeap) and `0x04 0x00` (a Count Sketch).

The same encode-side checks apply.

### 3.26: payloads not yet designed

The remaining `kind_id`s reserve a family byte with payload TBD (the Section 1 registry carries their status). Likely shape when designed:

| kind_id | Sketch | Likely payload |
| --------- | -------- | --------- |
| `0x0f 0x00` | HashSketchEnsemble | may not need serialization |
| `0x12 0x00` | NitroBatch | may want another serialization abstraction in Storage |
| `0x15 0x00` | ExponentialHistogramUnivMon (`Unstable`) | TBD |
| `0x16 0x00` | OctoSketch | TBD |
| `0x1b 0x00` | CountMinSketchFold | TBD |
| `0x1c 0x00` | CountSketchFold | TBD |

---

## Section 4: Wire encoding rules (byte-level)

This is what makes two languages emit **identical bytes**.
msgpack fixes endianness and float format; these rules fix the family/width choices that libraries otherwise make differently.

**Integer family + width rule (applies to every integer below).**
This is the single biggest cross-language trap: some Go msgpack libraries emit a *signed* `int` family for a positive `int64` while Rust's `rmp_serde` narrows it to the `uint` family. Pin it:

- A **non-negative** integer is encoded in the msgpack **uint** family (e.g. `300` gives `cd 01 2c`, uint16; `1` gives positive fixint `01`).
- A **negative** integer is encoded in the msgpack **int** family.

**Shortest forms.** An encoder writes every integer, and every `str`, `bin`, array and map length, in its shortest form. A decoder accepts any integer width and any length prefix. Every byte-identical round trip in this document starts from bytes an encoder wrote.

The Go side MUST configure its encoder to match (uint-narrowing on, shortest forms).
Golden byte-vectors lock it.

**Float fields.** Every float field is msgpack **float64** (`0xcb`). A decoder rejects an integer or a float32 in a float field, and a float in an integer field. The float fields are:

- metadata: `alpha` (§3.8), `sample_rate` (§3.13), `admission_rate` (Section 2);
- HLL HIP's `hip_est` and the retired `0x01 0x03`'s `hip_kxq0` / `hip_kxq1` (§3.1) and the retired DDSketch `0x05 0x00`'s `sum` / `min` / `max` (§3.8);
- `counts`, `heap_counts` and `deltas` elements where `counter_type` reads `"f64"` (§3.2, §3.6, §3.7, §3.10, §3.23, §3.24, §3.25);
- `items` / `values` elements where `item_type` or `cell_item_type` reads `"f64"` (§3.3, §3.9, §3.13);
- `keys` elements where `key_type` or `cell_key_type` reads `"f64"` (§3.5, §3.7, §3.9, §3.10, §3.15, §3.16, §3.23, §3.24, §3.25).

A `"f32"` key is float32 (`0xca`); a decoder rejects any other type there (§3.5).

**Metadata (msgpack map)**

- Keys are the exact ASCII strings in Section 2.
- **Canonical key order** is per kind, and **each kind's Section 3 subsection is the authority** for it. Every map opens with `metadata_version`, then the hash-spec group in the Section 2 table's order for the kinds that carry it, then that kind's structural params in the order its Section 3 subsection lists, then `admission_rate` when present (Section 2). Section 2's structural-param table groups names by meaning across kinds and is **not** an order: UniformSampling writes `sample_rate` before `item_type`, CountSketchWithL2Norm writes `seed_index` before `rows` / `cols`, and ExponentialHistogram writes `window` before `k`, in each case against the order those rows happen to appear in Section 2. Encoders MUST write in the per-kind order. (Order is irrelevant to decoding but required for byte-identical output.)
- Decoders reject **unknown keys** (Rust uses `#[serde(deny_unknown_fields)]`); v1 carries exactly the fixed field set (its values are the hasher's `HashProfile`: the standard profile or a custom one).
- Values: strings as msgpack `str`; `seed_list` as a msgpack array of integers (each per the family/width rule); all other integers per the family/width rule.

**Payload (msgpack array)**

- A msgpack **array**, elements in the Section 3 position order.
- **Every integer** below — scalar or array element, whatever its field name — follows the family/width rule above. The bullets that follow say only which *kind* of value a field holds; the encoding of an integer never varies.

*Bin fields.* `registers` (§3.1, Hydra's HLL cells in §3.9, and §3.23's HLL deltas) is msgpack `bin`, one byte per register, matching Go's `[]byte`. A nested sketch's `kind_id`, `descriptor` and `state` blocks (§3.18) are `bin` too (`0xc4` family), never `str` and never an array of integers. Nothing else in any payload is `bin`.

*Counter arrays.* Six field names carry counters, and the element type is not always keyed on a `counter_type`:

- `counts` where the kind carries a `counter_type` or `cell_counter_type` — Count-Min (§3.2), Count Sketch (§3.6), CountMinSketchWithHeap (§3.7), CountSketchWithHeap (§3.10), CountMinSketchWithSpaceSaving (§3.24), CountSketchWithSpaceSaving (§3.25) and Hydra's two matrix variants (§3.9) — is an integer array when that key reads `"i32"` or `"i64"`, and a **float64** array when it reads `"f64"`.
- `counts` where the kind carries **no** `counter_type` is fixed by the kind_id: DDSketch's `counts` and `negative_counts` (§3.8) are unsigned integers, and CountSketchWithL2Norm's (§3.19) and the UnivMon family's (§3.15, §3.16) are `i64`, signed.
- `counters` (§3.20) is UnivMon-Q's counter array under a name of its own — the only payload whose counters are not called `counts` or a prefixed form of it — and is an integer array at the width its `counter_type` names.
- `light_counts` (§3.11) is Elastic's inlined light Count-Min, `i32` integers, fixed by `light_counter_type`.
- `deltas` / `negative_deltas` (§3.23) take the element type of the cells they add to.

*Other arrays, by name.* `words` (§3.4) is Bloom's bit grid as unsigned 64-bit integers, one per packed word. `hashes` (§3.14) is KMV's retained digests as unsigned integers — a digest above `2^63` is still `uint`, never the `int` family. `l2` in the retired `0x19 0x00`, `0x10 0x00`, `0x11 0x00` and `0x07 0x04` payloads (§3.19, §3.15, §3.16, §3.9) is one `i64` accumulator per row. `indices` (§3.23) are unsigned integers, except DDSketch's `indices` / `negative_indices`, which are signed bucket indices. `heap_counts` is `i64`, or float64 in §3.7, §3.10 and §3.23 when `counter_type` reads `"f64"`. Space-Saving's `counts` and `errors` (§3.5) and the `summary_counts` and `errors` of §3.24 and §3.25 are `u64`. `levels` and `coin` (§3.3) are integer arrays; `heap_lens` and `candidate_lens` are `u32` counts; `sizes` / `min_times` / `max_times` (§3.17), `priorities` (§3.13), `values` (§3.12), `candidate_keys` / `candidate_scores` / `occurrence_keys` / `occurrence_priority_high` / `occurrence_priority_low` (§3.20) are all unsigned integers; `vote_pos` / `vote_neg` (§3.11) are `i32`.

*Key and item arrays.* `keys` and `items` take the element type the metadata names — `key_type` for the `OwnedDataInput` keys of §3.5, §3.7, §3.10, §3.15, §3.16, §3.23, §3.24, §3.25 and Hydra's `cell_key_type` (§3.9), per §3.5's table; `item_type` for KLL's `items` (§3.3) and UniformSampling's `values` (§3.13). Four payloads name no such key and are fixed by their kind_id instead: Coco's `keys` (§3.12) and Elastic's `flow_ids` (§3.11) are nil-or-`str`, SetAggregator's `values` (§3.21) and SetAggregatorDelta's `added` / `removed` (§3.22) are `str`, and Coco's `values` are unsigned integers.

*Scalars.* Float scalars are listed above. Booleans are msgpack `true` / `false` (`0xc3` / `0xc2`) — `evictions` and `stale_copies` (§3.11), `candidate_complete` (§3.15, §3.16), `ever_evicted` (§3.20). Every other scalar is an integer under the family/width rule: the retired Bloom `0x17 0x00`'s `inserted` (§3.4), `discarded_max` (§3.5, §3.24, §3.25) and the retired Space-Saving kinds' `total`, `offset` / `negative_offset` (§3.8, **signed**), `zero_count` (§3.8), `total_seen` / `rng_state` (§3.13), `bucket_size` / `update_mode` (§3.15, §3.16), `count` / `source_id` / `next_sequence` (§3.20).

*Nil.* A nullable slot is msgpack **nil** (`0xc0`), never an empty string and never a zero: an unoccupied Coco bucket, a free Elastic heavy bucket, an absent UnivMon-Q `min` / `max`.

*Nested arrays.* Hydra's `cells` (§3.9), an ExponentialHistogram bucket and its `prototype` (§3.17) are msgpack arrays whose elements are themselves the positional arrays their own sections fix.

(Count-Min `rows` / `cols` are carried as metadata integers per the family/width rule; see Section 2.)

---

## Section 5: Implementation detail

Guidance for future development; this is outside the byte contract. It covers how a Rust decoder validates the bytes, and how to bring an in-memory config the wire doesn't cover directly onto the wire.

### Validation (decode side)

Fail **closed** on any mismatch:

1. `kind_id` is in the registry.
2. Every hash-spec field matches the **target hasher's** `HashProfile`: decode compares the read metadata against the block that type's own metadata builder produces (`hll_metadata::<H>`, `cms_metadata::<H>`, and one per kind) for the exact type being decoded into, so it does not merely accept the standard profile. Bytes carrying a different profile are rejected. A sketch with no hasher type parameter compares against `DefaultXxHasher`'s profile, read live.
3. Structural params are consistent with `kind_id` and the payload. Each kind's full list is in its Section 3 subsection; the recurring shapes are:
   - HLL: `registers.len() == 2^precision ==` the target storage's register count.
   - Count-Min, Count Sketch: `counts` element type matches `counter_type` (`"i32"`/`"i64"`/`"f64"`, never widened); `counts.len() == rows*cols`.
   - Every declared dimension is checked for zero and for overflow **before** it sizes anything, and every parallel array is measured against the declared geometry **before** an allocation. A declared capacity never sizes an allocation.
4. A nested sketch's blocks are validated by that sketch's own decoder, so every rule above applies inside a Hydra cell (§3.9), a UnivMon layer (§3.15) and an EhBucketSketch triple (§3.18) exactly as it does at the top level.

### Converting an exotic in-memory sketch to a wire form

The library provides no free wire serialization for exotic counters; only the owner knows if the mapping is lossless.
Convert to a canonical counter type, then serialize.
Doable **today** with existing public API (the pattern `SketchlibCms` already uses):

```rust
// e.g. a u64-counter FastPath CMS to the i64 wire form
let (rows, cols) = (src.rows(), src.cols());
let converted: CountMinSketch<Vector2D<i64>, FastPath> = CountMinSketch::from_storage(
    Vector2D::from_fn(rows, cols, |r, c| src.as_storage().query_one_counter(r, c) as i64),
);
let bytes = converted.to_asapv1()?; // wire-eligible type
```

Converts the **counter type** only (cell-for-cell).
It does not convert the mode (Regular to/from Fast); that would need re-inserting the original data.

---

## Cross-language contract

Direction: **each sketch has a custom payload, and `sketchlib-go` mirrors each payload.**
Good direction (more compact, higher fidelity, less Rust-internal duplication), but it moves the contract from shared code to discipline. To keep it safe:

1. **This spec**: byte-level, language-neutral, per sketch.
2. **Golden byte-vector fixtures** in one shared repo, [`sketchlib-golden-bytes`](https://github.com/ProjectASAP/sketchlib-golden-bytes), which each implementation mounts at `asapv1_golden/`; both languages decode and re-encode them byte-identically.
3. **This registry**, mirrored, never independently allocated.

Every `kind_id` the registry marks *implemented* has at least one fixture; `asapv1_golden/README.md` lists them.

**Hash profile on the Go side.**
Rust derives the hash spec from a generic `HashProfile` bound on the hasher type; Go has no generic hasher type, so there is nothing to derive from.
On the Go side the profile is simply **written into** the metadata on encode and **read from** it on decode.
Go MUST validate the profile it reads (same fail-closed intent as Rust): a sketch is only mergeable/queryable if its `hash_profile_id` + seeds match the profile Go is prepared to reproduce.

---

## Decisions (resolved)

- **kind_id = algorithm identity** (parameters live in the metadata). Structural params (HLL precision, CMS counter type + mode) live in metadata, which is read before the payload. Payload structure = kind_id + metadata.
- **Q-META**: metadata is a msgpack **map**; canonical key order per Section 4; optional fields are omitted keys.
- **Q-SEEDS**: `seed_list` is **inlined** in v1 so the bytes self-describe the hash. Resolving seeds from `hash_profile_id` alone is a v2 space optimization. Each sketch still carries only the seed *index* it uses.
- **Q-PROFILE**: the hash-spec metadata is **derived from the hasher's `HashProfile`** (`hll_metadata::<H>` / `cms_metadata::<H>`) and never hardcoded, so it is always truthful to the hasher. Custom hash profiles are **supported and self-describing**. Merge compatibility requires hash-spec equality, so a custom-profile sketch is not mergeable with a standard one.
- **Q-CMS**: Count-Min is one `kind_id` (`0x02 0x00`); counter type and mode live in the metadata, so the id stays single. The counter-type domain is `"i32"`, `"i64"` and `"f64"`, with no `i128` (no msgpack integer form); `i32` is recorded at its own width and pinned on decode.
- **Q-KLL**: KLL metadata carries **no hash-spec group** — KLL is comparison-based and never hashes, so those fields have no truthful value. Its metadata is structural-only (`metadata_version`, `k`, `m`, `item_type`, optional `compaction_seed`) and is *not* `HashProfile`-derived. The two KLL variants (compact `0x06 0x00`, dynamic `0x06 0x01`) share one payload `[levels, items, coin]` and differ only by `kind_id`. `item_type` (`"f64"`/`"i64"`) is a metadata param, not a separate `kind_id` (mirrors Q-CMS's `counter_type`). Retained samples use the top-most-level-first layout that matches `sketchlib-go`'s `KLLState`.
- **Q-KLL-SEED**: KLL records its reproducible `compaction_seed` as an **optional** metadata key. It is construction config (so metadata, not payload, per the config→metadata rule), and it is an optional key: present only when the sketch carries a seed, omitted otherwise. Rationale: the payload's `coin` already carries the RNG's *current* position (enough to resume compaction), but `compaction_seed` is what a later `clear()` re-seeds from — so serializing it lets a decoded sketch keep `clear()`-reproducibility instead of falling back to wall-clock. Cost of omitting it is bounded (only a decoded-then-`clear()`ed sketch loses cross-run byte reproducibility — never correctness), but it is cheap to carry and future-proofs the checkpoint/restore path. `KllDynamic` has no seed concept and never emits the key; the two variants are deliberately **not** forced to be symmetric here. Go carries and preserves the key without interpreting it.
- **Q-CS**: Count Sketch is one `kind_id` (`0x04 0x00`) and mirrors Count-Min's metadata and `[counts]` payload, including `counter_type`. Structural-param order matches Q-CMS: `... matrix_seed_index, rows, cols, counter_type, mode`. **`i32` is not widened to `i64`** — a Count Sketch appears *nested* inside `HydraCounter` and `EhBucketSketch` as `Vector2D<i32>` and must decode back into that variant, so the width is identity and is recorded exactly. Cells are signed, so a decoder must not assume monotonicity.
- **Q-CMS-DIMS**: Count-Min `rows`/`cols` are **metadata** and the payload omits them. They are configuration that shapes the payload (like HLL's `precision`), so per the config-to-metadata rule they belong in the descriptor. The payload is then just `[counts]`. Canonical structural-param order: `... matrix_seed_index, rows, cols, counter_type, mode`.
- **Q-VER**: no payload version field. A new incompatible encoding gets a **new `kind_id`**; retired ids are reserved forever and never recycled.
- **Q-NEST**: a nested sketch's state is **inlined**, never wrapped in an envelope of its own. By the time a decoder reaches the payload it has read `kind_id` and the metadata, and together those fix the shape completely, so a nested envelope would repeat a magic sentinel, a version, an id, two length prefixes and a metadata map the outer one already carries — and would create a second place for the same fact to live, which a decoder would then have to cross-check. This governs CountMinSketchWithHeap's and CountSketchWithHeap's base matrix (§3.7, §3.10), CountMinSketchWithSpaceSaving's and CountSketchWithSpaceSaving's matrix and summary (§3.24, §3.25), Elastic's light Count-Min (§3.11), Hydra's counter cells (§3.9) and UnivMon's `CountSketchWithL2Norm` layers (§3.15).
- **Q-NEST-HET**: a **heterogeneous** nested sketch — one whose algorithm is data rather than a type — carries the variant's own registry `kind_id` plus its metadata and payload blocks with the framing stripped (§3.18). No name string, no second identity namespace beside the Section 1 registry, and no per-variant encoding to specify: the blocks are byte for byte what that variant's own section fixes, and the variant's own decoder runs on them unchanged, so its geometry checks, allocation guards and hash-profile pin all apply inside the wrapper. `EhBucketSketch` (`0x14 0x00`) is the triple, and `ExponentialHistogram` (`0x13 0x00`) inlines one per bucket.
- **Q-NEST-GATE**: the nested-id namespace is **fixed and identical in every build**. An id is registry bytes, never an enum ordinal, so no id's meaning shifts because a variant is compiled out. A decoder that meets an id its build does not carry fails **closed**, before the blocks are assembled, with an error naming the variant and the feature; it never misparses, skips, substitutes, or falls through the unknown-id path.
- **Q-HYDRA-IDS**: Hydra allocates **one `kind_id` per counter base sketch** (`0x07 0x00` KLL, `0x07 0x01` Count-Min, `0x07 0x02` Count Sketch, `0x07 0x03` HyperLogLog, `0x07 0x05` UnivMon), so the payload carries no variant tag and a grid mixing counter variants has no encoding. A counter whose cell payload changes takes the next free variant (Q-VER): `0x07 0x04`, the UnivMon counter whose cells carried `l2`, is retired and decode-only. `0x07 0x06`-`0x07 0x7f` stay reserved for Hydra over further base sketches. The five ids use four metadata schemas; Count-Min and Count Sketch share one, as the two KLL ids share one.
- **Q-NOHASH**: a sketch that never hashes its inputs omits the **hash-spec group entirely** — the group answers "how were keys hashed", and there is no truthful answer. This is Q-KLL generalized: KLL (§3.3), DDSketch (§3.8) and UniformSampling (§3.13) never hash, `ExponentialHistogram` (§3.17) and `EhBucketSketch` (§3.18) do not hash either, since the sketch inside them does, and `SetAggregator` (§3.21) and `SetAggregatorDelta` (§3.22) carry their members verbatim. Their metadata is structural-only and is not `HashProfile`-derived. A sketch that *does* hash carries the group, derived live from the hasher's profile, even when its counters do not hash (Hydra's KLL and UnivMon variants, §3.9).
- **Q-SEEDIDX**: a **seed-index key is carried only for a hash whose index the sketch reads off the profile.** `HashProfile` declares two such constants, `CANONICAL_SEED_INDEX` and `MATRIX_SEED_INDEX`, and the metadata carries `canonical_seed_index` or `matrix_seed_index` accordingly. An index the algorithm fixes gets no key: Space-Saving's `0` (§3.5, and the summaries of §3.24 and §3.25), Coco's per-array `i` (§3.12), Elastic's heavy table (§3.11), Hydra's subkey fan-out at `HYDRA_SEED_INDEX` (§3.9) and the UnivMon family's `UNIVMON_BOTTOM_LAYER_SEED_INDEX` (§3.15). A per-instance seed a caller chose is a **structural param**, not a hash-spec field: `seed_index` on CountSketchWithL2Norm (§3.19) and UnivMon-Q (§3.20) is echoed back on decode rather than pinned against the target.
- **Q-ORDER**: a payload whose in-memory container order does not survive a rebuild **pins an emitted order**, as a cross-language contract. Heaps, arenas and hash maps all have this property, so the rule reaches Space-Saving's triples (§3.5, §3.24, §3.25), the top-k heap entries (§3.7), KMV's digests (§3.14), UniformSampling's entries (§3.13), UnivMon-Q's candidates and occurrences (§3.20), and every layer- and bucket-indexed array. Two sketches holding the same state then emit the same bytes whatever order they were built in, and a decoded sketch re-serializes byte-identically. The heap key comparator is the same everywhere: descending count, ties by heap key order (§3.5).
- **Q-CAP**: **a declared capacity never sizes an allocation.** Every structure is built from the run the payload actually carries, and the declared bound is checked against that run first; a payload naming a capacity of `2^32 - 1` with two entries costs two entries. This holds for every `capacity` (§3.5, §3.24, §3.25), every `heap_size`, KMV's `k`, UniformSampling's `total_seen`, UnivMon-Q's `ordered_samples`, and Hydra's grid and counter dimensions.
- **Q-KEYTYPE**: `key_type` names the **exact `OwnedDataInput` variant** and is never widened, wherever heap keys reach the wire — Space-Saving (§3.5), CountMinSketchWithHeap and CountSketchWithHeap (§3.7, §3.10), CountMinSketchWithSpaceSaving and CountSketchWithSpaceSaving (§3.24, §3.25), the UnivMon family (§3.15, §3.16) and Hydra's UnivMon counter (§3.9). A container whose keys mix variants has no single name and **fails to serialize**; `OwnedDataInput::I128` / `U128` have no msgpack integer form and are not wire types. An empty container emits `"u64"`, and a decoder rejects an empty container under any other name, so its `key_type` has one value rather than one per producer. That canonicalizes the key naming and nothing else: a Two-tier UnivMon pyramid still has more than one encoding per state, since layouts differing only in an `elephant_layers` at or above `layers` build identical layers, and an all-elephant pyramid carries its unused mouse dimensions on the wire regardless (§3.16). What holds everywhere is the round trip: a decoded container re-serializes byte-identically.
- **Q-DERIVED**: state a decoder can recompute exactly is **not carried**, and state it cannot is. Recomputed: DDSketch's `count` from its stores and `zero_count` (§3.8), HLL HIP's `kxq0` / `kxq1` from its registers (§3.1), CountSketchWithL2Norm's and every UnivMon layer's `l2` from its counters (§3.19; the retired `0x19 0x00`, `0x10 0x00`, `0x11 0x00` and `0x07 0x04` carried it), `ExponentialHistogram`'s `l2_mass` and `merge_norm` (§3.17), Elastic's `heavy_buckets` from the declared bucket count (§3.11), every heap's digest index and array order, and every summary a sketch answers from its own state. Carried: Elastic's `stale_copies`, UnivMon's `update_mode`, `candidate_complete` and `bucket_size`, UnivMon-Q's `ever_evicted`, `source_id` and `next_sequence`, and UniformSampling's `priorities`, `total_seen` and `rng_state`. Where a cached derived field exists in memory and an API can set it, the encoder rejects a value that disagrees with what the decoder would recompute; HIP's `kxq0` / `kxq1` are private, kept only by `update_with_hash`, and exact by construction (§3.1), so there is nothing to reject. State the sketch's own readouts do not need is not carried either: DDSketch's `sum` / `min` / `max` were (`0x05 0x00`) and are now a separate exact aggregate, since nothing a DDSketch answers reads them (§3.8), and so was Bloom's `inserted` counter (`0x17 0x00`), now a separate exact count, since no membership answer reads it (§3.4). Space-Saving's `total` was carried too (`0x18 0x00`, and inside `0x1e 0x00` / `0x1f 0x00`); no Space-Saving readout reads it, so it is no longer sketch state, and a caller that needs it keeps a separate exact count (§3.5).
- **Q-NIL**: an absent slot is msgpack **nil** (`0xc0`), never a sentinel value. An empty string is a reachable key in Coco (§3.12) and a reachable flow id in Elastic (§3.11), so `""` cannot double as "free"; UnivMon-Q's absent extrema are nil for the same reason (§3.20). Go must model these as nullable, never as a zero value standing in for absent.
- **Q-RNG**: RNG state is carried **resumable** when the generator is cheap to reproduce in another language, and opaque otherwise. UniformSampling's `rng_state` is one SplitMix64 word with published constants, so a decoded sampler continues the same draw sequence (§3.13); KLL's `coin` carries the compaction RNG's position and its `compaction_seed` is opaque state Go preserves without interpreting (Q-KLL-SEED).
- **Q-UNIVMON-SCOPE**: every layer of `0x10 0x01` and `0x11 0x01` (and of the retired `0x10 0x00` / `0x11 0x00`) is a CountSketchWithL2Norm with no tag, and another per-layer counter needs a new structural param or a new id. `UnivMonPool` is a `Vec<UnivMon>` free list of scratch `UnivMon`s — not of pyramids — with nothing an observer could query, so it is not a wire kind and holds no id.
- **Encoding**: metadata + payload are both msgpack; payload is a positional array. Byte-level rules in Section 4.
