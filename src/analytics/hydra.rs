//! Analytics of Hydra, a grid of cells over every subpopulation of a key
//! schema.

use super::cardinality::HllParams;
use super::count_matrix::{MatrixParams, collision_probability, count_sketch_error};
use super::frameworks::{Cell, CellData, split_delta};
use super::quantiles::KllParams;
use super::univmon::UnivMonParams;
use super::{
    ErrorBound, ErrorMetric, SketchAnalytics, StatisticKind, est_count_sketch, is_positive, p_med,
    sort_ops,
};
use crate::Hydra;
use crate::input::HydraCounter;

/// A Hydra cell's kind and parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HydraCell {
    CountMin(MatrixParams),
    CountSketch(MatrixParams),
    /// An `Ertl` HyperLogLog.
    Hll(HllParams),
    Kll(KllParams),
    UnivMon(UnivMonParams),
}

impl HydraCell {
    fn cell(&self) -> Cell<'_> {
        match self {
            Self::CountMin(p) => Cell::CountMin(p),
            Self::CountSketch(p) => Cell::CountSketch(p),
            Self::Hll(p) => Cell::HllErtl(p),
            Self::Kll(p) => Cell::Kll(p),
            Self::UnivMon(p) => Cell::UnivMon(p),
        }
    }
}

/// `d` rows, `w` columns and schema arity `a` of a Hydra, its cells, and
/// how UnivMon cells are updated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HydraParams {
    pub rows: usize,
    pub cols: usize,
    pub arity: usize,
    pub cell: HydraCell,
    /// Whether UnivMon cells take the standard update
    /// ([`Hydra::with_standard_update`]); false, the default, prices the
    /// one-layer update. Other cells have one layout. `params_for` may
    /// return it `true` (FrequencyL2 it cannot size one-layer), and the grid
    /// built from those parameters must then call `with_standard_update()`.
    pub standard_update: bool,
}

impl Default for HydraParams {
    fn default() -> Self {
        Self {
            rows: 3,
            cols: 1024,
            arity: 1,
            cell: HydraCell::CountMin(MatrixParams::default()),
            standard_update: false,
        }
    }
}

/// The data inputs of Hydra.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct HydraData {
    /// `n`, the updates.
    pub n: Option<u64>,
    /// `N`, their total weight.
    pub total_weight: Option<u64>,
    /// The schema labels' total length in bytes, escapes included.
    pub label_bytes: Option<usize>,
    /// The most bytes one record's key-column values take, escapes
    /// included. With `label_bytes` and the cell's `flow.key_bytes` it sizes
    /// the `(Q, m)` keys UnivMon cells keep in their heaps.
    pub key_value_bytes: Option<usize>,
    /// A lower bound on `N_Q`, the queried subpopulation's weight.
    pub group_weight: Option<u64>,
    /// A lower bound on `D_Q`, its distinct values.
    pub group_distinct: Option<u64>,
    /// A lower bound on `‖f_Q‖₂`.
    pub group_l2: Option<f64>,
    /// The schema arity [`SketchAnalytics::params_for`] sizes for; 1 when
    /// unknown.
    pub arity: Option<usize>,
    /// Whether another Hydra has been merged into this one, read by Kll
    /// cells. Unknown counts as merged.
    pub merged: Option<bool>,
    /// Each cell's inner data.
    pub cell: CellData,
}

const CM_CONTRACT: &str = "hydra_cm_cell_markov_median_binomial_v1";
const CM_TOTAL_CONTRACT: &str = "hydra_cm_group_total_markov_min_v1";
const CS_CONTRACT: &str = "hydra_cs_cell_markov_median_binomial_v1";
const KLL_CONTRACT: &str = "hydra_kll_cell_mixture_rank_median_binomial_v1";
const UM_TOTAL_CONTRACT: &str = "hydra_univmon_total_markov_median_binomial_v1";
const UM_L2_CONTRACT: &str = "hydra_univmon_l2_collision_median_binomial_v1";
const UM_DISTINCT_CONTRACT: &str = "hydra_univmon_distinct_collision_median_binomial_v1";
const UM_ITEM_CONTRACT: &str = "hydra_univmon_pair_count_sketch_markov_median_binomial_v1";
const UM_TOP_K_CONTRACT: &str = "hydra_univmon_pair_count_sketch_top_k_union_v1";

/// The widest value a `(Q, m)` key carries, a 128-bit number, for a value
/// whose `flow.key_bytes` is 0.
const WIDEST_NUMBER_BYTES: usize = 16;

/// `2^a − 1`, the subkeys one update writes.
fn subkeys(arity: usize) -> f64 {
    ((1u64 << arity.min(63)) - 1) as f64
}

/// `4(2^a − 1)/w`: the colliding weight, per unit of `N`, one row's cell
/// holds with probability at least `1 − q·w/4`.
fn collision_share(params: &HydraParams) -> f64 {
    4.0 * subkeys(params.arity) / params.cols as f64
}

/// `q·w/4`, one row's collision failure probability.
fn row_failure(params: &HydraParams) -> f64 {
    collision_probability(params.cols, true) * params.cols as f64 / 4.0
}

/// A median over rows of one cell each: `P_med(d, q·w/4) + d·δ_in`, with
/// `ε` built from the inner bound by `epsilon`.
fn median_bound(
    statistic: StatisticKind,
    params: &HydraParams,
    data: &HydraData,
    delta: Option<f64>,
    metric: ErrorMetric,
    contract: &'static str,
    epsilon: impl Fn(f64) -> Option<f64>,
) -> Option<ErrorBound> {
    let cell = params.cell.cell();
    let inner = |delta| cell.error(statistic, &data.cell, delta);
    let own = p_med(params.rows, row_failure(params));
    // The inner bounds each row's cell relies on.
    let inner_per_row = match (&params.cell, statistic) {
        (HydraCell::UnivMon(p), StatisticKind::FrequencyL2) => l2_strata(params, p),
        _ => 1.0,
    };
    let (bound, total) = split_delta(own, params.rows as f64 * inner_per_row, delta, inner)?;
    Some(ErrorBound {
        metric,
        epsilon: epsilon(bound.epsilon)?,
        delta: Some(total),
        contract,
    })
}

/// The most bytes a UnivMon cell's `(Q, m)` key owns: the `u32` subkey
/// length, the longest subkey (every label and value, a `:` each and a `;`
/// between), the value's tag, the value, a number counted at its widest,
/// and the `u32` row suffix each row's cell keys its pairs under.
fn pair_key_bytes(params: &HydraParams, data: &HydraData) -> Option<usize> {
    let subkey = data.label_bytes? + data.key_value_bytes? + (2 * params.arity).saturating_sub(1);
    let value = match data.cell.flow.key_bytes? {
        0 => WIDEST_NUMBER_BYTES,
        bytes => bytes,
    };
    Some(size_of::<u32>() + subkey + 1 + value + size_of::<u32>())
}

/// A UnivMon cell's frequency estimate of a `(Q, m)` pair, for `keys`
/// pairs at once. One row: with probability at least `1 − q·w/4` the cell
/// holds at most `N_Q + 4(2^a − 1)N/w ≤ N(1 + share)` of mass, and the
/// pair's Count Sketch (layer 0, or its own stratum under the one-layer
/// update) errs by at most `ε_in·‖f‖₂ ≤ ε_in·‖f‖₁`, so by
/// `ε_in(1 + share)·N`. The median fails when most rows collide or any of
/// the `d·keys` Count Sketch estimates fails.
fn univmon_pair_error(
    params: &HydraParams,
    cell: &UnivMonParams,
    keys: f64,
    delta: Option<f64>,
    contract: &'static str,
) -> Option<ErrorBound> {
    let own = p_med(params.rows, row_failure(params));
    let q = collision_probability(cell.cols, true);
    let (inner, total) = split_delta(own, params.rows as f64 * keys, delta, |delta| {
        count_sketch_error(cell.rows, q, delta, contract)
    })?;
    Some(ErrorBound {
        metric: ErrorMetric::L1,
        epsilon: inner.epsilon * (1.0 + collision_share(params)),
        delta: Some(total),
        contract,
    })
}

/// The inner L2 bounds each row's UnivMon cell relies on: one under the
/// standard update, which reads layer 0's Count Sketch; `L` under the
/// one-layer update, whose L2 sums the `L` strata's estimates, each failing
/// on its own (`docs/api/api_univmon.md`).
fn l2_strata(params: &HydraParams, cell: &UnivMonParams) -> f64 {
    if params.standard_update {
        1.0
    } else {
        cell.layers as f64
    }
}

/// `C_total`: the most ops one cell's group total costs, a Count-Min row-0
/// sum or a KLL's per-level count.
fn total_mass_ops(cell: &HydraCell, data: &HydraData) -> Option<f64> {
    match cell {
        HydraCell::CountMin(p) => Some(p.cols as f64),
        HydraCell::Kll(p) => {
            let levels = super::quantiles::kll_levels(p, data.cell.stream.n);
            Some(2.0 * levels as f64)
        }
        _ => None,
    }
}

impl SketchAnalytics for Hydra {
    type Params = HydraParams;
    type Data = HydraData;

    fn theoretical_memory_bytes(params: &HydraParams, data: &HydraData) -> Option<usize> {
        let cells = params.rows * params.cols;
        let heap = match params.cell {
            // UnivMon heaps keep `(Q, m)` keys, sized from the schema.
            HydraCell::UnivMon(_) => {
                let mut cell = data.cell;
                cell.flow.key_bytes = Some(pair_key_bytes(params, data)?);
                params.cell.cell().heap(&cell)?
            }
            _ => params.cell.cell().heap(&data.cell)?,
        };
        let labels = (2 * params.arity * size_of::<String>())
            .saturating_add(data.label_bytes?.saturating_mul(2));
        Some(
            size_of::<Self>()
                .saturating_add(cells.saturating_mul(size_of::<HydraCounter>()))
                .saturating_add((cells + 1).saturating_mul(heap))
                .saturating_add(labels),
        )
    }

    fn theoretical_update_ops(params: &HydraParams, data: &HydraData) -> f64 {
        let inner = match params.cell {
            HydraCell::UnivMon(p) if !params.standard_update => {
                super::univmon::one_layer_update_ops(&p)
            }
            _ => params.cell.cell().update(&data.cell),
        };
        subkeys(params.arity) * params.rows as f64 * (1.0 + inner)
    }

    fn theoretical_query_ops(
        statistic: StatisticKind,
        params: &HydraParams,
        data: &HydraData,
    ) -> Option<f64> {
        let d = params.rows as f64;
        let cell = params.cell.cell();
        let readout = match (&params.cell, statistic) {
            (HydraCell::CountMin(_) | HydraCell::Kll(_), StatisticKind::Total) => {
                let mass = total_mass_ops(&params.cell, data)?;
                return Some(d + (d + 1.0) * mass);
            }
            (HydraCell::Kll(_), StatisticKind::Rank) => {
                cell.query(StatisticKind::Quantile, &data.cell)?
            }
            // The stratum lookup and one Count Sketch estimate of the pair.
            (HydraCell::UnivMon(p), StatisticKind::ItemFrequency) => 1.0 + est_count_sketch(p.rows),
            // Every layer's heap of every row's cell is scanned, and each
            // candidate is estimated as ItemFrequency is.
            (HydraCell::UnivMon(p), StatisticKind::TopK) => {
                let heap = data
                    .cell
                    .flow
                    .distinct
                    .map_or(p.heap_size, |distinct| p.heap_size.min(distinct as usize));
                let candidates = (params.rows * p.layers * heap) as f64;
                let per_candidate = d * (1.0 + est_count_sketch(p.rows)) + 2.0 * d + sort_ops(d);
                // and the candidates sorted by estimate at the end.
                return Some(candidates * (1.0 + per_candidate) + sort_ops(candidates));
            }
            // The one-layer update reads its sampled layers through a
            // query-time rebuild of the strata.
            (
                HydraCell::UnivMon(p),
                StatisticKind::FrequencyEntropy
                | StatisticKind::FrequencyL2
                | StatisticKind::Distinct,
            ) if !params.standard_update => {
                super::univmon::one_layer_query_ops(statistic, p, &data.cell.flow)?
            }
            (HydraCell::UnivMon(_), StatisticKind::FrequencyEntropy)
            | (HydraCell::UnivMon(_), StatisticKind::Total)
            | (HydraCell::UnivMon(_), StatisticKind::FrequencyL2)
            | (HydraCell::UnivMon(_), StatisticKind::Distinct)
            | (HydraCell::CountMin(_) | HydraCell::CountSketch(_), StatisticKind::ItemFrequency)
            | (HydraCell::Hll(_), StatisticKind::Distinct)
            | (HydraCell::Kll(_), StatisticKind::Quantile) => cell.query(statistic, &data.cell)?,
            _ => return None,
        };
        Some((d + 1.0) * readout + 2.0 * d + sort_ops(d))
    }

    fn theoretical_merge_ops(params: &HydraParams, data: &HydraData) -> Option<f64> {
        let merge = params.cell.cell().merge(&data.cell)?;
        Some((params.rows * params.cols) as f64 * (2.0 + merge))
    }

    fn theoretical_error(
        statistic: StatisticKind,
        params: &HydraParams,
        data: &HydraData,
        delta: Option<f64>,
    ) -> Option<ErrorBound> {
        let share = collision_share(params);
        match (&params.cell, statistic) {
            (HydraCell::CountMin(_), StatisticKind::ItemFrequency) => median_bound(
                statistic,
                params,
                data,
                delta,
                ErrorMetric::L1,
                CM_CONTRACT,
                |inner| Some(share * (1.0 + inner) + inner),
            ),
            (HydraCell::CountSketch(_), StatisticKind::ItemFrequency) => median_bound(
                statistic,
                params,
                data,
                delta,
                ErrorMetric::L1,
                CS_CONTRACT,
                |inner| Some(share * (1.0 + inner) + inner),
            ),
            (HydraCell::CountMin(_), StatisticKind::Total) => Some(ErrorBound {
                metric: ErrorMetric::L1,
                epsilon: share,
                delta: Some(super::fixed_delta(
                    row_failure(params).powi(params.rows as i32),
                    delta,
                )?),
                contract: CM_TOTAL_CONTRACT,
            }),
            (HydraCell::Kll(_), StatisticKind::Quantile | StatisticKind::Rank) => {
                (data.merged == Some(false)).then_some(())?;
                let mixed = share * data.total_weight? as f64 / data.group_weight?.max(1) as f64;
                let metric = if statistic == StatisticKind::Quantile {
                    ErrorMetric::Rank
                } else {
                    ErrorMetric::ABSOLUTE
                };
                median_bound(
                    statistic,
                    params,
                    data,
                    delta,
                    metric,
                    KLL_CONTRACT,
                    |inner| Some(mixed + inner),
                )
            }
            (HydraCell::UnivMon(_), StatisticKind::Total) => Some(ErrorBound {
                metric: ErrorMetric::L1,
                epsilon: share,
                delta: Some(super::fixed_delta(
                    p_med(params.rows, row_failure(params)),
                    delta,
                )?),
                contract: UM_TOTAL_CONTRACT,
            }),
            (HydraCell::UnivMon(p), StatisticKind::ItemFrequency) => {
                univmon_pair_error(params, p, 1.0, delta, UM_ITEM_CONTRACT)
            }
            // Each reported count as ItemFrequency, over every pair a cell holds.
            (HydraCell::UnivMon(p), StatisticKind::TopK) => {
                let keys = data.cell.flow.distinct? as f64;
                univmon_pair_error(params, p, keys.max(1.0), delta, UM_TOP_K_CONTRACT)
            }
            (HydraCell::UnivMon(_), StatisticKind::FrequencyL2) => {
                let collided = share * data.total_weight? as f64 / data.group_l2?;
                median_bound(
                    statistic,
                    params,
                    data,
                    delta,
                    ErrorMetric::Relative,
                    UM_L2_CONTRACT,
                    |inner| Some(inner + (1.0 + inner) * collided),
                )
            }
            // UnivMon's distinct-count proof covers the standard update only.
            (HydraCell::UnivMon(_), StatisticKind::Distinct) if params.standard_update => {
                let collided = share * data.n? as f64 / data.group_distinct?.max(1) as f64;
                median_bound(
                    statistic,
                    params,
                    data,
                    delta,
                    ErrorMetric::Relative,
                    UM_DISTINCT_CONTRACT,
                    |inner| Some(inner + (1.0 + inner) * collided),
                )
            }
            _ => None,
        }
    }

    fn params_for(
        statistic: StatisticKind,
        epsilon: f64,
        delta: f64,
        data: &HydraData,
    ) -> Option<HydraParams> {
        if !is_positive(epsilon) || !is_positive(delta) {
            return None;
        }
        let half = epsilon / 2.0;
        let inner_epsilon = half / (1.0 + half);
        let rows = (1..=99)
            .step_by(2)
            .find(|&d| p_med(d, 0.25) <= delta / 2.0)?;
        let mut inner_delta = delta / (2.0 * rows as f64);
        let mut standard_update = false;
        let arity = data.arity.unwrap_or(1);
        let cell = match statistic {
            StatisticKind::ItemFrequency => {
                HydraCell::CountMin(<super::frameworks::CmCell as SketchAnalytics>::params_for(
                    statistic,
                    inner_epsilon,
                    inner_delta,
                    &(),
                )?)
            }
            StatisticKind::Quantile | StatisticKind::Rank => {
                (data.merged == Some(false)).then_some(())?;
                HydraCell::Kll(<crate::Kll as SketchAnalytics>::params_for(
                    statistic,
                    inner_epsilon,
                    inner_delta,
                    &data.cell.stream,
                )?)
            }
            StatisticKind::FrequencyL2 => {
                let sized = |delta| {
                    <crate::UnivMon as SketchAnalytics>::params_for(
                        statistic,
                        inner_epsilon,
                        delta,
                        &data.cell.flow,
                    )
                };
                // The default one-layer update's rows each rely on `L`
                // strata, so its cells get `δ/L` each; when no cell meets
                // that, the grid is sized for the standard update, whose
                // rows rely on one.
                let layers = sized(inner_delta)?.layers as f64;
                match sized(inner_delta / layers) {
                    Some(cell) => {
                        inner_delta /= layers;
                        HydraCell::UnivMon(cell)
                    }
                    None => {
                        standard_update = true;
                        HydraCell::UnivMon(sized(inner_delta)?)
                    }
                }
            }
            _ => return None,
        };
        let realized = cell
            .cell()
            .error(statistic, &data.cell, Some(inner_delta))?
            .epsilon;
        // The collision term at `w = 1`, which halves with each doubling.
        let at_one = 4.0
            * subkeys(arity)
            * match statistic {
                StatisticKind::ItemFrequency => 1.0 + realized,
                StatisticKind::Quantile | StatisticKind::Rank => {
                    data.total_weight? as f64 / data.group_weight?.max(1) as f64
                }
                StatisticKind::FrequencyL2 => {
                    (1.0 + realized) * data.total_weight? as f64 / data.group_l2?
                }
                _ => return None,
            };
        let cols = (at_one / half).ceil().max(1.0);
        (cols <= (1u64 << 32) as f64).then(|| HydraParams {
            rows,
            cols: (cols as usize).next_power_of_two(),
            arity,
            cell,
            standard_update,
        })
    }
}
