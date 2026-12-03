#!/usr/bin/env python3
"""Independent oracle for the certified failure probability of the sparse-exact
HyperLogLog state with the level linear-counting estimator.

It computes the bound from its formula alone (no Rust code is read or run), so
the Rust tests can pin values against it. Python standard library only.

State: an exact set of 64-bit hashes while it holds at most T = m/8 of them
(m = 2^p registers); above T, the classic registers. Estimator above T: for
level j >= 1, K_j = #{registers with rank >= j}; the least j with K_j <= m/2 is
chosen, and N_hat = ln(1 - K_j/m) / ln(1 - 2^-(j-1)/m).

failure_probability(p, eps, max_distinct):
    P(|N_hat - N| > eps N) bounded, then maximized over N:
    - N <= T: the estimate is the number of distinct 64-bit hashes; it fails
      only with more than eps N hash collisions, P <= lambda^t / t! with
      t = floor(eps N) + 1 and lambda = N (N - 1) / 2^65 (largest at the
      largest N below 1/eps, or at T when T is smaller).
    - N > T: sum over levels j of min(P(level j chosen), P(level j's estimate
      fails)), where
        * occupancy tails P(K_j >= k) / P(K_j <= k) are Chernoff/KL bounds for
          negatively associated bin indicators, with the level-j occupancy
          mean m (1 - (1 - 2^-(j-1)/m)^N);
        * P(level j chosen) <= P(K_j <= m/2) and, for j > 1,
          P(K_{j-1} >= m/2);
        * P(level j fails) is the least of: the occupancy tails at the integer
          counts just outside the band that maps to [(1-eps)N, (1+eps)N];
          McDiarmid over the thinned items conditioned on a binomial thinning
          count (Chernoff for the count, best of a fixed eta grid); and at
          level 1 the deterministic overestimate bound (no upper failure when
          N / (2 (m - N)) <= eps) plus the collision tail lambda^t / t!.
    The maximum over N > T is taken on the geometric grid N_0 = T + 1,
    N_{k+1} = 1.03 N_k, up to min(max_distinct, 1e10) (that end point
    included). A declared max_distinct <= T leaves only the collision term.

relative_error(p, delta, max_distinct): least certified eps by 60 bisection
steps on [1e-6, 1 - 1e-6], keeping the certified end (as the planner does);
None when 1 - 1e-6 is not certified.

Usage: python3 hll_level_certificate.py  (prints the tables the tests pin)
"""
import math

GRID_RATIO = 1.03
GRID_END = 1e10
MCDIARMID_ETAS = (0.002, 0.005, 0.01, 0.02, 0.03)
SELECT_FRACTION = 0.5
MAX_LEVELS = 64


def _kl(a, b):
    if b <= 0:
        return math.inf if a > 0 else 0.0
    if b >= 1:
        return math.inf if a < 1 else 0.0
    if a <= 0:
        return -math.log1p(-b)
    if a >= 1:
        return -math.log(b)
    return a * math.log(a / b) + (1 - a) * math.log((1 - a) / (1 - b))


class _Precision:
    def __init__(self, p):
        self.m = float(2 ** p)
        self.threshold = 2 ** p // 8

    def occ(self, n, q):
        """Expected occupied fraction of level q = 2^-(j-1) after n items."""
        return -math.expm1(n * math.log1p(-q / self.m))

    def tail_ge(self, a, mu):
        return 1.0 if a <= mu else math.exp(-self.m * _kl(a, mu))

    def tail_le(self, a, mu):
        return 1.0 if a >= mu else math.exp(-self.m * _kl(a, mu))

    def mcdiarmid(self, n_items, q, eps):
        best = 1.0
        for eta in MCDIARMID_ETAS:
            mean = n_items * q
            thinning = math.exp(-mean * ((1 + eta) * math.log(1 + eta) - eta))
            thinning += math.exp(-mean * eta * eta / 2) if eta < 1 else 0.0
            thinning = min(1.0, thinning)
            worst = 0.0
            for n in ((1 - eta) * mean, (1 + eta) * mean):
                mu = -math.expm1(n * math.log1p(-1.0 / self.m)) * self.m
                hi = self.occ((1 + eps) * n_items, q) * self.m
                lo = self.occ((1 - eps) * n_items, q) * self.m
                t = min(hi - mu, mu - lo)
                if t <= 0:
                    worst = 1.0
                    break
                worst = max(worst, 2 * math.exp(-2 * t * t / max(n, 1)))
            best = min(best, thinning + worst)
        return best

    def collision_tail(self, n, eps):
        t = min(math.floor(eps * n) + 1, n)
        lam = n * (n - 1) / (2 * self.m)
        if lam <= 0:
            return 0.0
        return min(1.0, math.exp(min(t * math.log(lam) - math.lgamma(t + 1), 0)))

    def fail_at(self, n, eps):
        m = self.m
        total = 0.0
        for j in range(1, MAX_LEVELS):
            q = 2.0 ** -(j - 1)
            mu = self.occ(n, q)
            hi = self.occ((1 + eps) * n, q)
            lo = self.occ((1 - eps) * n, q)
            k_hi = math.floor(hi * m + 1e-9) + 1
            k_lo = math.ceil(lo * m - 1e-9) - 1
            up = self.tail_ge(k_hi / m, mu) if k_hi <= m else 0.0
            down = self.tail_le(k_lo / m, mu) if k_lo >= 0 else 0.0
            if j == 1:
                if n < m and n / (2 * (m - n)) <= eps:
                    up = 0.0
                down = min(down, self.collision_tail(int(n), eps))
            level_fails = min(1.0, up + down, self.mcdiarmid(n, q, eps))
            chosen = self.tail_le(SELECT_FRACTION, mu)
            if j > 1:
                chosen = min(chosen, self.tail_ge(SELECT_FRACTION, self.occ(n, 2 * q)))
            total += min(chosen, level_fails)
            if j > 1 and chosen < 1e-300:
                break
        return min(1.0, total)


def hash_collision_term(sparse_cap, eps):
    """max over N <= sparse_cap of P(more than eps N collisions among N
    64-bit hashes). The tail falls with t, so the maximum sits at t = 1 (the
    largest N below 1/eps) or at sparse_cap itself."""
    worst = 0.0
    for n in {math.floor(sparse_cap), min(math.floor(sparse_cap), math.ceil(1 / eps) - 1)}:
        if n < 2:
            continue
        t = min(math.floor(eps * n) + 1, n)
        lam = n * (n - 1) / 2.0 ** 65
        worst = max(worst, math.exp(min(t * math.log(lam) - math.lgamma(t + 1), 0)))
    return worst


def failure_probability(p, eps, max_distinct=None):
    prec = _Precision(p)
    t = prec.threshold
    end = GRID_END if max_distinct is None else min(float(max_distinct), GRID_END)
    collision = hash_collision_term(min(end, float(t)), eps)
    if end <= t:
        return collision
    worst = collision
    n = float(t + 1)
    while n < end:
        worst = max(worst, prec.fail_at(n, eps))
        n *= GRID_RATIO
    worst = max(worst, prec.fail_at(end, eps))
    return worst


def relative_error(p, delta, max_distinct=None):
    certified = lambda e: failure_probability(p, e, max_distinct) <= delta
    lo, hi = 1e-6, 1 - 1e-6
    if not certified(hi):
        return None
    for _ in range(60):
        mid = (lo + hi) / 2
        if certified(mid):
            hi = mid
        else:
            lo = mid
    return hi


def least_precision(eps, delta, precisions=range(12, 19)):
    for p in precisions:
        if failure_probability(p, eps) <= delta:
            return p
    return None


if __name__ == "__main__":
    print("failure_probability(p, eps):")
    for eps in (0.02, 0.05, 0.1, 0.2):
        print(" eps", eps, " ".join("p%d=%.4g" % (p, failure_probability(p, eps)) for p in range(10, 19)))
    print("least precision in 12..=18:")
    for eps, delta in ((0.05, 5e-6), (0.05, 5e-7), (0.1, 5e-6), (0.05, 0.01)):
        print(" ", eps, delta, least_precision(eps, delta))
    for p, delta, bound in ((17, 5e-6, None), (17, 5e-6, 100_000), (17, 0.01, 16_384), (18, 1e-6, None)):
        print(" relative_error(p=%d, delta=%g, bound=%s) = %r" % (p, delta, bound, relative_error(p, delta, bound)))
    print(" tiny: failure_probability(18, 0.005) = %.4g" % failure_probability(18, 0.005))
