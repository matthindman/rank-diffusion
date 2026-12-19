# Goal 2 — rare lasting jumps or persistent between-outlet heterogeneity? Predictions

Written 2026-12-17, 20:50–21:10 JST, by fork B of the overnight push (Claude Opus 5.5),
**before any statistic below was computed on data or on a simulated world.** Nothing in
this folder had been run when this file was written. What I had seen: the recorded
Fig. 1C values (`make_substantive_figures.py`, `TAIL`, from the D1 diagnostic of
`fable_v2/diag_variogram_shape.py`), the D1 text in `fable_v2/FABLE_REPORT.md` §2.1 and
`EXPERIMENT_LOG.md` (planted 64%-share panel measured gap share 0.24), the Suite A
parameters of `P4_m3_9sc` and `A3_s2var` in `round10_council/parsimony_g1_results.json`,
and the code of `common_rankdiff.py`.

## The question

Finding 1 says lasting movement is lumpy: the pooled ratio Var(Δ_h X)/(IQR/1.349)² of
within-band, within-week demeaned h-week increments stays 1.6–2.3 at h = 52 (smooth
simulations 1.11–1.13), and the fitted model loads 51–64% of top-K lasting variance on
rare permanent jumps (2%/week). Fable 5.2: a pooled ratio "cannot separate rare jumps from
persistent between-outlet differences in lasting volatility." Both produce heavy-tailed
pooled increments. They differ inside each outlet:

* **J (rare jumps):** an outlet's own increments are heavy-tailed (most quarters quiet,
  one quarter carries a jump); which outlet jumps next is not predictable from which
  jumped before.
* **H (persistent heterogeneity):** each outlet's own increments are Gaussian-like at its
  own scale; the pooled tails come from mixing calm and volatile outlets; an outlet that
  moved a lot in one half of the panel moves a lot in the other.

## What the model does now (read from the code)

`CommonState`: the entity amplitude v_i (log-variance SD s_vol) multiplies the passing
swing and the observation noise only (`sqv_pass`). Lasting diffusion is multiplied by
v_i^(γ_L/2) and γ_L = 0 by default, so **lasting volatility is homogeneous at a given
rank**; jumps are homogeneous too (rate 0.02/wk, rank law `_jump_scale_of(b_ξ)`, capped
at rank K). The jump variance λc_J comes from the gap between the mean-square and the
robust (IQR, h ≤ 13) lasting-variance fits; jumps activate when the gap is > 20% of
lasting variance. Any source of heavy-tailed pooled lasting increments that the model
lacks — including persistent heterogeneity — can open that gap.

## Worlds (all through one code path; P4 is the paper's 9-scalar model)

Fitted per panel on the full development panel with `parsimony_fit_helper` logic
(P4 = `P4_m3_9sc`, A3 = `A3_s2var`); starting ladder and drift as in Suite A's Goal 1
(`deconvolve_starting_ladder` on the first block, drift refined on it); T weeks, absence on.

| world | lasting process | role |
|---|---|---|
| **P4** | P4 as fitted: core diffusion + Gaussian jumps, λ = 0.02/wk | the paper's model |
| **J\*** | P4 with λ lowered on the grid {0.02, 0.01, 0.005, 0.0025, 0.00125}, λc_J held fixed (same jump variance, rarer and larger jumps) | jumps given their best shot at the pooled target |
| **W0** | P4 with the jump variance folded into Gaussian diffusion with the same rank law, no heterogeneity | smooth null on P4's exact layers |
| **H\*** | W0 plus a persistent lognormal multiplier u_i on all lasting volatility, independent of v_i, E[u²] = 1, log u² SD = s_L on the grid {0.5, 1, 1.5, 2, 2.5, 3} | heterogeneity given its best shot at the pooled target |
| **A3** | the recorded smooth ablation (mean-square fit, no jumps) | reference |

Calibration of J\* (λ) and H\* (s_L): the mean over h ∈ {13, 26, 52} (Instagram {13, 26})
of log pooled ratio, matched to the data's by linear interpolation on 4 seeds per grid
value (seeds 500–503). If the target is not reachable on the grid the world takes the grid
end and is flagged. Evaluation: 20 seeds per world (300–319). Identification: 5 seeds
(700–704).

## Statistics (one function for data and worlds)

Entities: inside-K permanent-rank bands with presence ≥ 0.5 (absence-penalized permanent
rank, the D1 set). Increments d_h(s, i) of X minus the weekly top-K median, demeaned within
(band, week) as in D1; in simulated worlds an increment spanning an identity change is
dropped.

* **P0(h)** — the paper's pooled ratio (D1 definition), h ∈ {1, 4, 13, 26, 52}. Sanity
  check: reproduces Fig. 1C's recorded values on data.
* **S0** — shape: log P0(52) − log P0(13) (Instagram 26 − 13). J predicts decline once λh
  approaches 1; H predicts a flat or rising profile as the lasting share of the increment
  grows with h.
* **S1(h)** — within-outlet standardized tail weight. Each non-overlapping target
  increment (t = 0, h, 2h, …) is divided by the outlet's own robust scale (median |d_h| /
  0.6745) over all its increments whose windows are disjoint from the target's
  (|s − t| ≥ h; ≥ 8 values). S1 = Var(z)/(IQR(z)/1.349)² over the pooled z; also the
  share |z| > 4. Primary h = 13; secondary h = 26 (not Instagram), 4.
* **S2(h)** — time concentration: for each outlet with all n non-overlapping
  h-increments finite, C_i = max_k d² / Σ_k d²; S2 = n × mean_i C_i (1 = evenly spread).
  Scale-free within outlet, so between-outlet heterogeneity cannot move it. Primary
  h = 13; secondary h = 26 (Reddit).
* **S3(h)** — persistence of movement size: log mean d² of non-overlapping h-increments in
  the first half and in the second half (increments ending ≤ T/2, starting ≥ T/2 + 1;
  ≥ 2 per half), each residualized on a quadratic in permanent log-rank; S3 = correlation
  of the two residuals (and s_h = √max(cov, 0), the program's split-half estimator at
  horizon h). Jumps leave the covariance at the level of the short-run heterogeneity the
  model already has; H raises it. Primary h = 13 (Instagram h = 4); secondary h = 1, 4, 26.

Data uncertainty: entity bootstrap, 200 draws. World uncertainty: the 20-seed 5–95% band.

## Decision rule (fixed now)

For each panel and each of the primary S1, S2, S3 and S0, with M_H, M_J the 20-seed medians
of H\* and J\*:

* **power**: |M_J − M_H| ≥ 2 × the larger seed SD of the two worlds; otherwise "no power".
* position π = (data − M_H)/(M_J − M_H): **J-like** if π ≥ 0.75 and the data lie outside
  H\*'s 5–95% band; **H-like** if π ≤ 0.25 and outside J\*'s band; otherwise **between**.
* Panel verdict from S1, S2, S3 (S0 reported beside them): **jumps** if ≥ 2 J-like and
  none H-like; **heterogeneity** if ≥ 2 H-like and none J-like; otherwise **mixed**.
  Statistics without power do not count; with fewer than two powered statistics the panel
  is **undetermined**.
* The wording verdict counts Facebook, Comments and Submissions. Instagram is reported
  beside them (censoring apparatus, T = 52, two increments per half at h = 13).

Identification check (estimate_common, meta, on 5 seeds each of P4, J\*, W0 and H\*):
the jump gap is **not specific to jumps** on a panel if H\*'s median gap share exceeds the
20% activation threshold. Recovery in P4 worlds is reported as measured gap share and
λc_J against the planted values.

Wording consequences, fixed now: jumps on ≥ 2 of 3 → keep "rare oversized lasting moves"
with the horizon caveat; heterogeneity on ≥ 2 of 3 → Finding 1 must say the long-horizon
tail weight is largely persistent between-outlet differences in volatility and the 51–64%
is a heavy-tail share, not a jump share; mixed → say both, and that the fitted jump share
is an upper bound on what jumps carry.

## Predictions (my priors, to be scored as written)

1. **P0 reproduces Fig. 1C** on data within ±0.02 at every recorded h. (95%)
2. **P4 under-reproduces the long-horizon pooled ratio**: P4's median P0 at h = 52
   (Instagram 26) is below the data's on all four panels, and ≤ 1.40 on Facebook, Comments
   and Submissions. (75%)
3. **The jump gap is not specific to jumps**: H\*'s median gap share > 0.20 on ≥ 3 of 4
   panels. (70%)
4. **Under-recovery in P4 worlds**: the measured gap share in P4 worlds is below the
   planted jump share on ≥ 3 of 4 panels. (70%)
5. **Persistent heterogeneity is present beyond the model's**: data S3(13) above P4's 95th
   seed percentile on ≥ 2 of Facebook, Comments, Submissions. (70%)
6. **Some within-outlet lumpiness remains**: data S1(13) above W0's 95th seed percentile on
   ≥ 2 of the three. (60%)
7. **Shape**: S0 of H\* exceeds the data's S0 (H\* flatter or rising where the data fall) on
   all three. (65%)
8. **Overall**: mixed on ≥ 2 of the three (45%); heterogeneity on ≥ 2 (35%); jumps on ≥ 2
   (20%).
9. **Reachability**: H\* cannot reach the pooled target on the grid (s_L ≤ 3) on at least
   one panel, because passing and observation noise dilute the lasting part at h ≤ 52. (50%)
