# Council memo: is a smaller version of Round 6 worth testing?

I wrote this independently and read-only. I edited nothing, opened no data, ran no Gate evaluation, and did not open the other files in `parsimony_council_2026-11-27/`. Line numbers refer to `llm_fitting/common_rankdiff.py` at `fdaf0be`. The memo is also saved at `~/.claude/plans/focused-research-council-shimmering-cascade.md`.

## 1. Judgment

**A smaller model will probably tie when it drops 2–3 of the 12 scalars, and fail when it drops more. The danger is in the rank slopes, not in β.** The proposed ladder has three problems.

1. **It nests the wrong things together.** β is a parameter we want to test (Finding 2, and the planned β = 0 test on YouTube and Wikipedia). If β = 0 is built into every lower rung, the noise-slope results can't be separated from the β result. Run the scientific deletions one at a time, and nest only the parsimony path.
2. **It removes the cheapest scalar last.** `λ_exit` is effectively not estimated. On Instagram and Submissions it sits at its clip floor of `1e-4` (`:1297`; the fitted values are 0.00010). It never affects Goal 2, because the forecast simply masks reborn IDs (`:1972`). It should be the first thing removed.
3. **Rung 5 (no absence, no exit) is not a model of the observed panel.** Without absence, the model cannot produce departures that come back within 13 weeks. That is 21.8% of departures on Instagram and about 4% on Facebook. Rung 5 can only be scored on Goal 2. Absence is the measurement model; report it the way Spec-B is reported, not as something to delete.

**Better reductions:**
- **Set `λ_exit := 0`.** It costs almost nothing.
- **Use one transient rank slope, `b_ξ = b_obs = b_T`, fitted jointly** (one weighted fit with two intercepts). `b_obs` is about 0.12 on Facebook, Instagram and Comments, and `b_ξ` is 0.05–0.08 there (0.17 on Submissions). "All short-lived variation scales with rank by one exponent" is an easy law to state.
- **Give jumps their own rank law instead of inheriting `b_ξ`.** This saves no scalar, but it removes an arbitrary convention. Rank-uniform jumps (`b_J := 0`) are a useful arm (see the traps below).
- **Replace the non-parametric parts with parametric ones (no scalars added).** Use Gaussian innovations instead of the 4,096-point `innov_pool`, and the closed-form Atlas drift instead of the 7-knot refinement. A referee will count those objects. If either ties, that simplifies the paper more than dropping a scalar does.
- **Don't fix `s_vol` at 0.72 across platforms.** That trades an estimate for a convention. `s_vol = 0` belongs only as a single ablation that measures what Finding 5 is worth for prediction.
- **Don't fix or drop `φ`.** It is the passing timescale, and Round 9 showed how fragile it is.

**Hidden traps I checked in the code:**
- **Refit; don't just set slopes to zero.** The slopes are measured from rank K (or level `L_K`). `replace(p, b_obs=0)` leaves the intercept at its rank-K value, which applies the noisiest band's noise at every rank. Each restriction needs:
  - a constrained refit of the intercept;
  - a refit of everything downstream: `jump_c`, the drift and its refinement, and the starting ladder `L0`.

  The existing fallbacks are not these constrained estimators. For example, β = 0 at `:1239` uses a median.
- **Spec-B on Facebook.** Weekly noise is `σ_obs = sqrt(floor² + excess²)`, and the floor has its own slope from the daily-replication instrument (`:996`). So `b_obs = 0` on Facebook only flattens the excess; Facebook noise still depends on rank. The arm should be labelled "excess-homogeneous". Also, the excess fit drops bands whose excess is zero (`:1253`), so a fixed-slope intercept averages only the positive bands and comes out biased upward.
- **Jump scaling follows `b_ξ`.** `_jump_scale_of` (`:527`) gives jump variance `c(1+2b)e^{2b·dz}`, and `jump_c` is estimated with that same `b` (`:1174–1180`). Setting `b_ξ = 0` makes jumps rank-uniform, with variance about `λ_J·c` everywhere:

  | Panel | Head jump variance if uniform | Observed at the head | Round 6 at the head |
  |---|---:|---:|---:|
  | Submissions | ≈ 0.0025/wk | 0.00248 | 0.00051 |
  | Facebook | ≈ 0.0058/wk | 0.00014 | 0.00295 |

  So `b_ξ = 0` should help Submissions' top-10 turnover (0.150 vs observed 0.300) and worsen Facebook's (0.475 vs 0.350). No zero-scalar jump rank rule fits both panels.
- **How large the noise slopes are at the head.** The Gate's top-100 sits about 3.6 (Facebook) to 4.8 (Comments) log-rank units above rank K. There, Submissions' slopes shrink the noise SD to 0.42× (`b_obs`) and 0.51× (`b_ξ`) of its rank-K value. A rank-homogeneous refit roughly doubles head transient variance on Submissions and adds 30–60% on the other panels.
- **The model hides its own damage.** The starting-ladder deconvolution and the drift refinement both work to hold the observed ladder (`:349`, `:405`). Ladder spans and head share will look fine under almost any restriction. Damage shows up in turnover, rank-1 churn, boundary crossings and departures.
- **Pooled cov90 hides errors that cancel.** Intervals that are too wide at the head and too narrow near K can still pool to about 0.90.
- **Never drop `b_abs` without `a_abs`.** On its own, `b_abs = 0` puts Instagram's rank-K absence rate (about 7.6% a week) onto the head. It also blanks head members of the forecast ensemble, because absence is applied in `forecast_endpoints` (`:1970`).

## 2. What to run now

These runs use DEVELOPMENT data only, one at a time under `heavy_lock`, with every Gate evaluation logged.

**Nested parsimony path**

| Arm | Restriction | Scalars | Spec-B and drift handling |
|---|---|---:|---|
| M0 | Round 6 as committed | 12 | — |
| M1 | `λ_exit := 0` (needs an opt-in flag to get past the `1e-4` clip) | 11 | refinement re-run |
| M2 | M1 + β = 0, with `σ_L0` refit as the weighted mean of the band log-variances | 10 | closed-form drift and refinement recomputed with flat `σ_L` |
| M3 | M2 + one joint slope `b_T` (on Facebook it is the excess slope; the floor is kept) | 9 | `jump_c` re-estimated with the `b_T` jump scale; drift and `L0` refit |
| M4 | M3 + `b_T := 0`, intercepts refit (jumps become rank-uniform) | 8 | Facebook keeps the floor slope only. This arm is meant to show where things break |

**One-at-a-time arms from Round 6** (these become the paper's ablation table)

| Arm | Change | Scalars |
|---|---|---:|
| A1 | β = 0 | 11 |
| A2 | `s_vol = 0` | 11 |
| A3 | `c_J = 0` (the existing `S2-var`) | 11 |
| A4 | `b_J := 0` with `b_ξ` free | 12 |
| A5 | Gaussian innovations | 12, one fewer non-parametric object |
| A6 | Closed-form drift only | 12, seven fewer knots |

**Metrics.** Every arm is compared with M0 on the same seeds, origins and cohort.
- **Goal 2, split by permanent-rank stratum** (top `K/64`, `K/64–K/16`, `K/16–K/4`, `K/4–K`) **and by volatility tercile:**
  - CRPS on both level and log-rank at 1, 4, 13, 26 and 52 weeks;
  - **cov90 per stratum** (not pooled) and PIT SD;
  - fair head Brier and head share-shift MAE and correlation;
  - all with paired standard errors from bootstrapping origins and entity clusters.
- **Goal 1, 20 paired seeds with bands:**
  - weekly rank-1 churn, top-10 and `K/64` turnover;
  - boundary crossing ratio and weekly departure rate;
  - **Instagram's split of departures into immediate / returning / terminal**.

  Head share and ladder spans are reported, but they are protected by construction and so don't count as evidence of fit.
- **Gate v1:** report the paired difference next to Screen S1's standard error (0.010–0.020). Use it only to veto a regression larger than 2 SE.
- **Planted recovery:** simulate from M2 and refit Round 6. The β estimate needs a known, unbiased null at T = 52, 86 and 213. The held-out β = 0 test depends on this.

## 3. Decision rule

**Promote a reduced arm to primary only if all of these hold:**
- (a) it saves at least 2 scalars or one non-parametric object;
- (b) on all four panels, every stratum × horizon cell has a paired CRPS difference (level and log-rank) whose 90% upper bound is at most +1% relative;
- (c) cov90 in every stratum stays in [0.86, 0.94] wherever Round 6's does;
- (d) no Goal 1 head metric leaves the empirical band where Round 6 is inside it, the boundary ratio stays in [0.95, 1.05], and Instagram's departure split is no worse than Round 6's;
- (e) no Gate veto fires.

This rule is fixed before any arm runs, and the choice is made once. Changing the primary changes a default, so you would need to approve it.

**Otherwise Round 6 stays primary.**
- The best nested arm that ties goes into the held-out protocol as a pre-registered smaller comparator, so held-out data also answers the parsimony question.
- A1–A6 go into the SI as the mechanism ablation table.
- β stays free in the primary. β = 0 is tested on held-out data using the β estimate with its planted-null confidence interval, plus arm A1. Facebook's β ≈ 0 reflects its narrow 3× size range, not evidence that β is zero.

**Framing either way:** present Round 6 as six core dynamics, three rank-law exponents (each one a testable hypothesis) and three observation-process scalars. That makes the model easier to read than any refit would.

## 4. Prediction before running

- **M1 ties exactly:** Gate within ±0.002, and Goals 1 and 2 unchanged within their bands.
- **M2 ties on pooled measures**, with head effects of mixed sign. On Comments, top-10 turnover overshoots further (about 0.35 vs observed 0.267) while rank-1 churn moves toward the observed 0.028. Instagram's head turnover improves.
- **M3 (9 scalars) is the realistic candidate.** I expect it within about 1% CRPS in most cells, with head-stratum cov90 shifting by 1–3 points. It may fail criterion (b) on Submissions at 26–52 weeks.
- **M4 (8 scalars) breaks at the head, worst on Submissions:**
  - head-stratum cov90 above 0.95 and `K/4–K` cov90 below 0.86, while pooled cov90 stays near 0.90;
  - Comments rank-1 churn far above 0.028, and top-10 turnover overshooting;
  - Gate top-100 displacement and collision moments regressing by more than 2 SE on both Reddit panels;
  - Facebook's head getting even more jump variance than it already has;
  - head share and ladder spans looking fine throughout.
- **A5 (Gaussian innovations)** nearly ties on Goal 2, because the filter is already Gaussian, but loses on departures and turnover.
- **A2 (`s_vol = 0`)** loses clearly in the volatility-tercile cells.

The most likely honest outcome: **Round 6 stays primary, with M3 as the stated 9-scalar comparator.**
