# API_READY: gradient-boosted baseline forecaster (fork C, 2026-12-17)

The forecaster is frozen from this point. If a bug has to be fixed, the fix will be explained in
`API_READY_v2.md` and this file will not be edited.

| | |
|---|---|
| file | `llm_fitting/runs/2026-12-17_overnight/ml_baseline/gbm_forecaster.py` (305 lines) |
| version string | `gbm_forecaster.VERSION == "gbm_ls_v1"` |
| sha256 | `9600410379c7f7a1514b6056005cb715e17243a6f536e5f3800b9e80dd3eb471` |
| frozen at | 2026-12-17 20:55 JST |
| interpreter | registered `/Library/Frameworks/Python.framework/Versions/3.11/bin/python3`: numpy 2.0.1, scikit-learn 1.5.1 (`HistGradientBoostingRegressor`). No lightgbm, nothing installed. |

## Signature

```python
import sys; sys.path.insert(0, "<repo>/llm_fitting/runs/2026-12-17_overnight/ml_baseline")
from gbm_forecaster import forecast_gbm

ens = forecast_gbm(X_tr, R_tr, floors_tr, K, horizons, cohort_idx, n_ens=39, seed=0)
# ens: {h: ndarray of shape (len(cohort_idx), n_ens)} for each h in horizons
ens, info = forecast_gbm(..., return_info=True)
# info[h]: n_cand, n_rows, n_val, n_star (chosen location iterations), val_mae, z_q05/z_q50/z_q95
```

- `X_tr`, `R_tr`: (T0 × N) training arrays in the lean-cache format. `X_tr` is log1p(activity) and NaN when
  absent. `R_tr` is the weekly rank within the universe and NaN when absent.
- `floors_tr`: (T0,) absence floor per week (number ranked + 1).
- `K`: the top-K size. Centring uses med_K(t), the median of X[t] over entities with R[t] ≤ K.
- `horizons`: positive ints.
- `cohort_idx`: the columns to forecast. Normally this is the training top-K by absence-penalized
  permanent rank, present at T0−1, as in `parsimony_ablation_g2.py`.
- **Output units.** Each member is a draw of X(T0−1+h) − med_K(T0−1+h), conditional on the entity being
  present at T0−1+h. These are the units of `_forecast_exact_single_pass(...)[h]["X_cond"]`. Score a member
  against `Xr[T0-1+h, cohort_idx]`, where `Xr = X − med_K`.
- If a horizon cannot be fitted (T0 − h < 2, or fewer than 50 training rows), its block is all NaN and
  `info[h]["skipped"]` is True.
- An empty `cohort_idx` returns empty (0, n_ens) arrays.
- Seed convention in fork C's evaluation: `seed = 9000 + 100 × origin index`, the same as the model arms in
  Suite A.

## Runtime per origin (measured, development panels)

| panel | T0 | N | horizons | OpenMP threads | wall time |
|---|---|---|---|---|---|
| facebook_a | 36 | 14,000 | 1, 4, 13, 26 | 4 | 56 s |
| facebook_a | 36 | 14,000 | 1, 4, 13, 26 | 8 | 66 s |
| reddit_comments_ext | 160 | 50,000 | 1, 4, 13, 26, 52 | 4 | 92 s |

- Each horizon uses at most 400,000 training rows, so the cost hardly grows with N or T0. Expect 10–20 s per
  horizon.
- Peak memory is a few GB at N = 50,000.
- Set `OMP_NUM_THREADS=4`. Eight threads ran no faster.

## Determinism (verified)

- Repeated calls with the same inputs and seed return identical arrays (facebook_a o0;
  reddit_comments_ext o4).
- The output is identical at 4 and at 8 OpenMP threads (facebook_a o0, via threadpoolctl).
- Every regressor has a fixed `random_state`, which also pins the 200k-row subsample sklearn uses for its
  bin edges.

## Changes from the brief (all made before any comparison arm was scored; each is in the docstring)

1. **Members are IID draws from the pool of out-of-sample standardized residuals, not the fixed j/40
   quantiles.**
   - The harness scores every arm with the fair ensemble CRPS, which is unbiased for exchangeable random
     draws. Deterministic quantile members are scored too low by it.
   - Example: for a calibrated Gaussian forecast with M = 39, quantile members score 0.5517, IID members
     0.5646, and the exact CRPS is 0.5648, so quantile members would have a 2.3% advantage.
   - The exact [x(2), x(38)] interval still has 0.90 coverage under calibration.
   - `members="quantile"` gives the j/40 version. It is not used in any score.
2. **The location model's iteration cap is 1000, not 300. Early stopping uses the last 15% of target weeks,
   and the model is then refitted on all rows at n\*.**
   - At the 300 cap, n\* sat at 279–300 at 8 of 9 smoke-test horizons, so the cap, not the validation
     weeks, was setting the model size.
   - At the 1000 cap the facebook_a o0 values of n\* are 651, 415, 617 and 403.
   - Disclosure: at that origin the 1000 cap scored 0.1–0.2% worse X-CRPS than the 300 cap. It was kept,
     because it had been decided beforehand.
3. **The permanent-rank feature is the expanding absence-penalized mean rank up to t.**
   - At t = T0−1 it equals the training permanent rank.
   - The whole-window mean would leak later weeks into the training rows.
4. **How the features are encoded.**
   - "Weeks since last absence" is the number of consecutive weeks present ending at t.
   - The EWMAs enter as the deviation of the forward-filled level from each EWMA.
   - "Rolling MAD" is the rolling median of |1-week change|.

## Method in one paragraph (full text in the docstring)

- **Model pair.** There is one location model and one scale model per horizon. Both are sklearn
  `HistGradientBoostingRegressor` with absolute-error loss, learning rate 0.05, max_leaf_nodes 31 and
  min_samples_leaf 200.
- **Target.** Xr(t+h) − Xff(t), where Xr = X − med_K and Xff is the forward-filled level.
- **Training rows.** (entity, t) with t+h ≤ T0−1, the target observed and the entity seen by t. Each horizon
  takes at most 400k rows, as a fixed-seed subsample.
- **Features.** 18 features, all computed at t only:
  - the level;
  - an absent flag;
  - changes over 1, 2, 4 and 13 weeks;
  - deviations from EWMAs with half-lives 2, 4, 13 and 26;
  - the rolling median |Δ| over 13 and 52 weeks;
  - presence share over 13 and 52 weeks;
  - the current run of weeks present;
  - log rank;
  - log expanding permanent rank;
  - weeks observed.
- **Time split.** The last 15% of target weeks are validation rows.
- **Scale model.** It is fitted to |out-of-time residual| on the validation rows, cross-fitted by entity
  parity for the standardized residuals and floored at 0.05 × median |r|.
- **Members.** Each member is base + loc + scale × Z, with Z drawn IID from the pool of standardized
  validation residuals.

## Smoke-test scores (development data, GBM alone; not a comparison)

| panel / origin | h | X-CRPS | cov90 |
|---|---|---|---|
| facebook_a o0 (T0 = 36), 1000 cap | 1 / 4 / 13 / 26 | 0.2720 / 0.3512 / 0.4866 / 0.5060 | 0.909 / 0.896 / 0.887 / 0.913 |
| reddit_comments_ext o4 (T0 = 160), 300 cap | 1 / 4 / 13 / 26 / 52 | 0.2269 / 0.2532 / 0.3295 / 0.3960 / 0.4555 | 0.883 / 0.898 / 0.895 / 0.902 / 0.909 |

The paired comparison with P4_m3_9sc and M0_R6 is running in `eval_gbm_dev.py`, and its results will be in
`REPORT.md`.

## Addendum (20:58 JST, measurement only; the code is unchanged)

At the frozen settings (1000 cap, 4 threads), reddit_comments_ext o4 took 92 s and a repeat call
returned identical output. X-CRPS was 0.2269 / 0.2532 / 0.3289 / 0.3941 / 0.4534 at h = 1 / 4 / 13 / 26 / 52,
with cov90 0.883 / 0.900 / 0.898 / 0.900 / 0.913. The values of n\* were 143, 392, 886, 732 and 987.
