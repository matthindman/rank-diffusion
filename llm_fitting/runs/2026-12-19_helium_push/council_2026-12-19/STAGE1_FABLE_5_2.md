# Stage 1 council review — Fable 5.2 (blind)

**Verdict: PURSUE Thread A only, as an unproven candidate. P(≥ `P4_m3_9sc`) ≈ 40% (range 25–55%).** The headline numbers reproduce from the JSONs, but the γ_L arms are plug-ins, not refits, and no comparison carries an uncertainty estimate. I ran no simulations, modified nothing, touched no sealed path, and did not read the other reviewers' files.

## 1. Probabilities by thread

| Thread | P(yields model ≥ `P4_m3_9sc` on the three goals) | Reading |
|---|---|---|
| A: γ_L coupling | **~40%** | Real, monotone calibration signal; small CRPS gain; neutral macro; parsimony claim overstated |
| B: SV as a model extension | ~5–8% | The SV arm was handicapped, so its failure is not adjudicated, but nothing positive supports it either |
| B: SV as a stylized fact | n/a for the model | "Volatility is persistent" is supported; the static/dynamic split and the N/E "mirror" are not |
| C: external platforms | ~0% for the model | Paper material at best, and currently not reproducible from committed code |

The 40% is for "a γ_L variant, properly refit and with γ fixed by a declared rule, is at least as good on development data". The chance it is clearly better and survives held-out data is nearer 20–25%. Both clear the owner's 10% rule.

## 2. Three-goal scorecard for γ_L

**What I verified.** Recomputing from `exp7_master_*.json` and `exp8_p4_gammaL_and_ne.json` reproduces every Thread A number: 14/17 wins, −0.273% / −0.317% mean X-CRPS, worst cells +0.07% / +0.15%, tilt 4.03 → 2.58 → 1.45 pp, all Gate v1 values, and all Goal 1 medians.

**Calibrated forecasts (the real signal).**
- Tilt falls with γ_L in essentially every one of the 17 cells on all four panels. This dose-response is the strongest evidence in the push.
- The CRPS gain is concentrated in one panel. Per-panel mean at γ=0.5: Reddit submissions −0.69%, Facebook −0.21%, Instagram −0.08%, Reddit comments −0.02%.
- The gain comes from sharpening calm entities (vol_low up to −3.6% on Reddit submissions). CRPS for volatile entities gets worse at γ=1 on Facebook (+0.16 to +0.74%) and Reddit submissions (+0.08 to +0.46%).
- Coverage falls on Facebook at h=26: 0.895 → 0.881 → 0.870 overall, and 0.912 → 0.877 → 0.847 for calm entities. γ=1 over-corrects there (tilt −4.33 pp).
- The panels want different γ: Facebook about 0.5, Reddit about 1, Instagram above 1. No single fixed value fits all.

**Macro structure (neutral).**
- The large misses are untouched: Reddit submissions head share 0.526 vs 0.345 empirical, boundary ratio 1.005 vs 1.217, top-10 turnover 0.129 vs 0.271; Reddit comments head share 0.654 vs 0.502.
- "+35% to +96% tail weight" is the rise in excess over 1. Against the data, γ=1 closes 21% (Reddit submissions), 30% (Facebook) and 9% (Reddit comments) of the 52-week gap.
- Facebook top-10 turnover moves 0.400 → 0.375 → 0.350 with no bands reported, so I cannot tell whether that is more than seed noise. AGENTS.md requires bands for head claims.
- Reddit submissions rank-1 churn worsens: 0.152 → 0.190 against 0.057 empirical.

**Parsimony (overstated).**
- "Zero extra parameters" is not right by the repo's own convention: `CommonParams.n_free_scalars()` adds one scalar when `gamma_L > 0`.
- γ=0.5 was picked from a three-point grid after seeing scores, which is tuning to a score. It also has no structural meaning.
- γ=1 is the defensible form: v_i becomes an entity clock scaling all diffusive variance. It is not quite "one multiplier", because jump variance is not scaled by v_i (`qL` in `filter_endpoints`).
- A declared-moment estimator already exists (`fit_gamma_L`, s_long/s_vol). MODEL_STATUS records that it worsened CRPS at every horizon in the Stage 2 ablation. Helium neither reports its value nor addresses that contradiction.

## 3. Code and statistical audit

**Thread A**
1. **Plug-in, not refit.** `fit_p4_suite` deep-copies P4 and sets `gamma_L`; σ_L0, s_vol, c_J and drift are not re-estimated. Round 10's own rule was "exact constrained refitting, no naive plug-in".
2. **γ=0.5 lowers total lasting variance.** With E[v]=1, E[v^0.5] = exp(−s²/8), about 0.93 at the s_vol ≈ 0.75 I found in Round 10's results. Part of its "sharpening" may be a variance cut rather than coupling.
3. **No uncertainty anywhere.** Per-split gate errors were not saved, so paired standard errors cannot be computed. The gate deltas (−0.010 to −0.019) sit against per-split SDs of 0.03–0.07. "1/5 → 3/5" on Reddit submissions is a threshold crossing near a baseline whose own SD is 0.06.
4. **The 17 cells are not independent.** They are four panels with nested horizons and overlapping origins, so 14/17 is not a sign test.
5. **Fair points:** seeds are paired across arms, the 90% interval indexing is correct for 39 members, and training is strictly prefix-only.
6. **Record gaps:** `P4_m3_9sc` does not appear in MODEL_STATUS, and none of these gate evaluations (about 25) is in GATE_LEDGER.

**Thread B**
1. **The SV arm is mis-specified.** `SV_base` takes the 11-scalar A3 fit and zeroes `beta` and `lam_exit` and overwrites the slopes, with no refit of σ_L0, intercepts or drift. The Instagram rank-1 blow-up (0.853) and Reddit comments head share (0.767) may be this, not SV.
2. **The estimator is not unbiased.** On the static planted world it recovers s_stat 0.40 against a true 0.60, and returns s_dyn 0.10–0.17 under the null. Against the γ=1 null (0.166), GitHub is 1.9×, not 2.7×.
3. **The static/dynamic split is not identified.** ρ sits at the grid cap (0.992) for Instagram, giving an 86-week half-life on a 52-week panel. Facebook flips between s_stat/s_dyn of 0.26/0.88 and 0.68/0.63 at adjacent origins. The underlying autocovariance only declines 17–34% over one to two years.
4. **R² is uninformative here.** It is a three-parameter grid fit to about 12 lag points.
5. **The N/E "mirror" is weak.** s_dyn is close for N and E (Reddit submissions 0.33 vs 0.37, Facebook 0.49 vs 0.59); the share gap comes mostly from the s_stat denominator. E = X − log N also inherits a variance that scales with 1/N, so persistent N produces persistent volatility in E mechanically. There are no intervals.

**Thread C**
1. **The boundary numbers are not reproducible.** The committed `exp6_canonical_portfolio_boundary.json` has `pooled_med: null` for every panel, and `analyse()` returned `not_adjudicated` for Stack Overflow. The quoted R̃/c values exist only in `exp6_canonical_boundary_pooled.json`, which no committed script writes.
2. **GitHub ratios are unstable.** At k=K, activity is −0.36 [−0.47, −0.26] and stars is 0.237; one stratum has negative variance and one is NaN. The "0.457 / 0.611" are medians over by-k points with intervals as wide as [0.03, 1.78].
3. **The GitHub universe is truncated.** The fetch takes the top 8,500 repos per half-year and drops repo-weeks with fewer than 5 events, so entry and exit at chunk boundaries are artificial.
4. **Stack Overflow γ_N = 0.147 is not a clean power law.** The bottom three strata are flat (SD 0.217, 0.210, 0.212 over a 4.4× range); the slope comes from the top four strata (39–155 tags each). The bootstrap interval ignores that misfit.
5. **Labels and process.** Table D lists 26-week blocks where the portfolio code used 52. The "frozen" protocol was deviated from after results, so this is exploratory. Stack Overflow and GitHub are not in EXPOSURE_LEDGER.

## 4. Top three next steps

1. **Measure γ_L from a declared moment, per panel and origin.** Use the existing s_long/s_vol estimator and a log-log slope of long-horizon squared forecast error on v̂_i by horizon. If the estimates sit near 0.5–1 and order Facebook < Reddit < Instagram, Thread A is real; if they sit near 0, stop.
2. **Refit properly and rerun with uncertainty.** Re-estimate σ_L0, s_vol, c_J and drift under γ_L ∈ {0, estimated, 1}; save per-split gate errors and per-origin CRPS; report paired differences with standard errors and 20-seed bands. Falsifier: paired gate and CRPS differences within one SE, or Facebook coverage staying below 0.88.
3. **Park B and C until they are cheap to fix.** For C, commit the code that produced the pooled boundary file and rebuild GitHub without the per-chunk cap before any placement decision. For B, a fair SV arm needs the same constrained refit; I would not spend on it before step 1 is in.

## 5. Summary line

**PURSUE (Thread A only); P(≥ `P4_m3_9sc`) ≈ 40%.** My #1 recommendation is to estimate γ_L from a declared moment and rerun the head-to-head with full refits and paired standard errors before any talk of promotion; treat SV and the external platforms as unproven descriptive material.
