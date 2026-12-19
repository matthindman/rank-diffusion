# Research Council, Stage 1: Independent Memo (Claude Opus 5.5)

I wrote this blind and read-only. I used only development artifacts, and I opened nothing in `research_council_2026-11-27/`. Besides the two briefing documents and `common_rankdiff.py`, I opened two archived development JSONs: `runs/2026-11-25_common_model/round6_meta/diag_round6.json` (band gaps `d61`, third cumulants by lag `d62`) and `round6_meta/r6_meta_compact_gold.json` (empirical, S2 and S3 values of D, m21, m12 and leverage), plus the `p_fall`/`p_rise` code in `round3_gold_benchmark.py`. Nothing here is adopted; defaults, protocols and unsealing are the owner's decisions.

---

## 1. Strategic diagnosis

**The biggest gap: the paper's science sits in the part of the model that is least identified.** The well-identified core of Common-S2 is random growth plus short-lived AR(1) swings: lasting SD σ_L(L), the AR(1) parameters φ and V_ξ(z), observation noise σ_obs(z), volatility spread s_vol, absence, exit and the Atlas balancing drift. The dossier itself says that baseline is already known. What makes the paper new is the departures:

- heavy-tailed lasting change (Finding 1);
- asymmetric memory and the Reddit-vs-Facebook persistence divide (Finding 3).

Those departures live in one block of the model: what happens after large moves. That block is set by conventions and split across two arms that do not nest:

- λ_J = 0.02 per week is fixed.
- The jump rank law is borrowed from b_ξ.
- The drift half-life is fixed at 52 weeks.
- The surge half-life sits at the top of its search grid: 52 weeks on FB, Comments and Submissions, and `SURGE_HL_GRID` stops at 52.
- Surges are positive only.
- S3 switches jumps off entirely (`if (not asymmetry) and gap_share > JUMP_MIN_SHARE`).

A referee who asks "what is your model, and which parameter is your finding?" currently gets two models and a list of conventions. A PNAS-level framework needs one nested law in which each headline hypothesis is a restriction on a parameter. Each parameter needs a declared moment and planted recovery, with S2 as the exact special case.

The predictive misses sit in the same block:
- Reddit persistence ρ: S2 gives −0.047 / −0.041 against +0.145 / +0.155 observed.
- Reddit D: S2 gives −0.021 / −0.041 against +0.132 / +0.222.
- Submissions 52-week share-shift correlation: S2 gives −0.44 where S3 gives +0.81.
- Top-10 turnover misses in opposite directions: too high on FB (0.475 vs 0.350), too low on Submissions (0.150 vs 0.300).

**Where counting scalars hurt.**

1. **The S2/S3 fork.** Turning jumps off in S3 kept it at 14–15 scalars, but it means S2 and S3 don't nest. "Permanent jumps vs fading surges" therefore can't be tested as a restriction on one model.
2. **Borrowing the jump rank law from b_ξ.** This saved one scalar but imposes a law the program's own band gaps contradict.
   - The packet's own figures: about 21× too much jump variance at the FB head (0.00295 vs 0.00014), about 4.9× too little at the Submissions head (0.00051 vs 0.00248) [own arithmetic].
   - In `d61`, half the slope of log band gap on z − z_K is 0.335 / 0.323 / 0.081 / 0.025 for FB / IG / Comments / Submissions, against b_ξ = 0.08 / 0.05 / 0.06 / 0.17 [own arithmetic, unweighted].
   - Dropping the head band (about 7 entities) gives 0.155 / 0.086 / 0.168 / 0.107 [own arithmetic].
   - These slopes are fragile. But the direction of the FB correction (steeper) and the Submissions correction (flatter) survives dropping the head band, and it matches the opposite-direction top-10 turnover misses.
3. **Conventions hide identification limits.** Lags h ≤ 52 identify how much of a move is retained within the horizon, not whether it is permanent; the conventions present that limit as a modeling choice. They have also drifted: the `_estimate_stage3_drift` docstring says the drift half-life is 156 weeks, but `DRIFT_HL_FIXED` is 52.
4. **The count leaves out what a referee will count.** There are 8 fixed conventions (packet §2.2) and a data-dependent switch between 11 and 12 scalars (gap_share > 0.20). One convention is binding: on Instagram the robust lasting core is exactly 0 in 6 of 7 inside-K bands (`d61`), so IG's gap_share of 0.977 and its S2 core come from the 15% floor, not from the data.

**Recommendation:** report Goal 3 as three counts (mechanisms, declared moments, conventions), and accept extra scalars when they remove conventions or the fork.

---

## 2. Proposals

### P1. One-arm Shock-Memory Law (SML): the Challenge 7 answer (generative; replaces S3)

**1. Target and payoff.** Challenges 1, 3, 4 and 7. One equation whose three non-baseline parameters are the paper's hypotheses:
- (c_J, b_J): heavy-tailed lasting change with its own rank law;
- α: what large shocks leave behind;
- σ_d: persistent momentum.

If all three are zero, the model reduces to Atlas random growth plus AR(1) transients. Held-out tests become sign predictions on these parameters, and the framework carries over to any weekly ranked panel.

**What motivates it (checked on the development JSONs):**
- *D is a "what happens after big moves" statistic.* The gold harness defines p = mean(y | decile) / mean(x | decile) (`round3_gold_benchmark.py:182–186`). So when the two extreme deciles have means ±m, **D = −(Ȳ_d1 + Ȳ_d10) / m exactly** [own derivation]. D measures what happens after big moves of either sign: it is the sign-blind (even) part of E[y | x] in the tails. On Reddit, the biggest movers in both directions go on to underperform their stratum.
- *m21 tracks the same signal.* sign(m21) = −sign(D) on 4 of 4 panels (empirical, gold JSON):

  | Panel | D | m21 |
  |---|---:|---:|
  | FB | +0.031 | −0.107 |
  | IG | −0.087 | +0.038 |
  | Comments | +0.132 | −0.103 |
  | Submissions | +0.222 | −0.163 |

- *S3 gets D right with the wrong shape:*
  - D: 0.149 / 0.162 (good).
  - m21: −0.310 / −0.345, which is 2.1–3.0× too negative [own arithmetic].
  - m12: +0.097 / +0.103, against −0.022 / +0.007 observed.
  - Leverage: 0.89 / 0.88, against 1.11 / 1.13 observed.

  A one-sided surge necessarily adds variance after rises (m12 > 0); Reddit shows none.

**2. Core math (generative).** Keep S2, replace both its jump block and S3's surge block:

$$L_{i,t+1}=L_{it}+g(z^*_{it})+\sigma_L\eta^L+d_{it}+B^J_{it}\,(J_{it}+\alpha|J_{it}|),\qquad e_{i,t+1}=\rho_m e_{it}-\alpha B^J_{it}|J_{it}|$$

$$L^*_{it}=L_{it}+e_{it}\ \text{(sets rank)},\qquad X_{it}=L^*_{it}+\xi_{it}+\sigma_{\rm obs}\sqrt{v_i}\,\eta^\varepsilon_{it}$$

with J = σ_J(z)·Z, σ_J(z) = √c_J · e^{b_J·clip(z − z_K, −8, 0)} / √(1/(1+2b_J)), d_it as in S3, and ρ_m = 2^{−1/52} as one shared memory timescale.

- **Reading it.** A jump moves X by J at once and by J + α|J| in the long run. α < 0 means every large disruption, up or down, costs |α|·|J| over about a year: rises partly fade and falls compound. α > 0 means large moves are followed by growth. The mean drift this adds, α·λ·E|J(z)|, is absorbed by the Atlas fixed point.
- **Design note.** e is simulated inside `step_lasting`, so `_refine_drift_smooth` balances it. S3's surge, by contrast, is added in `step()` after `step_lasting()`, and the drift refinement simulates `step_lasting` only. The balancing drift never sees S3's surges. That may explain S3's boundary ratios of 1.13–1.16 (a hypothesis; checking it costs one re-scoring).
- **Estimator.**
  - (c_J, b_J) come from the P2 surface fit.
  - α comes from m21: solve m21_SML(α; θ̂) = m21_emp with the existing three-step Monte Carlo fixed point. α is set to 0 unless the gap exceeds 2 cluster SEs.
  - σ_d comes from the existing gapped-covariance moment, with the surge term replaced by e's exact covariance. That covariance is O(α²), because the transient share averages to zero across signs [own derivation].
- **Filter.** Four states [L, ξ, e, d], with Cov(ΔL, Δe) = −α²σ_J² in each jump week.

**3. Simplicity and identification.**
- **Count:** 14 scalars on FB/IG (S2 + b_J + α; σ_d is 0 by its gate or because T < 75) and 15 on Reddit. That equals S3's count, but with one arm instead of two.
- **Removed:** the three surge scalars (λ_s, μ_s, hl_s), the asymmetry flag, the symmetrized innovation pool, the half-life grid, the 35% surge budget cap and the borrowed b_ξ. Conventions go from 8 to 6, or 5 if P2 also retires the 15% floor.
- **Zero-out:** α = 0 makes e ≡ 0. With b_J = b_ξ and σ_d = 0, SML is bit-identical to S2.
- **Honest limit:** at fixed tail variance λσ_J², m21 scales as α·λ^{−1/2}, so α's scale inherits the λ_J convention. Report sensitivity for λ ∈ {0.01, 0.02, 0.04}.

**4. Anti-duplication (§6).**
- *Decline-state switch:* there is no hidden regime. The extra continuation per week is about 0.013·α·|J| (1 − ρ_m = 0.0132 [own arithmetic]), far below weekly noise, so the permutation-null result on decline runs (R2A D2) still holds.
- *R8 drift_core:* R8's symmetric drift made D worse (−0.054 / −0.081). Here D comes from α, and P2 removes the bandwise subtraction behind D11.
- *κ5 re-pooling, the R4 surge gate:* SML uses neither κ5 nor any gating.
- *R7 affine minorant:* b_J comes from an unconstrained smooth law, not inequality-constrained band gaps.

**5. Pre-run predictions.**
- *Fixed by symmetry, no fitting:* m12 ≈ 0 and leverage ≈ 1 on every panel. Reddit's m12 values are consistent with this (both empirical CIs cover 0). Leverage stays a residual, but on the right side of S3. FB/IG m12 (+0.098 / +0.088) stay residuals.
- *Signs:* α̂ < 0 on Reddit, ≤ 0 on FB, > 0 on IG (low confidence at T = 52).
- *Goal 1:*
  - Reddit D ≥ 0.07 without being fitted.
  - ρ ≥ +0.08.
  - Boundary ratio within [0.98, 1.06].
  - Top-10 turnover falls below 0.475 on FB and rises above 0.150 on Submissions, via b_J.
- *Goal 2:* Submissions 52-week share-shift correlation ≥ +0.5; X CRPS at h ≤ 13 within 0.3% of S2.
- *Gate v1:* within ±0.01 of S2 per panel, sign unknown, because b_J changes top-100 variance.
- *Main risk, size of the effect:* my order-of-magnitude estimate is |m21| ≈ 0.015·|α| on Comments at λ = 0.02 [own arithmetic: one-year windows, Gaussian J, σ_J(K) = 0.425]. That is about 7× short of −0.103 even at α = −1, while D looks roughly reachable.
  - If α̂ hits −1, SML is falsified as the whole explanation.
  - That would still be informative: the sign-blind effect would then need heterogeneous jump exposure (volatility drag).
- *Planted recovery:*
  - The sign of α is recovered in ≥ 90% of 20 seeds at T = 213.
  - False positives stay ≤ 10% when S2 is true.
  - In a world where S3 is true, SML must flag its own misfit through m12.

**6. Cheapest diagnostic.** In a scratch copy, add the two lines (L += α|J| and the e state). Simulate `reddit_comments_ext` at α ∈ {−0.5, −1} with 3 seeds, and read D, m21 and m12 with `_asym_from_windows`. Kill if, at α = −1, |m21| < 0.05 or D < 0.066.

---

### P2. Joint smooth-law surface estimator (0 scalars; estimator; prerequisite for P1)

**1. Target and payoff.** Challenges 1 and 3. One change fixes three things:
- D11, where bandwise subtraction leaves lasting variance at exactly zero;
- IG's floor-bound core;
- R7's fragility to single noisy bands.

It also supplies the moment for b_J. It is the precondition for adding σ_d or α without repeating R8.

**2. Core math (estimator only).** Hold φ̂ at the R6 pooled profile, which guards against R9-B's φ collapse. Replace "7 bandwise NNLS fits, then log-WLS on the positive bands" with a direct fit of the smooth laws to the band × lag surface:

$$\min_\theta\sum_b w_b\sum_{h\le H}\frac{[\hat D_b(h)-D_b(h;\theta)]^2}{\sum_h\hat D_b(h)^2},\quad D_b=2\sigma^2_{\rm obs}(z_b)+2V_\xi(z_b)(1-\phi^h)+[\sigma_L^2(L_b)+\lambda_J\sigma_J^2(z_b;c_J,b_J)]h+\sigma_d^2 f_{\rm vel}(h)$$

- Weights stay as now: w_b = min(n_b, 100) across bands, uniform across lags.
- The Spec-B floor is a lower bound.
- The robust core uses the same laws on the interquartile surface via `_model_increment_ratio`.
- Every component is exponential-linear in z, so no band can hit zero.

**3. Simplicity and identification.** +0 scalars, and the same moments as R6. Positivity truncation disappears, and the 15% floor becomes a guard rather than a value-setter. Where every R6 band is already interior, the estimates should barely move; that is the zero-out condition.

**4. Anti-duplication.** D11 and R8 failed through bandwise subtraction; R7 failed through inequality constraints on noisy gaps. P2 has neither. R9-C fixed D11 but changed the lag weights; P2 keeps them uniform.

**5. Predictions.**
- *S2 on FB / Comments / Submissions:* |Δβ| < 0.05, |Δ log σ_L0| < 0.1, Gate within ±0.005, X CRPS ties.
- *IG:* a positive robust core in at least 5 of 7 bands (currently 1 of 7), and gap_share below 0.977.
- *S3 or SML on Reddit:* zero-variance bands go from 5–6 of 7 to 0 of 7 in all 10 windows, and the across-origin SD of β roughly halves (R9-C reached 0.118 → 0.058).
- *Risk:* the IQR surface may genuinely imply a zero core on IG. Then IG's lasting core should be declared unidentified at T = 52.

**6. Cheapest diagnostic.** Refit the laws from the `d61` band arrays (lasting, AR(1) and observation variances per band) by level-SSE, and compare with the current log-WLS. This takes seconds. Kill if the S2 laws move beyond the thresholds above on at least 2 of FB / Comments / Submissions.

---

### P3. Splitting each mechanism by item count N and per-item reach E (0 generative scalars; estimator / instrument)

**1. Target and payoff.** Challenge 6 and Goal 4. It turns the production-structure split from a variance-share fact into a test at the level of mechanisms. The lean caches already store item counts (`build_lean_cache.py`: `post_count`, `n_posts`, `comment_count`, `submission_count`).

**2. Core math.** X = N + E exactly, so the window-2 change splits too: y = y_N + y_E. With the deciles sorted on total-X window-1 change x, that gives exact additive splits:
- D = D_N + D_E, where D_c = −Ȳ_{d1,c}/m₁ − Ȳ_{d10,c}/m₁₀;
- Cov(x, y) = Cov(x, y_N) + Cov(x, y_E), which splits ρ and σ_d;
- E[x² y] = E[x² y_N] + E[x² y_E] (m21, raw);
- E[x y²] = E[x_N y²] + E[x_E y²] (m12, split by the x channel instead).

The S2/SML moments (c_J, b_J, α) are also run on each channel separately. A two-channel SML (α_N, α_E) is follow-on work after confirmation.

**3. Simplicity and identification.** Nothing is added to the model. The identities are exact, and there are no new conventions.

**4. Anti-duplication.** Stage 1 P1.4 split only σ_L². No entry in the §6 dead-end list touches channel-level mechanisms.

**5. Predictions.**
- *Reddit:* D_N / D ≥ 0.6, and N's share of σ_d ≥ 0.6. This matches Submissions' item-count persistence (ρ = +0.171 vs +0.027 for per-item reach).
- *Meta:* at least 60% of the positive m12 (+0.098 / +0.088) comes from the reach channel x_E, i.e., surges in reach per item.
- *Held-out:* YouTube reach-dominated, with m12 > 0 and D ≈ 0.
- *Risk:* FB's item counts span only about a 3× range, so reach dominance there is partly mechanical. Report against a null where N is permuted.

**6. Cheapest diagnostic.** Compute the splits on the four caches with the gold harness's window builder, in about a minute. Drop the production-structure framing if Reddit's D_N / D < 0.4.

---

### P4. Single-change-point Rao–Blackwellized filter (CP-RBF) (0 generative scalars; filter)

**1. Target and payoff.** Challenge 2. A filter that matches how jumps are actually generated. As a by-product it gives a per-entity catalogue of jumps, which yields retention by sign at 13, 26 and 52 weeks. That is a check on P1's α that does not use D.

**2. Core math (filter only).**
- Run the current linear Kalman filter up to week T0 − 13.
- Over the last 13 weeks, consider "no jump" (prior (1−λ)^13) and "exactly one jump at week k" (prior λ(1−λ)^12).
- Each branch is an exact Kalman filter whose lasting process variance is σ_L² in ordinary weeks and σ_L² + σ_J²(z_i) in its jump week.
- Branches are weighted by their innovation likelihoods, and the forecast is the weighted mixture.
- Ignoring two or more jumps in the window drops about 2.8% of probability [own arithmetic].

**3. Simplicity and identification.** +0 scalars. When c_J = 0 every branch is identical, so the filter reduces exactly to the current one; Goal 1 is untouched.

**4. Anti-duplication.** `trim10` and similar tweaks changed the volatility posterior, not the state filter. Nothing is fitted to the variogram (unlike R9-E).

**5. Predictions (honest about signal-to-noise).**
- Jumps carry 54 / 69 / 40 / 39% of weekly lasting variance at rank K on FB / IG / Comments / Submissions [own arithmetic].
- But a single week's signal-to-noise is about 1: on FB the jump SD is about 0.6 against a one-week predictive SD of about 0.65 [own arithmetic]. So a one-step jump-mode filter would be almost the same as the linear one; any gain needs the 13-week window. About 23% of entities have a jump inside it [own arithmetic].
- *Expected:* X CRPS 0.3–1.5% better at h = 4–26 on FB and IG, ≤ 0.5% on Reddit; coverage within ±0.01; Gate within ±0.005.
- *Risk:* if big moves actually fade (α < 0), the filter locks them in and Reddit gets worse at 26–52 weeks. That outcome would itself be a forecast-based test of permanence.

**6. Cheapest diagnostic.** At one origin per panel, compare out-of-sample log predictive density over weeks T0 to T0+3 against the linear filter, analytically. Kill if the gain is below 0.002 nats per entity-week on all four panels.

---

## 3. Pre-mortem and stop rule

**What not to chase:**
1. **Submissions' one-time head compression.**
   - The symptoms: Gate 0.178 vs 0.165 for persistence; head share 0.577 vs 0.356; −0.193 location bias at 52 weeks.
   - It is a single secular event. The stationary model's job is to flag it, and it does: its out-of-period band is [49.0%, 64.2%] against an observed 34.0%.
   - R8's drop of head share from 0.577 to 0.436 through stationary drift is a warning, not a lever.
2. **Timescales and rates fitted from shapes at h ≤ 52.**
   - R9 showed that a better variogram shape does not give better forecasts.
   - The `d62` third-cumulant profiles have different shapes on different panels: FB concave (0.140 / 0.210 / 0.235 at h = 13 / 26 / 39), Comments nearly linear (about 0.014 per week), Submissions changing sign (−0.050 at h = 4, +0.218 at h = 39).
   - No single decay kernel fits all of them, which is why S3's surge half-life lands on the grid ceiling.
   - Declare λ_J and the memory half-life as conventions with sensitivity bands instead.
3. **Residuals with small samples or no identification:** IG's sign reversal (T = 52, censored panel), leverage of 1.11–1.13, FB's m12, and top-10 turnover (7–9 events). Pre-register these as residuals and held-out targets rather than fitting them on development data.

**Stop-and-unseal rule (a recommendation; each step is the owner's call):**
- **Budget:** at most two more rounds.
  - Round 10: P2, P4 and all the cheap kill tests.
  - Round 11: P1, with P3 alongside.
  - Every evaluation goes in GATE_LEDGER.
- **Freeze when either condition holds:**
  - **(a) A single-arm model clears all of these:**
    - Gate v1 ≤ R6 S2 + 0.01 on every panel;
    - X CRPS wins or ties (±0.3%) in at least 9 of 17 cells;
    - boundary ratio within [0.97, 1.06];
    - Reddit D, not fitted, has the right sign and at least 50% of the observed value;
    - planted recovery passes.

    If SML fails, freeze R6 S2 and name S3 as the stated rival.
  - **(b) Two consecutive rounds bring no Pareto gain larger than the paired across-origin SD.** At that point the development panels can no longer tell candidates apart.
- **Freezing the protocol means:**
  - a commit hash;
  - predictive comparisons against persistence, Model A and R6 S2;
  - sign hypotheses:
    - Reddit 2023–24: α < 0, σ_d > 0, D_N / D ≥ 0.6;
    - YouTube: reach-dominated, m12 > 0;
    - Wikipedia: σ_d ≈ 0, after its exposure audit;
  - the P5 test that excludes 2020 and July 2021 together.
- **Unsealing order:** the Reddit bridge first, then YouTube, then Wikipedia, with no after-the-fact amendment of the later protocols.

---

## 4. Provisional ranking

| Rank | Proposal | Type | Scalar change and conceptual effect | Cheapest kill test | Effort |
|---|---|---|---|---|---|
| 1 | SML (α, b_J, σ_d) | Generative | +2 or +3 vs S2 (same as S3's count). Removes the fork, 3 surge scalars and about 3 conventions; nests S2 exactly | 3-seed simulation at α ∈ {−0.5, −1}: need \|m21\| ≥ 0.05 and D ≥ 0.066 at α = −1 | High |
| 2 | Joint surface estimator | Estimator | +0. Removes D11 zero bands and IG's binding floor | Refit from `d61`: count zero bands, check S2 law shifts | Low–Medium |
| 3 | N/E mechanism split | Hybrid (estimator / instrument) | +0. Exact identities | Reddit D_N / D ≥ 0.4 | Low |
| 4 | Change-point filter | Filter | +0. Goal 1 bit-identical | Log-predictive gain ≥ 0.002 nats | Medium |

P2 has to come before P1, and P4's jump catalogue gives a D-free check of P1's α.
