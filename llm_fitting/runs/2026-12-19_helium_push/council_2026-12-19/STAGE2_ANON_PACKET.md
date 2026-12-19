# Stage 2 Anonymized Cross-Examination Packet (2026-12-19)

You are one of three council reviewers (Peer X, Peer Y, Peer Z — identities stripped to avoid brand bias and sycophancy). Read all three Stage 1 reviews below, challenge weaknesses rigorously, concede where a peer caught something you missed, and work toward an **actionable consensus** on the owner's question:

> Is this line of research worth pursuing (>10% chance of producing a refined model as good or better than 9-scalar `P4_m3_9sc` on macro structure, calibrated individual forecasts, and parameter + conceptual parsimony), and what exact next steps should we run?

### Specific Fault Lines to Resolve Directly
1. **Probability calibration:** Peer Y gave `62%` (Thread A `60%`, Thread B SV `15%`), while Peers X and Z gave `40%` (Thread B SV `5–8%`). Update your own probability explicitly after reading the others' critical findings — especially Peer X's **simulated-survival cohort conditioning (`coh &= all(isfinite(fc))`)**, **51-cell absolute coverage error (`2.496 → 2.479 → 2.572 pp`)**, and Peer Z's **Stage 2 `fit_gamma_L` contradiction**, **flat bottom-3 SO strata**, and **`1/N` Poisson inheritance in `E`**.
2. **Thread A design:** How should we handle the **two-component vs. one-multiplier** question (`γ_L` on diffusive `σ_L` only vs. scaling *both* `σ_L` and `jump_c` by `v_i^{γ_L/2}`), **Jensen normalization (`E[v^{γ_L}] = 1`)**, **full constrained refit**, and **`fit_gamma_L` declared-moment estimation** vs. fixed `γ_L ∈ {0.5, 1.0}`?
3. **Thread B (SV):** Since all three caught the `exp7:60-67` `SV_base` bug, should we run **one clean bug-fixed constrained SV arm** in the next round, OR **park SV completely** until Thread A is adjudicated?
4. **Thread C (External platforms):** Exact consensus status for Stack Overflow (`γ_N = 0.147` vs. Poisson-subtracted `~0.11`, flat bottom 3 strata, `N`-only) and GitHub (boundary artifact bug + `LIMIT 8500` chunk cap).
5. **Single ranked action plan:** Propose the smallest decisive next experiment(s) with explicit pass/fail falsifiers and stop rules. Do NOT bloat scope.

### Format (concise, ≤900 words)
1. **Steelman & Challenges** (brief, quote-grounded vs. each peer)
2. **Updated Probabilities** (table: Thread A, Thread B model, Thread B empirical, Thread C, Overall `P(≥ P4_m3_9sc)`) + what moved you
3. **Consensus Design & Decision Rules** (exact arms, fixes, falsifiers, Thread B/C disposition)
4. **Final Line:** `[PURSUE / PIVOT / STOP]`, `P(≥ P4_m3_9sc)`, `#1 next step`, and any remaining sharp dissent.

---

## Peer X

# Helium Push — Blind Stage 1 Council Review

**Date:** 2026-12-19  
**Evidence tier:** Exploratory development evidence  
**Recommendation:** **PURSUE selectively. Retain `P4_m3_9sc` as incumbent.**

I inspected the five requested experimental scripts, both fitting helpers, the executive report, and all nine specified JSON artifacts. I verified their contents against commit `6ab4ef2` and independently recomputed the principal forecast comparisons, portfolio regressions, and volatility-decay fits from the saved results.  No files were modified, simulations launched, or sealed datasets accessed.

## 1. Verdict and calibrated probabilities

**My probability that the best Helium research thread produces a refined model at least as good as `P4_m3_9sc` across the three goals is 40%.**

I interpret success as a meaningful improvement in at least one goal, with practically equivalent or better performance on the others, surviving corrected evaluation and uncertainty analysis. An arbitrarily small positive coupling that reproduces the incumbent would not qualify.

| Research thread | P(competitive or better model) | Recommendation |
|---|---:|---|
| **A. Static temperament coupling, \(\gamma_L>0\)** | **40%** | Pursue immediately |
| **B. Dynamic stochastic volatility** | **8%** | Pursue identification and empirical diagnostics |
| **C. External platforms** | **3%** | Pursue selectively for comparative science |

These are judgmental research probabilities, conditional on competent follow-up. They are neither statistically estimated probabilities nor independent events to combine.

I separately assign about **70% probability** that a defensible empirical finding about time-varying volatility survives stronger controls, and **75% probability** that the Stack Overflow–Reddit item-count contrast survives a harmonized analysis. Both could improve the paper without improving the model.

Thread A clears the owner's 10% continuation rule comfortably. The apparent forecast gains are unusually consistent for a change this small, and the mechanism has a sound mathematical rationale. My estimate stays below 50% because the existing experiments contain important evaluation defects, and the strongest apparent calibration improvement partly conceals deteriorating coverage.

---

## 2. Three-goal scorecard

### Goal 1 — Macro structure

**Verdict: modest improvement in tail shape, mixed movement results, substantial inherited structural deficiencies.**

The following are the saved 20-seed medians from `exp8_p4_gammaL_and_ne.json`. The baseline medians agree exactly with `exp7` on all four panels.

| Panel and statistic | Empirical | P4 | \(\gamma=.5\) | \(\gamma=1\) |
|---|---:|---:|---:|---:|
| FB head share | .220 | .274 | .270 | .276 |
| IG head share | .399 | .396 | .395 | .395 |
| RS head share | .345 | .526 | .522 | .526 |
| RC head share | .502 | .654 | .657 | .662 |
| FB top-10 turnover | .300 | .400 | .375 | .350 |
| FB rank-1 turnover | .518 | .629 | .606 | .588 |
| RS top-10 turnover | .271 | .129 | .114 | .129 |
| RS rank-1 turnover | .057 | .152 | .154 | .190 |
| RC rank-1 turnover | .028 | .000 | .000 | .000 |
| FB 52-week tail ratio | 1.574 | 1.176 | 1.231 | 1.296 |
| IG 26-week tail ratio | 1.670 | 1.380 | 1.386 | 1.388 |
| RS 52-week tail ratio | 1.767 | 1.137 | 1.197 | 1.268 |
| RC 52-week tail ratio | 1.927 | 1.192 | 1.227 | 1.258 |

FB = Facebook Era A, IG = Instagram HM, RS = Reddit submissions, RC = Reddit comments.

The changes in Facebook turnover are encouraging. The Reddit submissions results deserve equal prominence. Full coupling increases rank-1 turnover by approximately 25% from an already excessive level. Half coupling reduces top-10 turnover where substantially more turnover is needed.

The tail result is real in direction, but the report's percentage presentation exaggerates its practical importance. I calculated the fraction of the empirical discrepancy eliminated,

\[
\frac{R_\gamma-R_0}{R_{\rm empirical}-R_0},
\qquad R=\frac{\operatorname{Var}(\Delta X)}
{(\operatorname{IQR}(\Delta X)/1.349)^2}.
\]

| Panel | Gap closed, \(\gamma=.5\) | Gap closed, \(\gamma=1\) |
|---|---:|---:|
| FB, 52w | 13.8% | 30.0% |
| IG, 26w | 2.0% | 2.7% |
| RS, 52w | 9.6% | 20.9% |
| RC, 52w | 4.7% | 9.0% |

The advertised 35–96% improvement describes growth relative to a small baseline excess over Gaussianity. Even on that measure, half coupling increases RC excess by only **18.2%**.

The larger structural failures remain essentially intact.

- RS and RC head concentration remains approximately 52% and 31% above the corresponding empirical shares.
- The RS boundary statistic remains near 1.007 against 1.217. RC remains near 1.002 against 1.143.
- The recorded RS return fraction remains approximately .093 against .010. RC remains approximately .097 against .006.
- There is no comprehensive demonstration here of improved ladder slopes, long-run stability, or persistence.

Finally, `exp7` lines 160–178 and `exp8` lines 65–75 discard the individual seed results after computing medians. Twenty paired seeds were run, but **paired uncertainty is unavailable**. The head results above are descriptive medians. Assertions of unchanged head share or reliably improved turnover require the missing bands.

### Goal 2 — Calibrated individual forecasts

**Verdict: a genuine reason to investigate coupling, with materially weaker calibration evidence than the report suggests.**

#### Movement gate

I verified the reported gate summaries.

| Panel | Historical mobility | P4 | \(\gamma=.5\) | \(\gamma=1\) |
|---|---:|---:|---:|---:|
| FB | .1474 | .0934 ± .0175 (4) | .0948 ± .0268 (4) | .1004 ± .0347 (4) |
| IG | .8062 | .3056 ± .1450 (4) | .2919 ± .1552 (4) | .2888 ± .1477 (4) |
| RS | .1531 | .1813 ± .0252 (1) | .1641 ± .0256 (3) | .1620 ± .0353 (3) |
| RC | .1596 | .1530 ± .0697 (3) | .1427 ± .0699 (3) | .1442 ± .0708 (2) |

Values are mean ± split SD across five origins, with wins against historical mobility in parentheses.

The three-of-four improvement is correctly reported. However:

- RS still loses to historical mobility on mean error in both coupled arms.
- FB's mean and split variability worsen monotonically.
- RC full coupling loses a historical-baseline win.
- Neither the split SDs nor the win counts establish superiority over P4. The paired differences are missing.
- The implementation has two defects that prevent me from accepting these as exact frozen Gate v1 results, detailed below.

The gate measures pooled, survivor-conditional movement. It cannot establish individual forecast calibration.

#### Endpoint forecasts

I recomputed the following from the four `exp7_master_*.json` files, weighting the 17 panel–horizon cells equally as the report does.

| Metric | P4 | \(\gamma=.5\) | \(\gamma=1\) |
|---|---:|---:|---:|
| Mean X-CRPS change | — | **−0.273%** | **−0.317%** |
| X-CRPS wins | — | 14/17 | 14/17 |
| Worst X-CRPS change | — | +0.074% | +0.146% |
| Mean log-rank CRPS change | — | **−0.276%** | **−0.267%** |
| Log-rank CRPS wins | — | 16/17 | 16/17 |
| Head X-CRPS change | — | −0.255% | −0.225% |
| Calm-tercile X-CRPS change | — | −0.753% | −0.951% |
| Volatile-tercile X-CRPS change | — | −0.004% | **+0.075%** |
| Mean signed coverage tilt | +4.03 pp | +2.58 pp | +1.45 pp |
| Mean absolute coverage tilt | 4.03 pp | 2.68 pp | 2.30 pp |
| Mean absolute all-endpoint coverage error | **2.46 pp** | 2.57 pp | 2.65 pp |

The **16/17 log-rank result** is an important favorable finding omitted from the headline. Half coupling also reduces absolute tilt in every cell.

There are three substantial qualifications.

**First, most of the gain comes from Reddit submissions.** That panel accounts for approximately 74% of the summed relative X-CRPS improvement at half coupling and 84% at full coupling. Across the other twelve cells, mean improvements are only 0.101% and 0.071%, respectively.

**Second, the volatile endpoints receive little benefit.** Both candidates worsen volatile-tercile X-CRPS at every FB and RS horizon. Across RS alone, full coupling improves calm-tercile CRPS by 2.65% while worsening volatile-tercile CRPS by 0.32%.

**Third, reduced tilt is an incomplete calibration criterion.** Both candidates lower overall `cov90` in **all 17 cells**. At full coupling, the average calm-tercile coverage falls by 1.97 pp while volatile coverage rises by 0.60 pp.

The clearest example is FB at 26 weeks.

| FB 26-week coverage | P4 | \(\gamma=.5\) | \(\gamma=1\) |
|---|---:|---:|---:|
| Calm | 91.15% | 87.67% | **84.65%** |
| Volatile | 87.34% | 88.16% | 88.98% |
| All | 89.46% | 88.10% | **86.99%** |
| Tilt | +3.81 pp | −0.49 pp | −4.33 pp |

IG's overall 13-week coverage also deteriorates from 85.20% to 84.70% and 84.73%.

A particularly informative additional calculation is the mean absolute deviation from nominal coverage across all **51 volatility-tercile × horizon × panel cells**. It is **2.496 pp for P4, 2.479 pp for half coupling, and 2.572 pp for full coupling**. The dramatic improvement in signed tilt produces almost no net improvement in stratum-level absolute calibration.

The artifacts also lack interval widths, directional tail misses, PIT distributions, endpoint counts and paired sampling intervals. The claims about sharpness and broad calibration therefore remain open.

### Goal 3 — Parsimony and conceptual simplicity

**Verdict: full coupling is the most elegant candidate. Half coupling currently has the better empirical risk profile.**

The relevant P4 equation is

\[
\Delta L_{it}=g(r_{it})+
\sigma_{L0}v_i^{\gamma_L/2}\eta^L_{it}+J_{it}.
\]

Passing and observation shocks already receive \(\sqrt{v_i}\).

I verified this in `common_rankdiff.py` lines 1413–1423, 1493–1504, 1541–1549 and 1662–1674. The candidate changes also propagate into the endpoint volatility posterior and the Kalman process variance.

At \(\gamma_L=1\), ordinary lasting, passing and observation innovations all share the same entity amplitude. That removes a structural exception and is conceptually attractive. The separate jump channel remains unscaled.

The scalar accounting needs precision.

- **Fixed zero, half or full coupling:** nine fitted scalars when the jump channel is active, under the restricted P4 accounting convention.
- **Estimated panel-specific coupling:** ten fitted scalars.
- **A globally estimated coupling:** one additional shared parameter.
- **A value selected after inspecting performance:** a specification-search cost even when subsequently fixed.

The generic `CommonParams.n_free_scalars()` counts positive coupling as an additional scalar and does not understand the P4 helper's restrictions. The restricted model therefore needs explicit accounting.

I would prefer \(\gamma=1\) if corrected results establish practical equivalence to \(\gamma=.5\). The current evidence does not establish that equivalence.

---

## 3. Adversarial code and statistical audit

### Finding 1 — The reported gate is incomplete and has a universe-selection problem

**Severity: critical for adoption.**

[exp7, lines 130–135 and 321–382](llm_fitting/runs/2026-12-19_helium_push/exp7_true_p4_vs_sv_t9.py#L321) and [exp8, lines 55–60 and 78–108](llm_fitting/runs/2026-12-19_helium_push/exp8_p4_gammaL_g1_gate.py#L78) first construct a full-panel matrix, then slice its rows at each gate origin.

```python
X_tr, R_tr, fl_tr = X[:t0_cut], R[:t0_cut], floors[:t0_cut]
```

The columns have already been selected. Recomputing permanent ranks within these columns cannot recover entities excluded by full-panel selection. The gate requires training-only membership, particularly for Instagram's censoring apparatus.

The Goal 2 loop does call the matrix builder separately with `t_max_idx=T0`, which is better. Whether its underlying cache retains every eligible training-prefix entity still needs verification.

There is also **no 2,000-draw bootstrap in either gate implementation**. The variable named `covs` stores indicators of model error beating baseline error. No empirical median confidence interval or gate median-consistency coverage is computed.

The principal gate arithmetic is recognizable, but the exact frozen-gate claim is unsupported.

### Finding 2 — Goal 2 conditions on the models' simulated survival

**Severity: critical for the forecast comparison.**

[exp7, lines 254–260](llm_fitting/runs/2026-12-19_helium_push/exp7_true_p4_vs_sv_t9.py#L254):

```python
coh = topK & np.isfinite(y_X)
for mn in m_names:
    coh &= np.all(np.isfinite(fc[mn][h][0]), axis=1)
```

An entity is scored only when it is observed in reality **and every one of 39 draws from every one of six models is finite**.

Even a single model with a 5% independent absence probability retains only \(0.95^{39}=13.5\%\) of such entities in expectation. The six-model intersection can reduce this further.

This is a shared cohort, which improves comparability within the retained sample, but it is forecast-dependent. Adding or removing a competing model can change P4's reported score. The selection particularly threatens the outer ranks, volatile entities and Instagram.

This resembles a defect explicitly recognized and corrected in `MODEL_STATUS.md` §2z-dy.

The 39-member coverage order statistics are correctly indexed. The problem is the selection before scoring. The imported CRPS implementation and cache construction are outside the specified audit files, so I cannot certify their finite-ensemble correction or membership integrity.

### Finding 3 — Positive coupling is a post-fit intervention

**Severity: major, and potentially the most productive scientific opportunity.**

[exp7, lines 51–57](llm_fitting/runs/2026-12-19_helium_push/exp7_true_p4_vs_sv_t9.py#L51) genuinely calls the restricted P4 helper. The baseline is credible. The positive-coupling arms then copy its parameters and overwrite `gamma_L`.

The original robust fitting machinery computes lasting increments without temperament scaling (`common_rankdiff.py` line 890). The jump-gap calculation, constrained lasting intercept and six-step Atlas drift refinement all precede the overwrite.

Consequently, \(\sigma_{L0}\), \(c_J\) and the balancing drift are inherited from the zero-coupling model.

There is an exact variance issue. For mean-one lognormal \(v\),

\[
E[v^\gamma]
=\exp\!\left[\tfrac12\gamma(\gamma-1)s^2\right].
\]

At \(s=.7\), half coupling gives \(E[v^{.5}]\approx .941\), reducing aggregate diffusive lasting variance by approximately 6% before considering jumps. Full coupling preserves the unconditional second moment under the simulator's normalized draw. Rank sorting can still change conditional variance and the required balancing drift.

Some of the half-coupling gain may therefore come from shrinking lasting variance.

The proper comparison should normalize \(v^\gamma\) by its expectation under the actual clipped distribution, propagate the coupling through the robust IQR calculation, re-estimate the variance allocation and refine drift again.

There is a second problem in the baseline's jump accounting. The jump gap uses the unclipped robust estimate, while the retained diffusive core is floored at 15% of the variance estimate (`common_rankdiff.py` lines 1177–1205). Where that floor binds, the two components can exceed the intended variance budget even before the constrained profile fit.

### Finding 4 — The dynamic-SV comparison changes several mechanisms simultaneously

**Severity: major for interpreting the failed SV model.**

`A3_s2var` is an unrestricted 11-scalar variance model, as confirmed by `parsimony_fit_helper.py` lines 33 and 193–195. It is not the nine-scalar P4 model with only its jump channel removed.

The SV template copies A3, overwrites its slopes, sets \(\beta=0\), removes exit and jumps, and switches to Gaussian innovations (`exp7` lines 58–67). It does not recompute the constrained intercepts or balancing drift after these changes.

The comparison therefore confounds the dynamic clock with different innovation tails, different parameter restrictions, different volatility estimation, and inherited drift.

There are also concrete filter inconsistencies in [sv_theory.py](llm_fitting/runs/2026-12-19_helium_push/sv_theory.py#L591):

- The simulator applies \(v_i^\gamma u_{it}\) to lasting variance. The filter uses `mt_L = mt**gamma_L`, effectively attenuating the dynamic component too when \(\gamma\ne1\).
- The log-squared-increment observation equation assumes the entire one-week variance is multiplied by a single contemporaneous factor. Differenced observation noise involves two dates, and the passing AR process carries earlier volatility.
- Flooring and clipping log increments alter the asserted exact centering and variance. Log-\(\chi^2\) observation noise is non-Gaussian.
- The SV filter recomputes absence floors from retained columns, whereas P4 receives the supplied floors.
- SV evaluates passing variance and absence using pre-transition ranks. P4 recomputes ranks after the lasting transition.

The current SV forecaster is an approximate two-stage filter. Its failures establish that this implementation is uncompetitive. They provide weaker evidence against dynamic volatility generally.

### Finding 5 — Dynamic volatility is suggestive, but the estimator is not unbiased

**Severity: major for the empirical headline.**

The lagged-rank change in [exp1b, lines 51–155](llm_fitting/runs/2026-12-19_helium_push/exp1b_sv_bias_fix.py#L51) is a useful diagnostic improvement. It reduces one source of contamination from changing rank-dependent noise.

The three-seed planted results remain revealing.

| World | True \(s_{\rm dyn}\) | Lag-4 estimate | True \(s_{\rm stat}\) | Estimated \(s_{\rm stat}\) |
|---|---:|---:|---:|---:|
| Static Gaussian | 0 | .115 | .60 | .401 |
| Discrete jumps | 0 | .100 | .60 | .402 |
| Pure SV | .75 | .723 | .55 | .516 |
| Static full coupling | 0 | **.166** | .70 | .662 |

The pure-SV recovery is encouraging. However, all three null mechanisms produce positive estimated dynamic volatility. The full-coupling null is substantially larger than the headline .10–.12 range.

The jump-only world's lag-2 estimate is **.708**, collapsing to .100 at lag 4. That sensitivity needs explicit investigation.

Additional concerns:

- The estimator uses instantaneous lagged rank for standardization, contrary to the program's normal permanent-rank discipline. Lagging removes direct contemporaneous conditioning but cannot eliminate selection through serially correlated transitory states.
- The first increment uses full-window permanent rank as a fallback. Band medians are pooled over the estimation period.
- The nonnegative variance fit searches 189 persistence values. Under a static null, persistence is unidentified and positive fitted amplitudes arise through optimization.
- The planted experiment uses only three seeds, 208 weeks, no absence, and a single synthetic panel configuration.
- The fitted \(R^2\) and percentage MSE reduction are algebraically the same statistic whenever the best static fit is the mean. They provide one piece of evidence.

#### Independent identification check

I refitted \(a+b\rho^k\) to the saved `cov4_lagged` series using the same 189-point grid. The reported lag-4 estimates reproduce to rounding.

For Instagram, the fitted \(\rho=.992\) hits the grid ceiling, implying an 86.3-week half-life from a 52-week panel. Its reported dynamic share is 92.2%.

Two inexpensive checks illustrate the weakness of this decomposition.

| IG fit to saved lag-4-and-higher covariances | \(R^2\) | Dynamic share |
|---|---:|---:|
| Reported optimum | .9860 | 92.2% |
| Fixed \(\rho=.98\) | .9826 | 45.8% |
| Simple linear trend in lag | .9850 | Undefined |

Leaving out one fitted lag at a time produces dynamic shares ranging from **31.3% to 94.4%**. This is a sensitivity calculation, not a confidence interval.

The covariance decline is convincing. Its decomposition into a static component and a stationary AR(1) volatility process is much less secure.

The report also mixes lag-2 and lag-4 goodness-of-fit numbers. The actual lag-4 \(R^2\) values are .8865 for GitHub Stars, .8738 for GitHub Activity, and .1348 for Stack Overflow. Stack Overflow's static estimate hits zero, its dynamic share hits 100%, and its persistence hits the upper bound. It is a weakly identified near-null result.

#### The kurtosis theorem

The equation in `sv_theory.py` lines 56–85 is correct for an idealized conditionally Gaussian lasting increment with independent static and dynamic volatility factors.

It provides a useful explanation for Thread A. Static coupling generates a limiting excess kurtosis of

\[
3\left(e^{\gamma^2s^2}-1\right),
\]

whereas a stationary finite-memory dynamic clock alone loses its excess kurtosis asymptotically. This gives static coupling a direct advantage for maintaining long-horizon tails.

The exact formula does not carry unchanged into the clipped, rank-dependent, drifting simulator with empirical innovations. The separate jump identity is for compound Poisson jumps, while the simulator uses Bernoulli weekly events. For Gaussian Bernoulli marks, the fourth cumulant contains the additional factor \(1-\lambda\).

The original `exp1_identifiability.json` also reports jump activation in 2/3 static Gaussian worlds, 2/3 actual jump worlds, and 3/3 static full-coupling worlds. That is strong motivation to revisit jump identification. Three seeds and an earlier fitting implementation cannot establish a general false-positive rate for the true restricted P4 estimator.

### Finding 6 — The N/E ordering reproduces, but the attribution is overstated

The separate `exp8_ne_unbiased.json` and the embedded copy agree exactly.

| Panel | N dynamic share | E dynamic share | N \(s_{\rm dyn}\) | E \(s_{\rm dyn}\) |
|---|---:|---:|---:|---:|
| FB | 16.1% | 44.1% | .493 | .587 |
| RC | 15.2% | 29.2% | .316 | .540 |
| RS | 12.9% | 25.3% | .335 | .373 |

The 3/3 ordering deserves follow-up. The interpretation requires restraint.

`exp8` lines 44–49 define the E residual as

\[
\log(1+A)-\log(1+N).
\]

This differs from \(\log(A/N)\), particularly at low volume. Both components are standardized using total-activity ranks. The exposure distributions, count noise, missingness and cross-component dependence are therefore important.

Moreover, `dyn_share` is the dynamic proportion of each component's own fitted log-variance spread. It is not a decomposition of total activity volatility into contributions from N and E.

The FB and RS differences in absolute dynamic amplitude are much smaller than their share differences suggest. A mirror-symmetry mechanism requires joint covariance accounting and matched nulls.

### Finding 7 — The external boundary claims are unsupported by the designated JSON

**Severity: critical. This is the clearest outright artifact failure.**

[exp6, lines 141–171](llm_fitting/runs/2026-12-19_helium_push/exp6_canonical_portfolio_and_boundary.py#L141) calls `mts_boundary_law.analyse()` but attempts to extract results using `diffs` or `by_k`. The actual returned keys recorded in [exp6_canonical_portfolio_boundary.json, lines 362–482](llm_fitting/runs/2026-12-19_helium_push/outputs/exp6_canonical_portfolio_boundary.json#L362) include `pooled` for five panels.

**Every saved boundary result has `pooled_med: null` and `by_k: {}`.** Stack Overflow additionally records `not_adjudicated` among the returned keys.

| Boundary claim | Standing in the specified artifact |
|---|---|
| GitHub Stars .457 | Unverified |
| GitHub Activity .611 | Unverified |
| Stack Overflow .672 | Unadjudicated in this run |
| FB, RS and RC comparison ratios | Unverified |

The reported ratios may originate from another calculation. They cannot be recovered from the designated output, and the extraction code as supplied does not produce them. I would withdraw all six boundary rows pending reconciliation.

There is a further calendar issue. GitHub's October outage weeks are deleted and remaining dates are assigned consecutive periods. Blocks spanning the outage compress four missing calendar weeks. This requires sensitivity checks alongside the acquisition-cap limitation acknowledged in the report.

#### The portfolio result is considerably stronger

I independently regressed logged item-count SD against logged geometric mean item counts using the seven saved strata.

| Panel | Recomputed \(\gamma_N\) | Reported 90% bootstrap interval | Item range |
|---|---:|---:|---:|
| FB | .1873 | [.0456, .3812] | 3.0× |
| RC | .0582 | [.0427, .0795] | 131.3× |
| RS | .0654 | [.0209, .1264] | 23.9× |
| Stack Overflow | .1474 | [.1197, .1874] | 126.1× |

Dropping each stratum in turn gives **.132–.175 for Stack Overflow** and **.048–.067 for RC**. The descriptive contrast is robust to this elementary leverage check.

However, the executive table incorrectly presents the four-year portfolio estimates as 26-week block results. The code uses **52-week blocks 1 and 2**. The 26-week blocks belong to the boundary calculation.

The RC and RS coefficients also differ from `MODEL_STATUS.md` §2z-dc §6, which records item exponents of .065 and .078. The new estimates may reflect legitimate cohort or cache differences, but exact canonical replication requires reconciling them.

Most importantly, Stack Overflow supplies question counts alone. It provides evidence about fluctuations in production volume. It cannot directly test the diversification of engagement per item, which is the central portfolio mechanism in §2z-dc. A \(1/\sqrt N\) benchmark for independent item-level engagement does not automatically apply to growth in the number of items produced.

**Placement recommendation:** retain the Stack Overflow contrast as a candidate comparative box on production-volume scaling after harmonization. Hold GitHub out of the evidentiary case until its outputs are repaired and independently checked.

---

## 4. Top three decisive next steps

### 1. Repair and validate the evaluation apparatus before fitting anything new

This is the highest-leverage investment.

- Reconstruct gate membership separately at every origin, with exact Instagram HM membership and consistent absence floors.
- Restore the frozen 20-replication, 2,000-bootstrap gate, including median-consistency coverage, all component errors and paired split results.
- Define endpoint eligibility independently of forecast draws. Score conditional-on-presence activity and absence separately. Verify fair finite-ensemble CRPS, rank treatment, directional misses, interval widths and PIT.
- Add a simple invariance test. Introducing an unrelated competing model must leave the incumbent's scores and cohort unchanged.
- Repair the external boundary extractor, preserve the complete canonical output, and fail explicitly on unadjudicated results. Verify actual calendar spacings.

Run these checks on existing DEVELOPMENT materials only. A substantial disappearance of the coupling advantage under corrected eligibility would sharply reduce my 40% estimate.

### 2. Identify the lasting-variance mechanism using matched planted worlds

Compare the existing P4 fit, normalized fixed half coupling and normalized fixed full coupling. Refit the robust core and jump budget under each restriction.

Use matched worlds containing static temperament alone, static full coupling, jump-only dynamics, dynamic SV alone, and coexistence of coupling and jumps. Include the observed panel lengths, count discreteness, rank dependence and absence mechanisms.

The key identifying measurement should be the relationship between **short-run temperament estimated in one period and subsequent long-horizon lasting variance**, within permanent-rank strata. Estimate the passing contribution independently and account for uncertainty in the temperament estimate.

Retain the existing jump rate and activation convention for comparison. Determine whether matching the correct coupled innovation law reduces the apparent need for jumps and improves recovery of planted jump variance.

For SV, require the lag-profile estimator to discriminate persistent volatility from rank migration, temporary shocks, entry, changing observation intensity and count noise. Test a static-only null of the same forecaster before introducing attenuation.

**Falsifier:** if the measurement cannot distinguish planted coupling from jump variance or dynamic volatility at the actual panel lengths, abandon mechanism claims and avoid fitting a free panel-specific exponent.

### 3. Run one locked, paired four-panel comparison

Freeze the candidate set before results arrive.

| Arm | Purpose |
|---|---|
| Current `P4_m3_9sc` | Incumbent |
| Refitted normalized \(\gamma=.5\) | Conservative coupling |
| Refitted normalized \(\gamma=1\) | Single-amplitude coupling |
| Matched restricted jump-free P4 | Identify the incremental value of jumps |

Use common random numbers, all five gate origins, 20 gate reps, 2,000 bootstrap draws and a prespecified larger paired seed budget for structural outcomes. Preserve seed-level and endpoint-level results. Include calendar-transfer structure, ladder slopes, head concentration, crossing composition, rank-1 and top-10 turnover, persistence, and tail ratios.

My proposed decision rule for this development exercise is:

- Require the forecast gain to survive corrected scoring and paired uncertainty.
- Require per-panel gate noninferiority, using the project's 0.05 convention provisionally until the owner sets a margin.
- Require satisfactory absolute and stratum-level calibration, including FB and IG undercoverage.
- Reject material deterioration of RS turnover, Reddit concentration, departure composition or ladder persistence.
- Prefer full coupling if the two refitted candidates are practically equivalent. Otherwise prefer half coupling only if its predictive benefit survives the variance normalization.

A failed comparison should close this branch for the current paper. Further optimization of \(\gamma\), jump activation or SV attenuation against the same 17 score cells would have diminishing evidentiary value.

## 5. Overall assessment

Helium has identified a worthwhile structural restriction. The strongest case combines the broad direction of the rank-forecast improvements, the long-horizon mixture mathematics, the possibility that the jump estimator is compensating for omitted static heterogeneity, and the conceptual economy of a shared amplitude.

The apparent certainty of the executive report is unwarranted. The forecast cohort selection, incomplete gate, unmatched SV comparator and missing boundary outputs materially change the evidentiary standing of the results. There is enough here to justify one carefully bounded research round. There is currently insufficient evidence to change the incumbent, a registered protocol, or the paper's binding claims.

**[PURSUE] I estimate \(P(\geq\texttt{P4\_m3\_9sc})=40\%\), comfortably above the owner's 10% continuation threshold. My first recommendation is to repair the evaluation cohort and gate, then compare variance-preserving, fully refitted half and full temperament coupling against the unchanged incumbent.**


---

## Peer Y

**Charge:** Assess whether the Helium push (`llm_fitting/runs/2026-12-19_helium_push/`, commit `6ab4ef2`) is worth pursuing and estimate the probability that this line of reasoning yields a refined model **as good or better than 9-scalar `P4_m3_9sc`** on macro structure, calibrated individual forecasts, and parsimony (continue if `>10%`).

---

## 1. Verdict & Calibrated Probabilities (`0–100%`)

- **Overall `P(refined model ≥ P4_m3_9sc on all 3 goals)` = `62%`** (well above the owner's `>10%` threshold → **PURSUE**, focused tightly on Thread A, with a single bug-fixed diagnostic on Thread B and data-hygiene fixes on Thread C).
- **Split by thread:**
  - **Thread A (`γ_L ∈ (0, 1]` lasting-volatility coupling in 9-scalar `P4`, 0 extra scalars): `60%` probability of matching or beating `P4_m3_9sc`.** Even after stripping out real implementation shortcuts in `exp7`/`exp8` (no parameter/drift refit and a Jensen variance leak at `γ_L = 0.5`), the empirical signal is unmistakable: `P4_m3_9sc` (`γ_L = 0`) exhibits a positive calm-minus-volatile coverage tilt in **17/17** panel×horizon cells (`+1.69` to `+6.95 pp`, mean `+4.03 pp`), proving that entity volatility temperament carries into lasting movement. A properly refit, variance-conserving `γ_L` upgrade (including testing whether `v_i^{γ_L/2}` scales jumps as well as the diffusive core) is the highest-leverage, lowest-complexity move available.
  - **Thread B (Dynamic Attention Clock / SV): `15%` probability as a model extension/replacement beating `P4_m3_9sc`; `~75%` value as an empirical stylized fact.** Crucially, `exp7` **did not run a fair test of SV** because of a severe bug in `SV_base` (`exp7_true_p4_vs_sv_t9.py:60-67`, detailed in §3). Even after fixing that bug, however, a full SV extension faces steep structural headwinds on the 3-goal trade-off: `+2` free scalars (`s_dyn, rho_h`), a second 2D Kalman filter, severe `(s_stat, s_dyn, rho_h)` ridge non-identifiability on 52–95w prefixes (pegging the `rho_h = 0.992` grid edge), and annual seasonality confounding. Its primary value is empirical (explaining residual long-horizon tail persistence) unless a heavily constrained 1-scalar SV surprisingly outperforms a clean `P4 + γ_L`.
  - **Thread C (External platforms — Stack Overflow `γ_N`, GitHub `R̃/c`): `0%` direct model gain (not a model change); `~65%` paper-value if cleaned up.** Stack Overflow's 52-week portfolio exponent (`γ_N = 0.147 [0.120, 0.187]`, tightening to `~0.11` after exact Poisson variance subtraction) is a strong comparative box result *if* its weekly intake-gate failure (`V(52)/V(1) = 1.30 < 2.0`, `med@K = 4/wk`) and multi-tag overlap are disclosed and its failed default boundary adjudication is dropped. GitHub's `mts_boundary_law` result (`0.457 / 0.611`) is currently **unusable as a canonical SI boundary claim** until re-fetched without `HAVING tot >= 5` and `LIMIT 8500` half-year truncation (which directly contaminate the outer ranks).

---

## 2. Three-Goal Scorecard Audit

### Goal 1 — Macro Structure
- **Where `P4_gL0.5` / `P4_gL1.0` win:** Head share (`hshr`) stays flat across all 4 panels (`FB 0.274→0.270/0.276`, `IG 0.396→0.395/0.395`, `RS 0.526→0.522/0.526`, `RC 0.654→0.657/0.662`); `FB t10` (`0.400→0.375→0.350`, emp `0.300`) and `FB r1` (`0.629→0.606→0.588`, emp `0.518`) move toward empirical; `52w Var/IQR²` moves monotonically in the right direction on every panel.
- **Hidden weaknesses & overstatement:**
  - **Head-tail gap closure is modest, not transformational:** Framing `RS 52w Var/IQR²` (`1.137→1.268`) as `+96%` excess tail weight hides that empirical `RS` is `1.767` — `γ_L = 1.0` closes only **21%** of the empirical excess-tail gap on `RS`, **12%** on `RC` (`1.192→1.258` vs `1.927`), **30%** on `FB` (`1.176→1.296` vs `1.574`), and **3%** on `IG 26w` (`1.380→1.388` vs `1.670`).
  - **Unverified head changes:** `RS r1` worsens at `γ_L = 1.0` (`0.152→0.190`, emp `0.057`), and **zero 20-seed IQR/CI bands** are saved or reported (violating the repo's head-band rule), so we cannot separate signal from seed noise on `t10` or `r1`.
  - **Un-refit drift & wrong `pr_ord`:** See §3 — `drift_g` was not re-refined for `γ_L > 0`, and simulated `Var/IQR²` was scored against initial `t=0` rank rather than simulated permanent rank.

### Goal 2 — Calibrated Individual Forecasts & `Gate v1`
- **Verified headline math (`exp7` 17-cell audit):** Table B checks out arithmetically:
  - `P4_gL0.5`: mean `ALL X-CRPS` `-0.273%` (wins `14/17`, worst `+0.07%` at `RC h=26`), `HEAD` `-0.255%` (`15/17`), `logR CRPS` **`-0.276%` (`16/17`)**, `mean cov90` `0.9037→0.8986`, mean tilt `+4.03→+2.58 pp` (`|mean|` `2.68`).
  - `P4_gL1.0`: mean `ALL X-CRPS` `-0.317%` (`14/17`, worst `+0.15%` at `FB h=1`), `HEAD` `-0.225%` (`14/17`, worst `+1.19%` at `FB h=1`), `logR CRPS` `-0.267%` (`16/17`), `mean cov90` `0.8953`, mean tilt `+1.45 pp` (`|mean|` `2.30`).
- **What the aggregate hides (per-panel decomposition):**
  - **>75% of the aggregate X-CRPS gain comes from `reddit_submissions_long` alone** (panel mean `-0.69%` at `γ_L=0.5`, `-0.91%` at `γ_L=1.0`), where `P4_m3_9sc` was over-covering (`93.4–94.6%`, `vol_low = 95.5–96.7%`) so narrowing calm intervals moved coverage toward `90%`.
  - On `reddit_comments_ext` (`-0.02%` / `-0.01%` mean X-CRPS) and `instagram_hm` (`-0.08%` / `-0.11%`), CRPS gains are tiny, though tilt improves cleanly everywhere (`IG h=13`: `+6.63→+4.97→+2.47`; `RC h=52`: `+1.69→+0.51→-0.17`).
  - **Calibration erosion & Facebook overshoot:** `cov90` falls monotonically with `γ_L` across panels because lognormal `v_i` has median `< 1`, pulling `vol_low` down faster than `vol_high` rises (`mean vol_low` `0.9239→0.9121→0.9042` vs `vol_high` `0.8836→0.8864→0.8896`). On `facebook_a h=26`, `P4_gL1.0` collapses `vol_low` coverage to **`0.8465`** (`all = 0.8699`), flipping tilt to **`-4.33 pp`** (worse in magnitude than `P4_m3_9sc`'s `+3.81 pp`), and degrades `FB Gate v1` by `+7.5%` (`0.0934→0.1004`). On `IG h=13`, `cov90` slips further below `90%` (`0.852→0.847`).
  - **`Gate v1` noise & `RC` regression:** `P4_gL0.5` improves mean Gate on `IG` (`0.3056→0.2919`), `RS` (`0.1813→0.1641`, wins `1/5→3/5`), and `RC` (`0.1530→0.1427`, `3/5`), and ties `FB` (`0.0934→0.0948`, `4/5`). `P4_gL1.0` loses a win on `RC` (`3/5→2/5`) and worsens `FB` (`0.1004`). Crucially, split SDs (`0.15` on IG, `0.07` on RC) dwarf the `-0.010` to `-0.017` mean changes and per-split paired errors were not saved.

### Goal 3 — Parameter & Conceptual Parsimony
- **Does `γ_L = 1.0` actually reduce conceptual complexity ("one multiplier instead of two")?** **NOT in the current code!** Look at `common_rankdiff.py:1498,1504,1731`: `v_i^{γ_L/2}` scales **only** diffusive lasting shocks `σ_L`, while **rare permanent jumps (`jump_c`, which carry 39–98% of lasting variance on these panels) remain completely unscaled by `v_i`!** So `P4_gL1.0` as tested still has two different lasting-volatility conventions.
  - That *also* explains why `P4_gL1.0` overshot on `FB` (where `p4_cJ` is small or `0.0`, e.g. `T0=42`) while remaining gentle on `RC`/`RS` (where unscaled jumps absorb a large share of lasting variance).
  - If `γ_L = 1.0` were applied uniformly to **all** innovations (or if a proper refit with `γ_L` inside `_model_increment_ratio` shrinks `jump_c` cleanly), a single universal outlet-tempo multiplier `v_i^{1/2}` genuinely **would** reduce conceptual complexity below `P4_m3_9sc`.
  - Conversely, fixing **`γ_L = 0.5`** is an **un-derived magic constant** (lasting SD `∝ v_i^{1/4}`), chosen post-hoc between `0.0` and `1.0`. The only clean theoretical rationale for `0 < γ_L < 1` is attenuation: when `v_hat` is estimated from 1-week `|dX_1|` and lasting vs. passing log-volatilities are imperfectly correlated (`r < 1`), the optimal linear projection `E[log v_L | log v_pass]` has slope `γ_L < 1`. That would either have to be derived from a declared moment (costing +1 scalar, which `common_rankdiff.py:1272` already supports via `fit_gamma_L=True`) or justified as a cross-platform structural constant only after a clean refit shows whether `γ_L = 0.5` is genuinely distinct from `γ_L = 1.0` once variance is conserved.

---

## 3. Adversarial Code & Statistical Audit (Verified Findings)

1. **Severe bug corrupting `M_SV_clock` in `exp7_true_p4_vs_sv_t9.py:60-67` (invalidates the SV rejection):**
   - Line 59 comments `# Re-estimate smooth sL0 on the variance scale...`, **but lines 60–67 never re-estimate anything.** They copy `a3` (`A3_s2var`, fitted with free `beta`, separate `b_obs != b_xi`, and `lam_exit > 0`) and blindly overwrite `p_sv_base.beta = 0.0`, `p_sv_base.b_obs = p_sv_base.b_xi = p4.b_xi`, `p_sv_base.lam_exit = 0.0` **without refitting `sigma_L0`, `a_xi`, `a_obs`, or recomputing/refining `drift_g`!**
   - Setting `beta = 0` on `a3` without refitting `sigma_L0` inflates head lasting volatility by `exp(+beta * (L_head - L_K))` while leaving `drift_g` calibrated to the old `beta`, `lam_exit`, and no-SV law — AND corrupts `var1_base` in `sv_theory.py:636,658`, biasing the SV Kalman filter's `mu_m + h_m` by rank. This directly explains `SV_gL05`'s blowups (`IG r1 = 0.853`, `IG Gate = 0.464`, `RS Gate = 0.247`, `RC hshr = 0.767`). Helium's conclusion that `M_SV_clock` fails `Gate v1` and `hshr` is therefore **not established** by `exp7`.
2. **Un-refit `P4_gL0.5`/`P4_gL1.0` + silent Jensen variance leak (`exp7:56-57`, `common_rankdiff.py:890,1419-1423`):**
   - `p4_05` and `p4_10` merely mutate `.gamma_L` on `p4` without refitting `_model_increment_ratio` (which hardcodes `gamma_L = 0` at `common_rankdiff.py:890`), `sigma_L0`, `jump_c`, or `drift_g`. Because `γ_L > 0` lowers the model's lasting `IQR/Var` ratio, a true refit will shift variance *out* of `jump_c` and *into* `sigma_L0`.
   - Worse, `CommonState` (`common_rankdiff.py:1419`) normalizes `E[v] = 1`, **not** `E[v^{γ_L}] = 1`. By Jensen's inequality, for `log v ~ N(-0.5 s^2, s^2)`, `E[v^{0.5}] = exp(-0.125 s^2) ≈ 0.90–0.94` for typical `s_vol ≈ 0.7–0.9`. Thus `P4_gL0.5` silently shrinks diffusive lasting variance by **6–10%** in both simulation and Kalman filtering (`qL`), confounding its `RS` CRPS and `cov90` gains.
3. **Missing `spec_b` on `facebook_a` (`exp7:53` vs `round3_frozen_gate.py:36`):**
   - Canonical `facebook_a` pins `sigma_obs(z)` via `spec_b=True`, whereas `exp7`/`exp8` call `pfh.fit_all_arms(X, R, K, floors=floors)` with `spec_b=None`. Internally consistent across arms, but not the exact canonical `facebook_a` `P4_m3_9sc`.
4. **Goal 1 simulated `pr_ord` mismatch & missing bands (`exp7:173`, `exp8:71`, `exp5:56-83`):**
   - Both scripts pass the *empirical* `pr_ord = 1..N` (i.e., simulated initial pre-burn rank, not simulated panel permanent rank) to `e5.g1_metrics(Xs, Rs, pr_ord, K, T)` → `compute_tail_and_within_diagnostics`. Over `13 + 212` weeks, entities drift across bands (and for `A3_s2var` with `lam_exit > 0`, reborn slots retain `pr_ord <= K`!).
   - Goal 1 uses custom single-spacing `e2.compute_boundary_crossing_ratio` rather than canonical `mts_boundary_law.analyse()`, and discards all 20-seed spreads (no IQR/CI bands).
5. **Gate v1 missing paired split & moment breakdowns (`exp7:322-383`, `exp8:79-109`):**
   - Saves only mean/sd across 5 splits; omits per-split errors, paired `P4_gL` vs `P4_m3_9sc` split wins, per-moment error vectors (`dRank1/4/13, RACF1, coll1/5/20`), bootstrap CI coverage, and Wasserstein `w1`.
6. **Unbiased SV audit (`exp1b_sv_bias_fix.py`, `exp1b_sv_bias_fix.json`, `exp8_ne_unbiased.json`) — four overclaims:**
   - **Omitted `W4` null:** Report claims `2.7–7×` the planted null (`0.10–0.12`, from `W1/W2` with `γ_L=0`), silently omitting `W4_static_gL1` where `new_lagged_rank_lag4` still reads **`s_dyn = 0.1657`, `hl = 30.3w`**. Against `W4`, `github_stars/activity` (`0.308/0.313`) are only `1.86–1.89×` and `RC` (`0.377`) is `2.28×`.
   - **Severe ridge non-identifiability:** `rho_h` hits the exact grid ceiling (`0.992`, `hl = 86.3w`) on full `instagram_hm` (`T = 52w`), `RC T0=95`, and `RC reach_E`. Across adjacent `exp7` training prefixes, `dyn_share` swings wildly: `IG` `87% → 24% → 19% → 23% → 28% → 92%`; `FB` `92% → 46% → 48% → 91% → 65% → 37%`.
   - **52-week annual seasonality confounding:** `cov4_lagged` visibly jumps *upward* at lag 52 on `RC` (`0.573→0.595`), `RS` (`0.550→0.563`), `GH Activity` (`0.319→0.343`), and `SO` (`0.004→0.015`). An AR(1) SV fit absorbs entity-specific annual seasonal cycles into slow `rho_h ≈ 0.98–0.99`.
   - **`N` vs `E` "mirror symmetry" denominator illusion (`exp8:47-49`):** Raw `s_dyn` is nearly equal between `N` and `E` on `FB` (`0.493` vs `0.587`) and `RS` (`0.335` vs `0.373`); `dyn_share` looks 2–3× lower for `N` (`13–16%` vs `25–44%`) mostly because `N` has a much larger static spread `s_stat` (`1.126` / `0.870`) in the denominator. Also, `exp8:49` standardizes both `N` and `E` using total-activity rank `R` rather than `N`-rank or `E`-rank.
7. **External platforms (`exp6_canonical_portfolio_and_boundary.py`, `fetch_external_data.py`):**
   - `exp6_canonical_portfolio_and_boundary.py:153-166` looks up nonexistent keys (`"diffs"` / `"by_k"` instead of `"pooled"`), writing `null`/`{}` to `exp6_canonical_portfolio_boundary.json`, where `stackoverflow_items` returned `"not_adjudicated"` at default `pres=0.9`! Table D's boundary numbers come from a separate unscripted dump (`exp6_canonical_boundary_pooled.json`) run with relaxed `pres=0.5`.
   - `stackoverflow_items` **fails Helium's own pre-registered intake gate** (`PROTOCOL_EXTERNAL_PLATFORMS.md` §2.2: `V(52)/V(1) = 1.30 < 2.0`, `raw_med_at_K = 4.0`). Its 52-week portfolio test (`N = 322..40,580/yr`) *does* survive Poisson subtraction (`γ_N` tightens from `0.147` to `~0.11`), though multi-tag overlap (one question increments up to 5 tags) must be noted.
   - `fetch_external_data.py:166-170` fetches GitHub with `HAVING tot >= 5` and `ORDER BY sum(tot) DESC LIMIT 8500` per half-year (even for `github_stars`!), inducing truncation/censoring near `K = 2,000–3,500` that contributes to negative `sigma2` (`-0.00269` at `k=55`) and negative `R_lasting` (`-0.00041` at `k=3500`) in `github_activity_clean`.

---

## 4. Top 3 Decisive Next Steps (Smallest / Highest-Leverage First)

1. **Clean, properly refit `P4 + γ_L` ablation on all 4 canonical panels (with `spec_b=True` on `facebook_a`):**
   - Enforce exact `E[v^{γ_L}] = 1` in `CommonState` and `filter_endpoints`; pass `γ_L` into `_model_increment_ratio` so `sigma_L0` and `jump_c` re-balance cleanly; re-run `_refine_drift_smooth` for each `γ_L`.
   - Test a 2×3 factorial at **0 extra scalars**: `γ_L ∈ {0.0, 0.5, 1.0}` × `{jumps unscaled, jumps scaled by v_i^{γ_L/2}}`, plus `fit_gamma_L=True` (+1 scalar diagnostic, checking whether `s_long / s_vol` lands near `0.5` or varies across platforms).
   - Log **full paired split-by-split `Gate v1`** (per-split wins vs `P4_m3_9sc`, per-moment errors, CI coverage, `w1`), **20-seed Goal 1 with IQR/5–95% bands** using simulated permanent rank `pr_ord`, and 17-cell Goal 2 (`X-CRPS`, `logR CRPS`, `cov90`, tilt).
   - **Falsification / adoption rule:** Promote `P4 + γ_L` (preferring `γ_L = 1.0` single-multiplier if a clean refit fixes `FB` tilt/Gate, otherwise `γ_L = 0.5` only if justified against `fit_gamma_L`) iff it beats or ties `P4_m3_9sc` on paired `Gate v1` across `≥3/4` panels with no `FB` regression, reduces `|tilt|` without dragging `FB`/`IG` `cov90` below `0.87`, and preserves Goal 1 within 20-seed bands.
2. **One clean bug-fixed diagnostic on Thread B (constrained 1-scalar SV + seasonality check):**
   - Fix `SV_base` by building it via `parsimony_fit_helper`'s constrained WLS refit + `_refine_drift_smooth` (for `beta=0`, `shared_slope`, `lam_exit=0`, `c_J=0`) on the mean-square variogram, and fix `rho_h` cross-platform (e.g. `hl = 26w`, eliminating the `rho_h = 0.992` ridge and leaving only 1 extra scalar `s_dyn`, OR `0` net extra scalars if replacing `jump_c`).
   - Run alongside Step 1. If even a properly refit, ridge-free 1-scalar SV still fails `Gate v1` or fails to clearly beat `P4 + γ_L` on Goal 2 + `52w Var/IQR²`, **close SV as a model candidate permanently** and keep it purely as an empirical stylized fact (after adding a lag-52 seasonality control and `N`-rank / `E`-rank standardization check).
3. **Lock down External Platforms (Thread C) cleanly before any paper inclusion:**
   - For **Stack Overflow (`stackoverflow_items`)**: keep **only** the canonical `§2z-dc` 52-week portfolio test (adding the exact Poisson-variance-subtracted `γ_N ≈ 0.11` check and disclosing `med@K = 4/wk`, `V(52)/V(1) = 1.30`, and multi-tag overlap); drop the relaxed-`pres` boundary claim from main/headline tables.
   - For **GitHub**: either re-fetch without `HAVING tot >= 5` and with `LIMIT` large enough to certify `1.42 K` (and sorted by `stars` for `github_stars`) before citing canonical `mts_boundary_law` ratios, or drop GitHub from canonical boundary claims altogether.

---

## 5. Summary Line

**[PURSUE] `P(≥ P4_m3_9sc) = 62%`:** Run a clean, variance-conserving, fully refit `γ_L` ablation on `P4_m3_9sc` (fixing the Jensen variance leak, un-refit `sigma_L0`/`jump_c`/`drift_g`, and missing `facebook_a` `spec_b`, and testing uniform `v_i` scaling on jumps) alongside a single bug-fixed, fixed-`rho_h` diagnostic of `M_SV_clock`, and do not cite GitHub's boundary ratios or `exp7`'s SV rejection until those two code/fetch bugs are corrected.


---

## Peer Z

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
