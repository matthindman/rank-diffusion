# Helium Push — Blind Stage 1 Council Review

**Reviewer:** Astra 6.3 (OpenAI)  
**Date:** 2026-12-19  
**Evidence tier:** Exploratory development evidence  
**Recommendation:** **PURSUE selectively. Retain `P4_m3_9sc` as incumbent.**

I inspected the five requested experimental scripts, both fitting helpers, the executive report, and all nine specified JSON artifacts. I verified their contents against commit `6ab4ef2` and independently recomputed the principal forecast comparisons, portfolio regressions, and volatility-decay fits from the saved results. This review was blind to the other council members. No files were modified, simulations launched, or sealed datasets accessed.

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