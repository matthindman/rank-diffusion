## 1. Steelman & Challenges

- **Peer X:** The strongest objection is “adding or removing a competing model can change P4's reported score.” I verified `exp7:254–258` and independently reproduced the 51-cell absolute coverage errors of **2.496 → 2.479 → 2.572 pp**. I concede that signed tilt deserves substantially less evidentiary weight. X's concern about the underlying cache is also confirmed. `build_t9_cache.py:110–123` selects full-period 4K membership before prefix estimation on all three T9 panels. Even Goal 2 therefore has potential lookahead. Additionally, `exp2:437` uses \(M^2\) in CRPS where the fair ensemble correction requires \(M(M-1)\).
- **Peer Y:** The distinction between scaling diffusion and scaling jumps is essential. However, positive tilt in 17/17 cells falls short of “proving that entity volatility temperament carries into lasting movement.” Passing-noise misspecification and forecast-dependent selection remain alternatives. Likewise, the SV template bug invalidates attribution of its failure to SV, without establishing that the bug caused the observed failures. Addressing these ambiguities does not require the proposed factorial plus a simultaneous SV trial.
- **Peer Z:** The historical contradiction is important. MODEL_STATUS §2z-dx records worse CRPS at every horizon with estimated coupling. However, the original and v2 benchmark JSONs also differ in volatility profiles, and §2z-dy documents evaluator defects. More decisively, **the current `fit_gamma_L` mechanically returns zero at every exp7 Facebook and Instagram forecast origin**. The block construction and six-observations-per-half requirement (`common_rankdiff.py:284–293,1272–1283`) make estimation infeasible there. Z's proposed near-zero stopping rule would mistake unavailable identification for evidence against coupling. I accept Z's count-noise and Stack Overflow objections.

## 2. Updated Probabilities

| Thread | Updated probability | Event |
|---|---:|---|
| A | **30%** | Competitive static-coupling refinement |
| B model | **6%** | SV earns its additional complexity |
| B empirical | **65%** | Residual volatility persistence survives controls |
| C | **0% model / 50% comparative** | Defensible production-volume contrast |
| Overall \(P(\geq\texttt{P4_m3_9sc})\) | **32%** | Meaningful improvement with practical equivalence elsewhere |

My assessment falls from **40% on the headline evidence to 32%** after cross-examination. The reproduced 16/17 log-rank CRPS wins and theoretical long-horizon mixture effect preserve substantial upside. The roughly 0.3% forecast gains, common selection defect, negligible absolute calibration improvement and earlier negative evidence reduce confidence. These are dependent, judgmental development probabilities.

## 3. Consensus Design & Decision Rules

**1. Repair scoring first.** Rebuild absence-penalized membership and floors from unrestricted training prefixes, including exact Instagram membership and Facebook's Spec-B lower bound. Restore §2z-dy's truth-defined cohort, conditional-on-presence activity scores, censored log-rank scores, separate absence Brier, fair CRPS and 39-member intervals. Require identical incumbent scores after adding an unrelated competitor and identical training membership after perturbing future observations. Stop if either fails.

**2. Identify coupling before spending another gate evaluation.** Within permanent-rank strata, measure whether independently estimated early temperament predicts subsequent lasting variance after subtracting passing and observation contributions. Validate against matched static-null, coupling-only, jump-only, SV-only and coupling-plus-jump plants at actual panel lengths. Record `fit_gamma_L` diagnostically, flagging insufficient windows as unidentified. Stop mechanism development if recovery cannot distinguish coupling from the alternatives or the empirical relationship is indistinguishable from the matched null.

**3. Lock one paired comparison.**

| Arm | Restriction |
|---|---|
| P4 | Unchanged incumbent |
| A½ | \(\gamma_L=.5\), diffusion only |
| A1 | \(\gamma_L=1\), diffusion only |
| A1J | \(\gamma_L=1\), diffusion and jump amplitudes |

Use \(w_\gamma=v^\gamma/E[v^\gamma]\) under the actual clipped distribution. Scale applicable SDs by \(\sqrt{w_\gamma}\), jump variance by \(w_\gamma\), and leave jump frequency fixed. Propagate through robust IQR estimation, volatility posterior, Kalman variance and simulation. Fully refit constrained profiles, volatility spread, post-floor jump budget and drift. Fixed restrictions retain nine fitted scalars under P4 accounting. A½ carries specification-search cost. Estimated coupling adds one scalar and remains diagnostic.

Use 20 paired structural seeds with simulated permanent ranks and bands, five origins, 20 gate replications, 2,000 bootstrap draws and paired entity/week-block uncertainty. Obtain approval and log every gate evaluation.

**Proposed development decision:** Require a paired 90% upper confidence bound below zero for aggregate relative log-rank CRPS change, nonworsening aggregate X-CRPS and 51-cell absolute calibration error, and no material Facebook/Instagram undercoverage or structural regression in head concentration, turnover, VR13 and departures. Require per-panel gate noninferiority using the provisional 0.05 convention. Prefer A1J on demonstrated equivalence. If none qualifies, retain P4 and close the branch without retuning.

**4. Park B and C.** Reopen SV only after A, conditional on recovery against seasonal and persistent-count nulls. \(E=\log(1+A)-\log(1+N)\) can inherit approximately \(1/N\) sampling variance mechanically.

Stack Overflow remains exploratory N-only evidence. Its 52-week exponent is .147 [.120, .187], with flat bottom three strata. I obtain .135 using approximate \(2/\bar N\) subtraction from saved strata. The claimed .11 needs reproducible entity-level verification. Weekly intake failed and default boundary analysis was unadjudicated. Withhold GitHub ratios until `pooled` extraction, calendar gaps, `HAVING tot>=5`, half-year `LIMIT 8500` and rank certification are resolved.

## 4. Final Line:

**[PURSUE] \(P(\geq\texttt{P4_m3_9sc})=32\%\). #1 next step — repair and validate forecast eligibility and prefix membership. Sharp dissent — park SV entirely and reject automatic adoption of the existing `fit_gamma_L` estimator.**