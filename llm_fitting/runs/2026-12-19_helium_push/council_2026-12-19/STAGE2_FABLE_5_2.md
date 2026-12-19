# Stage 2 cross-examination

Spot-checks were read-only; nothing was run or modified, and no sealed path was touched.

## 1. Steelman & Challenges

**Peer X.** Strongest contribution: "An entity is scored only when… every one of 39 draws from every one of six models is finite." I confirmed this at `exp7:256-258`. It makes every Goal 2 number forecast-dependent, including the 17/17 tilt.
- The 51-cell result (2.496 → 2.479 → 2.572 pp) is the right corrective to tilt as a headline. I did not recompute it.
- Challenge: three steps with five planted worlds is too much scope. Rescoring on a forecast-independent cohort is nearly free and should come before anything else.
- Challenge: X's Jensen point applies only to γ=0.5, which should not be a candidate at all.

**Peer Y.** Strongest contribution: "rare permanent jumps… remain completely unscaled by `v_i`". I confirmed this at `common_rankdiff.py:1731`, where `qL` adds unscaled jump variance. This is the decisive design point, and so is the missing `spec_b` on Facebook (confirmed: `round3_frozen_gate.py:36` uses it, `exp7` does not).
- Challenge: "the empirical signal is unmistakable… proving" rests on 17/17 tilt computed on the survival-conditioned cohort, with no paired uncertainty.
- Challenge: 60% is not consistent with Y's own findings (un-refit arms, variance leak, Facebook overshoot, gate changes inside split SD).
- Challenge: the 2×3 factorial plus `fit_gamma_L` is seven arms, and it keeps γ=0.5, which Y calls "an un-derived magic constant".

**Peer Z.** Strongest contribution: the record contradiction. I confirmed MODEL_STATUS line 14354: "`fit_gamma_L=True` worsened CRPS at every horizon". I also confirmed `n_free_scalars()` adds one scalar when `gamma_L > 0` (line 112), and that `P4_m3_9sc` does not appear in MODEL_STATUS.
- Challenge: the Stage 2 ablation predates the jump channel and the restricted P4, and used an estimated γ. It lowers the prior but does not settle the fixed γ=1 question.
- Challenge: "panels want different γ" is read from un-refit plug-ins, so it is not yet evidence.

## 2. Updated Probabilities

| Item | Probability |
|---|---:|
| Thread A (refit γ_L variant ≥ P4 on development data) | **35%** |
| Thread B as a model | **5%** |
| Thread B empirical ("volatility is persistent" survives controls) | **65%**; static/dynamic split and N/E mirror about 20% |
| Thread C (model gain) | **0%**; Stack Overflow box about 55%, GitHub boundary about 15% |
| **Overall P(≥ `P4_m3_9sc`)** | **37%** |

What moved me:
- **Down:** survival conditioning, the near-zero 51-cell net calibration change, the Stage 2 record, and that fixed γ=0.5 is score-selected (barred by "nothing is tuned to a score").
- **Up:** the unscaled jump channel is a plausible reason γ=1 overshot on Facebook, and it is testable at zero added scalars.
- 62% is not defensible. Still, 37% is far above the 10% rule.

## 3. Consensus Design & Decision Rules

**Step 0: rescore, no new fits.** Define endpoint eligibility from realized data only, and score presence and conditional activity separately. Rescore the existing P4, γ=0.5 and γ=1 forecasts. Add the invariance test: dropping a competitor must not change P4's cohort or score.
- **Stop:** if the mean log-rank CRPS gain or the dose-response in tilt vanishes, close Thread A.

**Step 1: declared-moment measurement.** Report γ̂ = s_long/s_vol per panel and origin, with intervals.
- **Stop:** if γ̂ is near 0 on at least 3 of 4 panels, close Thread A.

**Step 2: one locked paired run, four arms.** All fully refit (σ_L0, c_J, drift, with γ inside `_model_increment_ratio`), `spec_b=True` on Facebook, and E[v^γ]=1 under the clipped distribution.

| Arm | Scalars | Role |
|---|---:|---|
| P4 (γ=0) | 9 | Incumbent |
| γ=1, diffusive only | 9 | Current design, refit |
| γ=1, diffusive and jumps | 9 | True single multiplier |
| γ̂ from `fit_gamma_L` | 10 | Diagnostic only |

- γ=0.5 is dropped as a candidate.
- Save per-split and per-seed outputs: five origins, 20 reps, 2,000 bootstraps, and 20-seed bands using simulated permanent rank.

**Pass rule (all required):**
- Paired gate non-inferior on 4/4 panels (provisional 0.05 margin; the margin is the owner's call).
- Paired CRPS gain above 1 SE on at least one panel besides Reddit submissions.
- 51-cell absolute coverage error no worse than P4.
- Facebook h=26 overall coverage at least 0.88.
- Reddit submissions rank-1 turnover and Reddit head share inside P4's seed bands.

If both γ=1 arms fail, close the branch for this paper with no further γ search. Adoption stays owner-gated, and every gate evaluation goes into GATE_LEDGER (the roughly 25 from this push are not there, per Z; I did not check the ledger).

**Thread B: park.** A fair arm is not one bug fix. I confirmed `exp7:60-67` refits nothing, and X lists five further filter inconsistencies.
- Reopen only if Step 2 passes and the 52-week tail gap stays more than 50% open.
- Cite neither the `exp7` SV rejection nor "unbiased".
- If the paper wants the stylized fact, add the γ=1 planted null (0.166) and a lag-52 control first.

**Thread C.**
- **Stack Overflow:** exploratory comparative-box candidate only. It is N-only (production volume, not the portfolio mechanism). Report 0.147 alongside the Poisson-subtracted value of about 0.11, with the flat bottom three strata, the failed intake gate and multi-tag overlap disclosed. The boundary is not adjudicated.
- **GitHub:** withdraw all boundary ratios. `HAVING tot >= 5` and `LIMIT 8500` are confirmed at `fetch_external_data.py:166-170`, and X and Z both report the committed boundary JSON as null. Refetch or drop.
- Neither goes in the paper until the producing code is committed and the datasets are entered in EXPOSURE_LEDGER.

## 4. Final Line

**[PURSUE — Thread A only] P(≥ `P4_m3_9sc`) = 37%.** The #1 next step is to rescore the existing forecasts on a forecast-independent cohort, then run the four-arm refit with jump scaling as the key contrast.

**Sharp dissent:**
- Against 62%, and against any SV arm this round.
- Against keeping γ=0.5 in any form.
- If the declared-moment γ̂ varies by platform, the honest model has 10 scalars, and "at least as good on parsimony" then fails unless γ=1 wins outright.
