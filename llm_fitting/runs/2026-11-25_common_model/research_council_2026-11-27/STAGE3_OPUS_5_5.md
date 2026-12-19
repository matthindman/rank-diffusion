# Research Council, Stage 3: Member B's final position

I worked read-only. I opened no data and changed no repository files; the only file I wrote was my own scratch plan. Before writing I checked one of Peer A's claims in the code. `_model_increment_ratio` always draws Laplace jump marks (`common_rankdiff.py:866–869`). Yet the meta-S2 fit sets `jump_dist="gaussian"` (`:1084`) and still passes its jumps into that function (`:1113`, `:1120–1123`, `:1141–1144`). So the robust-core fit and the simulator use different jump-size laws. The bug is real. How much it matters has not been measured.

I accept four of Peer A's points:
- **The Gaussian correction.** Var|J| is σ_J²(1−2/π), not σ_J².
- **The riser correction.** Large risers have *positive* follow-up means on both Reddit panels: Comments (−0.216, +0.049) and Submissions (−0.265, +0.033). Only fallers keep declining.
- **The filter prior.** Peer A's most-recent-jump prior, π_k = λ(1−λ)^{13−k}, should replace my single change-point. The chance of two or more jumps in 13 weeks is 0.027, and it is higher on the paths an event catalogue selects.
- **The size of the memory effect.** Peer A's analytic m21 is −0.021 at α = −0.5 and −0.045 at α = −1. I take this as their calculation, not mine. It makes my own Stage 2 kill threshold for H1 (|m21| ≥ 0.05 at a_e = −0.5) very likely to fail. I go into this result expecting the shock-memory law to fail.

---

## Section 1: Screens to run first (DEVELOPMENT data only, in priority order)

**Screen 1. Noise floor of the development Gate (archived JSONs only, no new data contact)**
- *Question:* can five development origins rank an effect of 0.01 at all?
- *Method:* compute the per-origin paired Gate differences from the archived R6 and R9 JSONs, and take SE = SD/√5 per panel. Then replay both stopping rules (one evaluation versus two rounds) on block resamples that are centred so the true gain is zero, and count how often each rule promotes a candidate that is actually null.
- *Go:* SE ≤ 0.005 on every panel, and the null-promotion rate is ≤ 10% under the one-evaluation rule.
- *No-Go:* SE > 0.01 on any panel. Development data then cannot promote anything, and we go straight to the freeze (Section 2, step F).

**Screen 2. Jump-mark law in the estimator (opt-in flag; defaults stay bit-identical)**
- *Question:* does the Laplace/Gaussian mismatch in `_model_increment_ratio` move the Round 6 S2 estimates?
- *Guardrails:*
  - Use the mark law the simulator actually uses.
  - Plant a world with zero core diffusion, and a world with diffusion and jumps together, both at the real panel lengths.
  - Do not count positive fitted bands as success, because the exponential form forces bands positive. Instagram already shows 6 of 7 robust bands at zero.
- *Go (the bug is immaterial):* |Δ log σ_L0| < 0.1 and |Δβ| < 0.05 on at least 2 of FB, Comments and Submissions, plus:
  - the planted zero core has a 90% band that covers 0;
  - in the planted coexistence world, both σ_L² and λσ_J² come back within 20%.
  - Outcome: record an erratum and use no evaluation slot.
- *No-Go:* the estimator fix becomes mandatory (Section 2, step E).

**Screen 3. N/E attribution plus a test of whether item counts add forecast information (one script)**
- *Questions:*
  - How much of Reddit's faller–riser gap D comes from item count (N) versus per-item reach (E)?
  - Does residual ΔN predict retention once the total change in X is known?
- *Guardrails:*
  - N = log(1+C) and E = X − N.
  - Same observations, windows and centring for both channels; deciles on total X; total-series denominators; no clipping or standardising by channel. D_N + D_E = D must hold to 1e−10.
  - Report signed covariance contributions in native units, not a share of σ_d. The square root in σ_d is truncated, so shares of it do not add.
  - Move the forecast origin past the last observation used to pick the extreme.
  - Shuffle residual count histories among comparable entities within the same calendar block.
  - Fit the slope in h of Var(Δ_h û) for h ∈ {1, 4, 13, 26}.
- *Go:* the lower 90% bound of D_N − 0.6D is ≥ 0 on both Reddit panels, *and* the partial association beats the shuffle's 95% quantile on both, *and* τ is flat: the slope CI covers 0 and Var₂₆/Var₁ ≤ 1.25.
- *No-Go on the forecast part:* report N/E as an exact descriptive split only.

**Screen 4. Fixed-α shock-memory screen (3 paired seeds, Comments)**
- *Question:* can the sign-even memory arm reach the observed m21 and D?
- *Guardrails:*
  - Paired innovations, the actual missingness masks and the Gold scoring windows.
  - Shared-mark covariance −α²σ_J²(1−2/π).
  - Ranking, exits and drift refinement all use L + M. Changing `step_lasting` alone leaves the sort unchanged.
  - Run H1's telescoping form alongside the SML form on the same draws.
  - Do not look at the decile curve, m12 or leverage at this stage; they stay reserved as later checks.
- *Go:* at α = −1, m21 ≤ −0.05 *and* D ≥ 0.066. A marginal pass earns nothing. A pass also needs planted sign recovery ≥ 90% with false positives ≤ 10% at T = 213.

**Screen 5. Most-recent-jump filter, 2×2 design on identical prefixes**
- *Design:* history of 1 week versus 13 weeks, crossed with Gaussian versus empirical-burst likelihood.
- *Guardrails:*
  - Treat missing observation slots as prediction-only steps.
  - Score log predictive density over T0+1…T0+4, starting after the last observation used for classification, across blocked origins, ordinary weeks included.
  - Check moment-merging against explicit enumeration of histories on a planted subset: maximum weight error ≤ 0.01.
- *Go:* ≥ 0.002 nats per observed entity-week over S2, equal-panel weighted, on at least 2 panels, with a positive paired lower bound, coverage within ±0.01, and a calibration slope on planted jumps and bursts in [0.8, 1.2].

---

## Section 2: Decision tree and stop rule

- **A.** Screen 1 fails → go to **F**.
- **B.** Run Screen 2.
- **C.** Run Screens 3–5. All are zero-scalar or fixed-α checks, so none spends the evaluation slot.
- **D. The single model slot.** Exactly one candidate, declared before it is scored:
  - **D1.** Screen 4 passes → **H1 SSML**, with H2 as its filter if Screen 5 passes. The filter runs after the fit on the same fitted parameters, so its ablation comes from the same run and does not count as a second evaluation. Ablations are fixed in advance: a_e only, a_o only, both; b_J free versus tied to b_ξ.
  - **D2.** Screen 4 fails and Screen 5 passes → the **filter alone** on R6 S2. It adds zero scalars.
  - **D3.** Screens 4 and 5 fail and Screen 3 passes completely → the **volume observation equation on S2**. Its declared target is that the Submissions share-shift correlation moves from −0.44 *toward 0*, not that it turns positive (see Section 4).
  - **D4.** Nothing passes → **F**.
- **E. The one allowed exception.** If Screen 2 fails, a single extra Gate + Gold run of *R6 S2 with the corrected estimator* happens before D. It fixes an inconsistency and adds no mechanism. It still changes a frozen stack, so the owner must approve it. Everything in D is then fitted on the corrected estimator.
- **F. Freeze.**
  - Triggers: D4, Screen 1 fails, or the single evaluation fails acceptance. There is no second candidate after any of these.
  - Round 6 is frozen: S2 primary, S3 the named rival, S2-var the ablation.
  - Next step is drafting the pre-registration for Reddit 2023–24, YouTube and Wikipedia. Those datasets stay sealed until the owner opens them in conversation.

**Acceptance criteria for promotion over Round 6** (all required; every evaluation logged in GATE_LEDGER; adoption is the owner's decision):
1. Each panel's Gate gets worse by at most 0.01, judged on the paired 90% upper bound, over 5 origins.
2. The pre-declared endpoint target improves, with a paired 90% interval that excludes 0.
3. Short (h ≤ 4) and long (h = 52) level and rank checks stay inside their bands. A cell count such as 9 of 17 is not enough.
4. The reserved Gold statistics (m12, leverage, decile curve) are inside the empirical bands, or no worse than R6. This uses 20 structure seeds.
5. Every pre-registered ablation that zeroes a new parameter scores worse.
6. At most 3 new scalars, each from a declared moment.

---

## Section 3: Answer to the owner on "+2–3 parameters"

The flagship should be **(a)**: Round 6 S2, with S3 as the comparator, plus zero-scalar substantive results. Those are the exact N/E attribution of where Reddit's persistence sits, and a jump catalogue with retention by sign once the filter qualifies.

**(c) is weakest before any screen is run.** On an S2 state the forecast is pure reversion, −(1 − φ^h)ξ̂. A volume channel can only move an observed gain between lasting and passing components, so it cannot predict continued gains. It costs 3 scalars, and its loading contrast is weakly identified on FB, where item counts span only about 3×.

**(b) is coherent and parsimony-neutral against S3.** It has 15 scalars and removes the S2/S3 fork. But Peer A's arithmetic puts its sign-even arm at m21 ≈ −0.045 even at α = −1, an extreme value, against an observed −0.103 on Comments. Three extra parameters belong in a PNAS paper only if they turn a failed held-out prediction into a passed one. A larger in-sample fit does not justify them.

**Screen 4 decides between (a) and (b).** If α = −1 reaches m21 ≤ −0.05 and D ≥ 0.066 on Comments, (b) becomes the flagship. Otherwise (a) is the paper, and (b) is reported as a tested, bounded rival.

---

## Section 4: Remaining disagreements with Peer A

- **Can volume deliver a positive share-shift correlation?**
  - Me: not on an S2 state; it needs a momentum state.
  - Peer A: unequal loadings carry incremental state information.
  - *Settled by:* a matched S2 simulation with a planted loading contrast δ ≠ 0. If the 52-week correlation never crosses 0, I am right.
- **Where α is identified.**
  - Peer A: from a declared short-lag training moment, keeping both m21 and D for prediction.
  - Me: on my arithmetic about 97% of the top weekly decile is observation bursts. FB's m12 = +0.098 shows those bursts are asymmetric, so a short-lag moment would load burst asymmetry onto α. I would use window m21 and drop it from the scorecard.
  - *Settled by:* planted recovery of a_e from Peer A's moment at T = 213 with FB-like asymmetric bursts. If bias > 50% or sign recovery < 90%, my route wins.
- **Does the joint estimator (P2) have to come before any jump-memory arm?**
  - Me: yes, because subtracting components one at a time misallocates c_J.
  - Peer A: it is an independent third priority.
  - I concede that refitting `d61` by level-SSE is only a sensitivity check and cannot test identification.
  - *Settled by:* the sequential estimator on a planted H1 world (a_e = −0.4). If ĉ_J is biased by more than 20%, P2 is required.
- **Where symmetry is anchored.**
  - Peer A: regressions on already-selected extremes barely distinguish anchoring at impact from anchoring in the eventual displacement.
  - Me: the telescoping form is still preferred, because the long-run move is exactly J and c_J stays clean.
  - *Settled by:* the long-lag variance slope (the (1 + α²) inflation) together with catalogue retention at 13 and 26 weeks.
- **Does moment-merging lose evidence?**
  - Me: it may discard the 13-week evidence that separates a jump from a passing swing, which is J(1 − φ^k).
  - Peer A: the approximation can be measured.
  - *Settled by:* the enumeration check in Screen 5 (maximum weight error ≤ 0.01).
- **Budget.** We now agree on one mechanism slot. The remaining question is the estimator exception (step E): I keep it, and the Laplace bug is a concrete case for it. Peer A's position on it is not settled. *Settled by:* Screen 2.
