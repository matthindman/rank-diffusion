# Research Council — Stage 2 Cross-Examination (Member B)

I worked read-only. My sources were `ANON_PEER_A.md`, `ANON_PEER_B.md`, the synthesis briefing §§1–3 (including the parameter atlas in §2.4), `common_rankdiff.py:1485–1553` (the `step_lasting` and `step` functions) and `common_rankdiff.py:1723` (the filter's lasting process variance `qL`). I opened no data. Calculations of my own are marked **[own arithmetic]**.

Where I use Reddit Comments values, they come from the atlas:
- passing variance at rank K: V_ξ(K) = e^{2·(−0.84)} = 0.186
- observation variance at rank K: σ²_obs(K) = e^{2·(−1.13)} = 0.104
- φ = 0.93
- σ_L0² = 0.0055
- λσ_J² = 0.02·0.425² = 0.0036

Together these give a one-week Var(ΔX) at rank K of about 0.244, and about 85% of it is observation noise **[own arithmetic]**.

---

## Section 1: Steelman and audit of Peer A

### Peer A's best idea that I missed

**A variance decomposition cannot show that a variable adds forecast information.** Peer A frames the paper around one question: *given the same observed movement and prior volatility, what information predicts the fraction retained?*

My P3 splits D, ρ, m21 and m12 exactly into item-count (N) and per-item-reach (E) parts. But an exact split of a variance moment says nothing about whether item counts help a forecast once the total change is known. Peer A turns "production structure" from a descriptive split into a claim that can fail: residual volume, after controlling for ΔX, either predicts later retention better than shuffled count histories or it does not. That is a claim a PNAS referee can actually challenge, and my memo did not have it.

### Proposal A: posting volume as a second observation (compared with my P3)

**What the model assumes.** The observation equation ΔN = b_L ΔL + b_F ΔF + Δu, with iid noise u in levels, is a restriction. It says N has no lasting or passing component of its own beyond its loadings on X's components. That is stronger than "a second measurement."

**Hidden assumption 1: u is white noise in levels.**
- Submissions' gapped persistence is +0.171 in N against +0.027 in E, which suggests N has its own lasting component.
- If it does, the residual ΔN − b'ΔState is a random walk, and Var(Δ_h u) grows linearly in h instead of staying at 2τ².
- Peer A's estimator averages 2τ² across h ∈ {1, 4, 13, 26} and never checks this.
- *Cheap check:* the slope in h of Var(Δ_h N) − b̂'Σb̂. If it is clearly positive, N is a separate state, not a witness to X's states.

**Hidden assumption 2: the S2 state can carry a predicted gain** **[own derivation].**
- Under S2 states the point forecast is X̂_{T0+h} = L̂ + φ^h ξ̂ (the current analytical forecast omits g).
- The predicted change is therefore −(1 − φ^h)ξ̂: pure reversion.
- The volume channel can only move an observed gain between L̂ and ξ̂. That shrinks the predicted reversion toward zero, but it cannot predict continued gains.
- So S2's −0.44 Submissions share-shift correlation can move toward 0. Peer A's headline prediction, a *positive* 52-week correlation, needs a momentum state (S3's d, or one attached to jumps). Without one it is close to impossible.

**Identification.** The loadings are estimable on Reddit. On FB, item counts span only about 3×, so b_L − b_F is weakly identified.

**Relation to my P3.** P3 is the zero-scalar prerequisite. Peer A's kill test (a partial association with an ID-shuffle null) is the decisive screen. Both fit in one script.

**Verdict: EVOLVE.** Keep the screen, build the measurement equation on a state that can carry momentum, and add the check that τ does not grow with h.

### Proposal B: jump-versus-burst filter (compared with my P4)

The two proposals separate a lasting jump from different rivals, which settles how they relate **[own derivation]**:

- **Lasting jump versus observation burst.** A burst is iid, so it is gone one week later. After a single step the separation is the full J. With J ≈ 0.425 against a one-step noise SD of about 0.46, that is an SNR of about 0.9 on Comments.
  - Here Peer A is right and my P4 is wrong. P4's Gaussian branch likelihoods would label heavy-tailed observation bursts as jumps.
  - Peer A's empirical-burst likelihood is the correction P4 needs.
- **Lasting jump versus passing AR(1) swing.** After k weeks the separation is J(1 − φ^k): 0.07J after one week and 0.61J after 13 weeks at φ = 0.93.
  - Peer A keeps the two branches for one observation and then merges them by moments. That throws away almost all of this evidence.
  - My 13-week change-point window keeps it.

Each filter is blind where the other one sees.

**Verdict: EVOLVE**, by fusing the two into Hybrid H2. I also adopt Peer A's kill test, which is better than mine: event-enriched retention, scored with the origin moved one week forward.

### Proposal C: sign-dependent shock timing (compared with my P1 SML)

**Exact mapping** **[own derivation].** Write J⁺ = (J + |J|)/2 and J⁻ = (J − |J|)/2. Then

a₊J⁺ + a₋J⁻ = a_o·J + a_e·|J|, with a_o = (a₊ + a₋)/2 and a_e = (a₊ − a₋)/2.

After a jump, L_{t+h} − L_t = J − (a_o J + a_e|J|)·r^{h−1} (ignoring centring). The move still to come is therefore +(a_o J + a_e|J|)·r^{h−1}. Proposal C has two parts:

- **The sign-even part, a_e·|J|, is my SML's α to first order.**
  - D > 0 requires a_e < 0, i.e. a₋ > a₊: losses arrive late and gains overshoot, so both are followed by decline.
  - That matches Peer A's predicted ordering for Reddit (a₋ > a₊).
- **The sign-odd part, a_o·J, is new.** It is momentum (a_o > 0) or reversion (a_o < 0) attached to jumps, and a candidate replacement for the drift σ_d that every entity carries.

**Where C beats SML.** C's memory terms telescope, so the long-run move is exactly J. In SML the long-run move is J + α|J|, which inflates the long-lag variance slope by (1 + α²) and contaminates the jump variance c_J.

**Where C fails.**
1. **It fits r from response moments at lags 1, 4 and 13.** Peer A's own pre-mortem warns against profiling half-lives on these calendars.
   - If r comes out fast, the transient is over inside the 52-week D windows, and C cannot reach its D ≥ 0.056 target.
   - If r comes out near φ = 0.93, it is confounded with the passing component ξ.
2. **Its weekly moment is diluted** **[own arithmetic, Gaussian approximation].**
   - Weekly SD is 0.490 in non-jump weeks and 0.652 in jump weeks; the top-decile threshold is about 0.633.
   - P(exceed | no jump) = 0.098 and P(exceed | jump) = 0.166.
   - So jump weeks are about 3.3% of the top decile, and about 8% even at the 99th percentile. Heavy-tailed bursts make this worse.
   - That leaves Cov(f₊(u_t), tanh u_{t+k}) as roughly 97% a moment of observation bursts. Any sign asymmetry in the bursts would load onto a_±, and FB's m12 = +0.098 says such asymmetry exists.
   - By contrast, about 23% of entities jump inside a 13-week window, and observation noise does not accumulate across a window. Window moments (D, m21, gapped covariance) therefore carry roughly ten times more information about jumps.

**Verdict: EVOLVE** into Hybrid H1. Keep the telescoping and the even/odd split, fix r by convention, and estimate a_e and a_o from window moments.

### Proposal D: entity-specific recovery time Φ_i

**Power** **[own arithmetic, Comments values]:**
- The passing component's contribution to the lag-2 autocorrelation of ΔX is −V_ξ(1 − φ)²φ / Var(ΔX) ≈ −0.0035.
- For Φ_i − r = ±0.05, Peer A's contrast U_i is about 1.7×10⁻⁴.
- The per-entity standard error of an autocorrelation over a half-panel of about 106 weeks is about 0.10, before heavy tails.
- That gives a per-entity SNR of about 0.002 and a cross-block reliability of about 3×10⁻⁶.
- The standard error of the cross-block correlation is about 0.04 with 700 sampled entities, and about 0.009 even with all 12.5k inside-K entities.

The test is underpowered by roughly four orders of magnitude. FB (φ = 0.84) gains about 5× in signal but has only T = 86. IG (T = 52) is hopeless.

A better-powered statistic exists: the per-entity variogram ratio at h ≈ 13 versus h = 1, with SNR about 0.3 per entity. But it is confounded with heterogeneity in the lasting share across entities, which is a different mechanism.

**Verdict: REJECT** as a model component on T = 52–213. Revive it only if a planted-recovery power calculation shows it can detect R9's fast-mode spread.

---

## Section 2: Self-audit

### Concessions

1. **My SML changes three things at once** (b_J, α, σ_d). That is exactly the attribution problem Peer A diagnoses in the S2→S3 switch. *Fix:* pre-specify nested ablations, each parameter zeroed in turn and scored from the same fitted run, with no recombination after results are seen.
2. **P4's Gaussian likelihood would label observation bursts as jumps.** Peer A's empirical-burst likelihood is needed.
3. **P3 is only descriptive.** Peer A's partial-association screen with a shuffle null is the test that counts.
4. **Telescoping is the better parametrization.** SML's α|J| inflates long-run variance by (1 + α²) and contaminates c_J.
5. **My hypothesis about S3's boundary ratios is weakened.** In `common_rankdiff.py:1543–1546` the surge is centred (`surge − surge_mean`) and enters X only, while ranks are set from L. The drift refinement ignoring surges is therefore by design, not a bug. The 1.13–1.16 excess more likely comes from S3's re-estimated core (FB σ_L0 rose from 0.076 to 0.114), or from observed-rank crossings driven by extra variance that does not set rank. Neither explanation is tested.
6. **Budget.** Peer A's rule (one full evaluation, no combining candidates after results) protects better against forking paths after R9. I accept it for new model mechanisms.

### Disagreements I defend, each with the test that settles it

1. **The joint surface estimator (P2) is needed before adding any memory attached to jumps.**
   - Under C, the immediate jump variance changes by about (1 − a_o)² + a_e², and c_J is identified from the gap between robust and plain variance at lags up to 13. Under SML it is identified from the long-lag slope.
   - Either way, subtracting components one at a time misallocates variance. That is the D11 lesson.
   - *Test:* plant an H1 world with a_e = −0.4 at T = 213 and run the current sequential estimator. If ĉ_J is biased by more than 20%, or more bands hit zero, P2 is required. Also refit the `d61` arrays by level-SSE, which takes seconds.
2. **An estimator correction should not use up the single evaluation slot.**
   - *Test:* compute the paired across-origin SD of Gate differences from the archived R6/R9 JSONs.
   - If SD/√5 exceeds 0.01 (the size of the predicted effects), development data cannot rank small changes, and Peer A's single-evaluation rule wins outright.
3. **One shock law outranks a second observation channel for the core model.** Section 1 shows Proposal A cannot deliver its own Goal 2 prediction on S2 states.
   - *Test:* the N/E screen, about a minute.
   - If residual ΔN predicts four-week retention above the ID-shuffle 95% quantile on both Reddit panels, and Var(Δ_h u) is flat in h, I concede the ranking.
4. **Do not fit r, or any timescale, from lags up to 52.**
   - *Test:* planted recovery of r at T = 213 using Peer A's response moments.
   - If the 90% profile interval spans more than a 2× range of half-lives, r is a convention.

---

## Section 3: Evolved hybrids

### H1. Signed Shock-Memory Law (SSML): Peer A's telescoping (Proposal C) with my SML's single arm

**Model:**

L_{t+1} = L_t + g(z*_t) + σ_L η^L + d_t + J_t + M_t − M_{t+1}

M_{t+1} = ρ_m·M_t + a_o·J_t + a_e·(|J_t| − E|J|(z_t))

J_t = B^J_t·σ_J(z_t; c_J, b_J)·Z

ρ_m = 2^{−1/52} is fixed by convention, with sensitivity bands at half-lives of 26 and 104 weeks.

- M sits inside `step_lasting`, so it sets rank and the drift refinement (`_refine_drift_smooth`) balances it.
- The long-run move is exactly J, so c_J and b_J come from the P2 long-lag surface without contamination.
- The filter state becomes [L, ξ, M], plus d if active.

**Where each parameter comes from (nothing tuned to a score):**
- a_e from window m21. m21 then leaves the Goal 1 scorecard; D, m12, leverage and the hook stay held out.
- a_o from the gapped covariance Cov(x, y), jointly with σ_d.
- σ_d is separated from a_o by the shape of the hook E[y | x decile]: a_o puts persistence only in the tail deciles, while σ_d makes E[y | x] linear across deciles 3–8.
- *Decision rule:* if the cluster CI on the middle-decile slope covers 0 on both Reddit panels, set σ_d = 0.

**Scalar count** **[own count]:**
- S2 (12 scalars) + b_J + a_e + a_o = 15 on every panel, or 14 when a_o is gated out.
- This matches S3's count on Reddit.
- It removes the S2/S3 fork, the asymmetry flag, the three surge scalars, the surge half-life grid, the 35% surge budget cap, the symmetrized innovation pool, and the borrowed b_ξ jump rank law.

**Why it is not fragile:**
- Setting a_e = a_o = 0 and b_J = b_ξ gives S2 exactly.
- Each new scalar has a sign hypothesis: a_e < 0 on Reddit, and a_o > 0 if Reddit's persistence is attached to jumps.
- No timescale is fitted.

**Kill test.** Simulate `reddit_comments_ext` with 3 seeds at a_e ∈ {−0.25, −0.5}. Kill if, at a_e = −0.5, D < 0.066 or |m21| < 0.05. The main risk is my Stage 1 magnitude estimate (|m21| ≈ 0.015 per unit α), and it applies to Proposal C equally.

### H2. Heavy-tailed single change-point filter: Peer A's Proposal B likelihood inside my P4 window

- **Before T0 − 13:** the incumbent Kalman filter, with older history merged by moments as Peer A proposes.
- **Last 13 weeks:** 14 exact Kalman branches, one for "no jump" and one for each possible jump week. In its jump week, a branch adds σ_J²(z_i) to the lasting process variance q_L.
- **Branch weights:** the Gaussian likelihood is replaced by the empirical standardized-burst density from the stored 4096-point grid:

  w_k ∝ π_k · Π_t f̂(ν_{t,k}/s_{t,k}) / s_{t,k}

  This separates observation bursts within one step (Peer A's contribution) and passing swings over 13 weeks (mine).
- **Cost:** no new scalars. With c_J = 0 it is exactly the incumbent filter. States stay Gaussian within each branch; check convergence on planted paths first.
- **By-product:** a per-entity jump catalogue gives retention by sign at 13 and 26 weeks. That checks H1's a_e and a_o without using D.
- **Optional, only if the N/E screen passes:** use ΔN as extra evidence in the branch weights.

---

## Section 4: Updated combined ranking

| Rank | Candidate (origin) | Role | Cheapest kill test | Go / No-Go |
|---:|---|---|---|---|
| 1 | **H1 SSML** (Hybrid: Peer A's C + my P1) | Core model | 3-seed simulation at a_e ∈ {−0.25, −0.5}, plus the middle-decile hook slope test | **Go:** D ≥ 0.066 and \|m21\| ≥ 0.05 at a_e = −0.5; planted sign recovery ≥ 90% with false positives ≤ 10% at T = 213. **No-go:** freeze R6 S2, with S3 as the named rival |
| 2 | **P2 joint surface estimator** (mine) | Estimator, needed for rank 1 | Level-SSE refit of `d61`, plus the planted-H1 bias check of ĉ_J | **Go:** zero-variance bands go from 5–6/7 to 0/7; S2 laws shift by \|Δβ\| < 0.05 and \|Δ log σ_L0\| < 0.1 on at least 2 of FB / Comments / Submissions. If IG's lasting core is still 0, declare it unidentified |
| 3 | **N/E split with the incremental-information screen** (Hybrid: my P3 + Peer A's screen) | Substantive test | One script: exact D_N/D split, residual-ΔN partial association against the shuffle null, slope of Var(Δ_h u) in h | **Go:** D_N/D ≥ 0.4, partial association above the shuffle 95% quantile on both Reddit panels, and flat τ. Otherwise report it as descriptive only |
| 4 | **H2 heavy-tailed change-point filter** (Hybrid: Peer A's B + my P4) | Filter | Analytic log predictive density over T0..T0+3, plus event-enriched retention with the origin moved one week | **Go:** ≥ 0.002 nats per entity-week on at least 2 panels, coverage within ±0.01 |
| 5 | **Volume as a second observation, on an H1 or S3 state** (Peer A's A, evolved) | Observation extension | Run only if rank 3 passes | **Go:** paired 90% interval on the Submissions 52-week share-shift correlation favours it over the base model |
| 6 | **Entity-specific Φ_i** (Peer A's D) | Substantive test, demoted | Planted-recovery power calculation only | **Go** only if it detects R9's fast-mode spread at T = 213. Expected no-go (SNR ≈ 10⁻⁴) |

**Recommended process.** Use Peer A's single full Gate + Gold evaluation, give it to H1 (with H2 as its filter if H2 passes), and fix H1's nested ablations in advance. Run P2 outside that slot only if the paired-SD test shows the development data can detect effects of 0.01. Log every evaluation in GATE_LEDGER. Adopting any of this is the owner's decision.

---

Plan mode allowed me to write only the plan file, so a copy of this memo is in `/Users/hindman/.claude/plans/research-council-majestic-shannon.md`. I did not write to `STAGE2_OPUS_5_5.md`.
