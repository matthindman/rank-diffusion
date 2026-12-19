# Research Council Chairman Synthesis & Prioritized Experiment Agenda

**Date:** 2026-11-27  
**Council Members:** OpenAI **Astra 6.2** (Member A) & Anthropic **Claude Opus 5.5** (Member B)  
**Chairman / Moderator:** Antigravity  
**Briefing Packet:** `llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md` + `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`  
**Evidence Tier:** Strictly DEVELOPMENT data (`facebook_a`, `instagram_hm` §2z-c, `reddit_comments_ext`, `reddit_submissions_long`). **Zero contact with SEALED or EXPOSURE-UNKNOWN datasets.** Nothing below adopts a default, changes a frozen stack, or unseals data (all owner decisions).

---

## 1. Council Protocol Design (Grounded in Multi-LLM Deliberation Research)

To avoid the documented failure modes of multi-agent LLM debates—**inter-agent sycophancy**, **premature consensus/herding**, **brand-preference bias**, and **semantic drift** across long loops—we ran a bounded **3-stage heterogeneous Delphi / AI-Co-Scientist protocol**:

1. **Stage 1 — Blind Independent Ideation (Phase Isolation):** Both models independently read the revised *PNAS*-framed briefing packet and wrote complete mathematical proposals without seeing each other's outputs, maximizing error decorrelation across model families.
2. **Stage 2 — Anonymized Adversarial & Constructive Cross-Examination + Hybrid Evolution:** Model identities were stripped (`ANON_PEER_A.md`, `ANON_PEER_B.md`). Each model steelmanned its peer's sharpest insight, hunted for hidden mathematical/identifiability flaws and Dead-End Registry collisions, tracked explicit concessions vs. defended disagreements, and evolved hybrid proposals combining complementary ideas.
3. **Stage 3 — Bounded Final Convergence & Dissent Ledger:** Both models saw the anonymized Stage 2 audits, converged *only* where math and evidence warranted, produced exact `<2-minute` falsifying screens and a binding decision tree, and logged remaining disagreements explicitly for Chairman synthesis—halting after Stage 3 to prevent conversational drift.

### Concrete Value Created by Cross-Examination (Catches Neither Model Had Alone)
- **Live code bug discovered in Round 6 (`common_rankdiff.py:866–869` vs. `:1084`):** Member A spotted—and Member B verified line by line—that `_model_increment_ratio` unconditionally draws **Laplace** jump marks even when `meta-S2` sets `jump_dist="gaussian"` and passes its jumps into that helper (`:1113, :1120–1123, :1141–1144`).
- **Exact mathematical unifications & analytical kill-checks:**
  - Member B proved Member A's sign-dependent shock timing ($a_+ J^+ + a_- J^- = a_o J + a_e |J|$) generalizes Member B's `SML` ($\alpha|J|$) with cleaner telescoping, while also proving Member A's weekly top-decile moment is **~97% observation bursts** (only `3.3%` jump weeks) and that `S2` states predict pure reversion (`-(1-φ^h)ξ̂`), forcing Member A to withdraw positive 52w share-shift correlation for `S2 + Volume`.
  - Member A analytically evaluated Member B's `SML` at fixed rank on Comments (`m21 = -0.021` at `α=-0.5`, `-0.045` at `α=-1`, still short of empirical `-0.103`), caught the exact Gaussian covariance factor `Var(|J|) = σ_J²(1 - 2/π)` (not `σ_J²`), corrected the empirical Reddit decile-10 follow-up sign (positive `+0.049 / +0.033`, not negative), and upgraded Member B's 13-week single-change-point filter to a **most-recent-jump prior** `π_k = λ(1-λ)^{13-k}` integrated over earlier jumps (`2.7%` multi-jump mass).
  - Member B proved Member A's entity-specific recovery time ($\Phi_i$ via $C_i(3) - r_b C_i(2)$) is underpowered by **four orders of magnitude** (`SNR ≈ 0.002`), which Member A cleanly conceded and dropped.
  - Both independently fused **two evolved hybrids**: (i) **Count Attribution + Conditional Retention Screen** (`B-P3 + A-A`) and (ii) **Heavy-Tailed Most-Recent-Jump 13-Week Filter** (`A-B + B-P4`).

---

## 2. Unanimous Answer to the Owner on "+2–3 Theoretically Coherent Parameters"

**Both Opus 5.5 and Astra 6.2 independently converged on Option (a) today:**

> **Flagship baseline today:** Anchor the *PNAS* paper on **Round 6 (`Common-S2` primary, `Common-S3` stated asymmetry rival, `Common-S2-var` diffusion ablation)** enriched with **zero-scalar substantive deliverables**: (1) the exact additive `N/E` attribution of *where* Reddit's decline persistence and third moments reside, and (2) if Screen 5 passes, a calibrated jump-classification filter and retention-by-sign catalogue.

Why neither model recommends jumping straight to `+2–3` extra parameters without clearing cheap kill-screens first:
- **Option (b) — Unified Single-Arm Shock-Memory Law (`H1 SSML` + `P2`, `+2–3` scalars vs. `S2`, parsimony-neutral vs. `S3`):** Conceptually the cleanest theoretical unification—eliminating the `S2/S3` fork, 3 surge scalars, and ~3 conventions while making the paper's core hypotheses explicit parameters `(b_J, a_e, a_o)`. **However**, Astra's exact fixed-rank arithmetic puts its sign-even arm at `m21 ≈ -0.045` even at `α = -1` (vs. `-0.103` empirical on Comments). Both models agree: `+3` parameters belong in *PNAS* only if they turn a failed held-out prediction into a pass, so **Screen 4 (`3-seed Comments fixed-α check`) decides (b) vs. (a) in under 2 minutes.**
- **Option (c) — Adding Posting Volume $N$ as a Second Observation (`+3` observation scalars):** Directly operationalizes the paper's production-structure finding (*"given equal total gain, does volume-driven growth persist more?"*) without altering `X`'s marginal dynamics. **However**, Opus proved that on `S2` states (which have no momentum state), volume can only shrink reversion toward zero—not predict continued gains—and requires testing whether residual count error `Var(Δ_h u)` is actually flat across `h = 1..26` (white noise) rather than a separate random walk. **Screen 3 decides whether (c) is merely descriptive (`+0` scalars) or earns a forecasting trial.**

---

## 3. Prioritized Round 10A Experiment Agenda: The 5-Screen Cheap Diagnostic Battery

Run all **five fast, read-only/scratch DEVELOPMENT screens FIRST** (`<10 minutes` total compute, **zero** sealed-data contact, **zero** Gate evaluation slots spent, defaults untouched):

| Order | Screen & Hypothesis | Exact Guardrails & Stage 2 Bug-Fixes | Quantitative Go / No-Go Threshold | Effort |
|---:|---|---|---|---|
| **S1** | **Development Gate Noise Floor** *(archived R6/R9 JSONs only)* — Can 5 overlapping origins reliably detect a `0.01` Gate change, and what is the false-promotion rate of 1 vs. 2 evaluations? | Compute per-origin paired Gate differences `SE = SD/√5` per panel; replay both 1-eval and 2-eval selection rules on centered paired block resamples imposing zero true gain. | **Go:** `SE ≤ 0.005` per panel and 1-eval null-promotion rate `≤ 10%`. **No-Go (`SE > 0.01` on any panel):** DEVELOPMENT data cannot rank `0.01` shifts → **freeze Round 6 immediately**. | `< 1 min` *(Trivial)* |
| **S2** | **Laplace-vs-Gaussian Jump-Mark Bug Audit (`common_rankdiff.py:866` vs. `:1084`) + `P2` Joint Surface Check** — Does fixing the mark-law mismatch in `_model_increment_ratio` move `R6 S2`, and can `P2` cleanly separate zero-core vs. coexistence? | Opt-in flag only (defaults bit-identical). Fix Gaussian mark draw; fit `P2` on original band×lag mean-square + IQR surfaces with uniform lag weights, pooled `φ`, genuine zero-core boundary (do NOT count exponential-forced positive bands as success). Plant zero-core, coexistence, and `T=213, a_e=-0.4` worlds. | **Bug immaterial:** `|Δ log σ_L0| < 0.1` and `|Δβ| < 0.05` on ≥ 2 of `{FB, Comm, Subm}` → log erratum, spend 0 eval slots. **P2 Go:** zero-core 90% CI covers `0`, coexistence recovers `σ_L²` & `λσ_J²` within `20%`, `a_e=-0.4` plant jump-budget bias `≤ 20%`. | `< 2 min` *(Low–Med)* |
| **S3** | **Exact `N/E` Mechanism Attribution + Incremental Volume Retention Screen** *(Hybrid `B-P3 + A-A`, one script)* — Where does Reddit's `D` live, and does residual `ΔN` predict future retention beyond `ΔX`? | `N = log(1+C)`, `E = X - N`; identical masks, centering, total-`X` deciles & denominators (`D_N + D_E = D` to `1e-10`). Report native signed covariances (never truncated shares of `σ_d`). Disjoint discovery/check blocks; move forecast origin past selection window; matched within-calendar ID-shuffle null; check `R_h = Var(Δ_h N) - bᵀΣ_h b` flatness across `h ∈ {1,4,13,26}`. | **Substantive Go (0 scalars, publishable either way):** `D_N - 0.6D ≥ 0` (lower 90% bound) on both Reddit panels. **Forecast Go (unlocks +3 obs params):** partial retention beats 95th-pct shuffle null on **both** Reddit panels, `b_L - b_F` lower 90% CI `> 0`, AND `R_h/(2τ̂²)` flat (`[0.8, 1.2]` / slope CI covers 0, `Var_26/Var_1 ≤ 1.25`). | `< 2 min` *(Low)* |
| **S4** | **Fixed-`α` Telescoping Shock-Memory Magnitude Screen** *(Hybrid `H1 SSML`, 3 paired seeds on Comments)* — Can signed shock memory actually reach empirical `m21` and `D`? | Paired innovations, actual missingness masks, Gold windows, Gaussian `meta-S2` jump marks, empirical ordinary innovations, exact `Var(|J|) = σ_J²(1-2/π)` and shared-mark covariances, `hl_m = 52w`, rank/exits/drift refinement ALL using `L + M`. Test `a_e ∈ {-0.25, -0.5}` (telescoping) and `α = -1` (SML) with `a_o = σ_d = 0`. Keep decile curve, `m12`, leverage withheld! | **Go:** `D ≥ 0.066` **and** signed `m21 ≤ -0.05` on Comments (followed by `≥ 90%` planted sign recovery, `≤ 10%` false positives on `S2` null and `S3` rival at `T=213`). **No-Go:** retire shock-memory as sole mechanism; report as bounded tested rival. | `< 2 min` *(Low–Med)* |
| **S5** | **Heavy-Tailed Most-Recent-Jump Filter 2×2 Screen** *(Hybrid `H2`, `A-B + B-P4`, +0 scalars)* — Does non-Gaussian multi-week jump classification beat linear Kalman filtering? | Cross `{1w vs. 13w history}` × `{Gaussian vs. empirical-burst likelihood}` on identical prefixes; use most-recent-jump prior `π_0=(1-λ)^13, π_k=λ(1-λ)^{13-k}`; missing weeks prediction-only; move forecast origin past any reversal used for **every** comparator; verify moment-merging error `≤ 0.01` vs. explicit enumeration on planted subset. | **Go:** equal-panel log-predictive gain `≥ 0.002` nats/entity-week over `R6 S2` over `T0+1..T0+4` (positive paired 90% LB on ≥ 2 panels), `|Δcov90| ≤ 0.01`, and planted posterior calibration slope in `[0.8, 1.2]`. | `< 2 min` *(Medium)* |

### Explicitly Retired Directions (Unanimous Council Do-Not-Chase List)
1. **Entity-specific recovery clock $\Phi_i$ (`Astra Stage 1 D`):** Unanimously retired (`SNR ≈ 0.002`, four orders of magnitude underpowered on `T = 52–213`).
2. **Profiling jump rate $\lambda_J$ or year-scale half-lives from `h ≤ 52`:** Unidentifiable on 1–4 year panels; declare conventions explicitly with sensitivity bands (`λ ∈ {0.01, 0.02, 0.04}`, `hl ∈ {26, 52, 104}`).
3. **Lag-weight sweeps (`R9-A/B/D`):** Exhausted; trades Gate against long-horizon CRPS.
4. **Fitting an autonomous head trend to Submissions' 2019–22 compression, or fitting Instagram's `D = -0.087` / Reddit's `1.11–1.13` leverage on DEVELOPMENT data:** Keep secular head compression as a stationary-model anomaly flag, and pre-register residual puzzles for held-out platforms.

---

## 4. Binding Conditional Decision Tree & Stop-and-Unseal Rule

To eliminate forking paths after 9 development rounds, **strictly cap full Gate + Gold evaluations at ONE mechanism candidate** (plus the S2 bug-fix exception below ONLY if triggered and owner-approved):

1. **Run Screens S1 → S5 in full before selecting any full-benchmark candidate.** (Always publish S3's zero-scalar `N/E` attribution as a substantive result regardless of forecasting outcome.)
2. **If S1 fails (`Gate SE > 0.01`):** Go straight to **FREEZE**.
3. **If S2 fails (Laplace/Gaussian bug materially shifts `R6 S2`):** Present the shift to the owner; if approved, re-baseline `R6 S2` with the corrected Gaussian mark law before Step 4. (If S2 passes, record an erratum and proceed without touching `R6 S2`.)
4. **Select AT MOST ONE candidate for the single full Gate + Gold + OOP evaluation** (no post-result combination, no second fallback candidate if it fails):
   - **Priority 1 — If S4 (`H1 SSML`) AND S2 (`P2`) pass:** Advance **`H1 SSML` (on `P2`)**, using `H2` as its filter if S5 also passed (filter ablation scored from the same fitted run; pre-register nested ablations zeroing `a_e`, `a_o`, `b_J`). *Why Priority 1:* Only `H1` solves the `S2/S3` fork and can turn Submissions 52w share-shift correlation positive.
   - **Priority 2 — Else if S5 (`H2` filter) passes AND S3 forecast fails (or Chairman tiebreak if both pass — see Dissent #1):** Advance **`R6 S2 + H2` Most-Recent-Jump Filter** (`+0` scalars, zero risk to Goal 1).
   - **Priority 3 — Else if S3 forecast criteria pass cleanly (including flat `R_h`):** Advance **`R6 S2 + Volume Observation` (`+3` obs scalars)** with declared target of 4w Reddit `X CRPS` improvement (and moving Submissions 52w share-shift correlation toward 0, NOT positive).
   - **Else (none pass):** Go straight to **FREEZE**.
5. **Strict Promotion Criteria (ALL required, logged in `GATE_LEDGER.md`, owner adopts):**
   - Paired 90% upper bound on excess `Gate v1` error vs. `R6 S2` is `≤ +0.01` on every panel;
   - Pre-declared primary Goal 2 target improves with paired 90% CI excluding `0`;
   - Equal-panel mean `X CRPS` and `logR CRPS` are **each non-positive separately** at short (`h = 1–13`) and long (`h = 26–52`) horizons (no `R9-B` horizon cheating);
   - Previously covered Goal 1 boundary, turnover, departure, and OOP rows remain preserved (and `H1` must reproduce positive Reddit `D` within empirical bands while keeping withheld `m12`, leverage, and decile curve no worse than R6);
   - Pre-registered ablations confirm every added scalar earns its keep.
6. **FREEZE & Transition to Held-Out Pre-Registration:** If no candidate passes screening, recovery fails, or the single full evaluation fails/is inconclusive, **freeze Round 6 immediately (`Common-S2` primary, `Common-S3` stated rival, `Common-S2-var` diffusion ablation)**, fix origin-safe confirmation runners, and complete owner-approved pre-registration before unsealing in fixed order: **(1) Reddit 2023–24 bridge** (`P5` excluding both 2020 and July 2021, `D_N/D ≥ 0.6`, `α < 0`, `σ_d > 0`) → **(2) YouTube** (reach dominance, `m12 > 0`) → **(3) Wikipedia** (after exposure audit of pilot month; weak/zero persistent drift).

---

## 5. Explicit Dissent Ledger (Preserved for the Owner)

Four genuine disagreements remained between **Astra 6.2 (Member A)** and **Opus 5.5 (Member B)** after Stage 3—and every one is resolved cleanly by our 5 cheap screens rather than verbal consensus:

1. **Tie-Break Order if BOTH `H1 SSML` (S4) and `S2 + Volume` (S3) Pass:**
   - *Opus 5.5:* Ranks `H1 SSML` #1 (dissolves the `S2/S3` fork and carries momentum); ranks `S2 + Volume` #3 because `S2` cannot propagate momentum (`-(1-φ^h)ξ̂`) and FB's `3×` post-count range makes loadings weak.
   - *Astra 6.2:* Ranks `S2 + Volume` #1 if S3 passes (operationalizes production structure cleanly on 4w retention without touching `X` dynamics, and doubts `H1` will clear `m21 ≤ -0.05` anyway).
   - *Practical resolution:* Run **S3 and S4 together** (`<4 min` total). Very likely at most one passes; if both unexpectedly pass, present both screen outputs to the owner to pick the single full-evaluation slot!
2. **Estimator Bug-Fix Exception Slot:**
   - *Opus 5.5:* Allows one extra baseline-correction run *only* if S2 proves the Laplace/Gaussian mismatch materially moves `R6 S2` (requiring owner approval).
   - *Astra 6.2:* Prefers strictly one full evaluation total, checking false-promotion risk via S1's centered block replay.
   - *Settled by:* **Screen S1 + Screen S2** (if the bug shift is immaterial, the disagreement vanishes).
3. **Identifying `a_e` in `H1` Without Spending Gold `m21`:**
   - *Opus 5.5:* Fits `a_e` to window `m21` and drops `m21` from the Goal 1 scorecard (reserving `D`, `m12`, leverage, and decile curve), because weekly top-decile moments are 97% bursts.
   - *Astra 6.2:* Prefers a disjoint training-window mixed moment so Gold's `m21` stays completely untouched too.
   - *Chairman synthesis:* On rolling origins (`T0`), computing `m21` strictly inside `X[:T0]` naturally gives disjoint training estimation while keeping out-of-sample / OOP `m21` and `D` untouched!
4. **Threshold for `N/E` Substantive Attribution vs. Forecast Eligibility:**
   - *Astra 6.2:* Tests `D_N - 0.6D ≥ 0` as the substantive claim, but would allow `S2 + Volume` to advance on replicated incremental retention even if `D_N / D < 0.4`.
   - *Opus 5.5:* Couples both (`D_N - 0.6D ≥ 0` AND shuffle-screen pass AND flat `τ`).
   - *Settled by:* **Screen S3** measures attribution and incremental retention independently so both numbers are visible before deciding.

---

## 6. Full Research Council Archive Index

- **Stage 1 (Blind Ideation):** [PROMPT_STAGE1_BRAINSTORM.md](PROMPT_STAGE1_BRAINSTORM.md) · [STAGE1_OPUS_5_5.md](STAGE1_OPUS_5_5.md) · [STAGE1_ASTRA_6_2.md](STAGE1_ASTRA_6_2.md)
- **Stage 2 (Anonymized Cross-Examination):** [ANON_PEER_A.md](ANON_PEER_A.md) · [ANON_PEER_B.md](ANON_PEER_B.md) · [PROMPT_STAGE2_FOR_OPUS.md](PROMPT_STAGE2_FOR_OPUS.md) · [PROMPT_STAGE2_FOR_ASTRA.md](PROMPT_STAGE2_FOR_ASTRA.md) · [STAGE2_OPUS_5_5.md](STAGE2_OPUS_5_5.md) · [STAGE2_ASTRA_6_2.md](STAGE2_ASTRA_6_2.md)
- **Stage 3 (Final Convergence & Dissent):** [ANON_STAGE2_A.md](ANON_STAGE2_A.md) · [ANON_STAGE2_B.md](ANON_STAGE2_B.md) · [PROMPT_STAGE3_FOR_OPUS.md](PROMPT_STAGE3_FOR_OPUS.md) · [PROMPT_STAGE3_FOR_ASTRA.md](PROMPT_STAGE3_FOR_ASTRA.md) · [STAGE3_OPUS_5_5.md](STAGE3_OPUS_5_5.md) · [STAGE3_ASTRA_6_2.md](STAGE3_ASTRA_6_2.md)
