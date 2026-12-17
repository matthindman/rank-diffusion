# Round 10A Report: Execution of the Research Council 5-Screen Diagnostic Battery & Binding Freeze Outcome

**Date:** 2026-11-27  
**Baseline:** Round 6 Champion (`llm_fitting/common_rankdiff.py`, commit `fdaf0be`)  
**Protocol Executed:** `llm_fitting/runs/2026-11-25_common_model/research_council_2026-11-27/COUNCIL_SYNTHESIS_AND_AGENDA_2026-11-27.md`  
**Evidence Tier:** Strictly DEVELOPMENT data (`facebook_a`, `instagram_hm` §2z-c, `reddit_comments_ext`, `reddit_submissions_long`). **Zero contact with SEALED or EXPOSURE-UNKNOWN datasets. Zero changes to defaults or frozen baselines. Zero Gate evaluation slots spent.**

---

## 1. Executive Verdict

All five pre-specified cheap diagnostic screens (**S1–S5**, plus an exact mixture CRPS/MAE follow-up **S5B**) ran to completion on DEVELOPMENT data in under 10 minutes total. Every model/estimator/filter extension (**P2**, **3-parameter Volume Observation**, **H1 SSML / SML**, and **H2 Most-Recent-Jump Filter**) **failed its pre-specified Go threshold**, while **S1** independently showed that five overlapping development origins carry paired Gate `SE = 0.010–0.020` across all four panels.

Under the council's binding conditional decision tree (**Step F**), the outcome is unambiguous:
1. **No further development Gate + Gold evaluation is warranted.**
2. **Round 6 (`Common-S2` primary, `Common-S3` stated asymmetry rival, `Common-S2-var` diffusion ablation, commit `fdaf0be`) is cleared for immediate FREEZE** (including verifying that the Laplace-vs-Gaussian jump-mark line in `_model_increment_ratio` is never executed in Round 6 `meta-S2`).
3. **Screen S3 delivered two high-value, zero-scalar substantive findings** that sharpen the paper without adding a single parameter: (a) `64%–72%` of Reddit's decline asymmetry $D$ sits in item volume $N$, while `92%–100%+` of Meta's positive `m12` sits in per-item reach $E$ (and on Reddit, $N$ and $E$ have opposite-sign `m12` that canceled in total $X$); and (b) holding total 4-week gain $\Delta X$, prior level, volatility, and permanent rank fixed, **volume-driven gains retain significantly better than reach-driven gains on BOTH Reddit panels** (`partial r = +0.080 / +0.073` vs. matched shuffle 95th percentile `+0.023`), with exact null on Facebook (`+0.008`) and Instagram (`+0.021`).
4. **Next step (owner decision):** Review and adopt the draft held-out confirmation protocol (`llm_fitting/PROTOCOL_COMMON_HELDOUT_DRAFT_2026-11-27.md`) before authorizing sequential unsealing: **Reddit 2023–24 bridge → YouTube → Wikipedia (after pilot exposure audit)**.

---

## 2. Screen-by-Screen Results (`round10_council/screen{1..5}_results.json`)

### Screen S1 — Development `Gate v1` Noise Floor (`screen1_gate_noise_floor.py`)
- **Result:** **`HARD_NO_GO_FREEZE`** (`SE ≥ 0.010` on all 4 panels across near-frontier R9 candidates vs. R6 S2):
  - `facebook_a`: median paired `SE = 0.0100` (NW-SE `0.0075`, max `0.0103`)
  - `instagram_hm`: median paired `SE = 0.0112` (NW-SE `0.0102`, max `0.0130`)
  - `reddit_comments_ext`: median paired `SE = 0.0127` (NW-SE `0.0108`, max `0.0209`)
  - `reddit_submissions_long`: median paired `SE = 0.0195` (NW-SE `0.0201`, max `0.0257`)
- **Centered null-promotion replay (10,000 draws):** Under the council's `+0.01` paired 90% UB rule on all 4 panels + primary endpoint + short/long horizon CRPS veto, null-promotion probability is `0.0001` (1-eval) and `0.0002` (2-eval), because `1.533 * SE` already exceeds `+0.015–0.030` — proving five overlapping development origins cannot reliably detect `0.01` Gate shifts.

### Screen S2 — Mark-Law Bug Audit & `P2` Joint Surface Estimator (`screen2_mark_bug_and_p2.py`)
- **Part S2A (Code Audit of `common_rankdiff.py:866–869` vs. `:1084`):** **Zero bug in Round 6 `meta-S2`.** In `estimate_common`, `scale_moment="meta"` calls `_robust_fit_for(0.0, 0.0, fit_var, 3)` (`jump=None`) at line 1163 and never invokes `_robust_fit_for` with `lam_j > 0` inside lines 1183–1198. Line 1203 executes only in opt-in `scale_moment="robust"`, where the simulator also uses Laplace marks. *(Erratum note: if future work ever runs jump-aware `_model_increment_ratio` with Gaussian marks, line 868 should be parameterized by `jump_dist`.)*
- **Part S2B/C (`P2` Joint Surface Estimator):** **`NO-GO` (`stab = 0/3`, `zero_core = False`, `coexistence = False`)**:
  - Empirical shifts vs. R6 S2: `FB` `sL0 0.0761 → 0.0559` (`β -0.009 → +0.187`), `IG` `sL0 0.0455 → 0.1036`, `Comments` `sL0 0.0742 → 0.0514` (`β 0.110 → 0.484` slamming bound!), `Submissions` `sL0 0.0724 → 0.0095` (`dlogL = -2.036`).
  - Planted recovery (`T = 213`, 5 seeds each):
    - `zero_core` (`true sL2 = 0, jVar = 0.00605`): `P2` gave `sL2 = 0.00212 [0.00163, 0.00277]` (excludes 0; `jVar` bias `-62.2%`, vs. R6 `-79.6%`).
    - `coexistence` (`true sL2 = 0.00562, jVar = 0.00405`): `P2` improved `jVar` bias (`-18.3%` vs. R6 `-56.1%`) at the cost of `-30%` bias on `sL2` (`0.00391`).
    - `h1_ae_neg04`: `P2` `jVar` bias `-19.6%` vs. R6 `-55.8%`.

### Screen S3 — Exact `N/E` Attribution (`B-P3`) + Incremental Volume Retention (`A-A`) (`screen3_ne_attribution_and_volume.py`)
- **Part S3A (Exact Zero-Scalar Additive Split, `|D_N + D_E - D| < 1e-10`):**
  - `reddit_comments_ext`: `D = +0.132` = **`D_N +0.095` (`72%`)** + `D_E +0.038` (`28%`); `D_N - 0.6D = +0.015 [+0.008, +0.022]` (90% CI strictly `> 0`!). `Cov(x,y) = +0.054` (`N +0.037 / E +0.016`). `m12 = -0.032` (`N -0.041 / E +0.009`).
  - `reddit_submissions_long`: `D = +0.222` = **`D_N +0.143` (`64%`)** + `D_E +0.080` (`36%`); `D_N - 0.6D = +0.009 [-0.007, +0.025]`. `Cov(x,y) = +0.047` (`N +0.025 / E +0.022`). `m12 = -0.030` (`N -0.070 / E +0.039`).
  - `facebook_a`: `D = +0.031` (`D_N +0.003 / D_E +0.028`); **`m12 = +0.108` (`N -0.023 / E +0.131`, >100% in reach $E$!)**.
  - `instagram_hm`: `D = -0.087` (`D_N -0.020 / D_E -0.067`); **`m12 = +0.099` (`N +0.008 / E +0.091`, 92% in reach $E$!)**.
- **Part S3B (Disjoint-Block Incremental Volume Retention + Flatness Check):**
  - **Substantive incremental prediction PASSES cleanly on Reddit and nulls on Meta:** Controlling for contemporaneous 4w `ΔX`, prior level, volatility, and permanent rank, residual `ΔN` predicts the *next* 4w `ΔX` strictly above matched within-calendar identity shuffles on **BOTH** Reddit panels (`Comments partial r = +0.0795` vs. shuffle 95th pct `+0.0231`; `Submissions +0.0733` vs. `+0.0231`), with zero signal on `Facebook` (`+0.0075` vs. `+0.0314`) and `Instagram` (`+0.0214` vs. `+0.0325`).
  - **3-parameter white-noise observation equation FAILS (`NO-GO`):** Loading contrasts are strongly positive on Reddit (`delta = b_L - b_F = +0.382 [+0.345, +0.436]` Comments, `+0.289 [+0.232, +0.344]` Submissions), **but** residual variance `R_h = Var(Δ_h N) - bᵀΣ_h b` is **negative** on both Reddit panels (`-0.0045 → -0.0444` and `-0.0124 → -0.0971`, because `N` and `E` co-move rather than `N` being an independent noisy measurement of scalar `X`'s states) and grows `3.72×` with lag on Facebook (`0.063 → 0.235`).

### Screen S4 — Fixed-`α` Shock-Memory Magnitude Screen (`H1 SSML` & `SML`, `screen4_shock_memory_magnitude.py`)
- **Result:** **`DECISIVE NO-GO`** on `reddit_comments_ext` (3 paired seeds, empirical target `D = +0.1323, m21 = -0.1029, p_fall = +0.1580, p_rise = +0.0256`; Go threshold `D ≥ 0.066` AND `m21 ≤ -0.05`):
  - `S2_null`: `D = -0.0219`, `m21 = +0.0111`, `p_fall = -0.0586`, `p_rise = -0.0366`
  - `H1_tele (a_e = -0.50)`: `D = +0.0180`, `m21 = -0.0371`, `p_fall = -0.0580`, `p_rise = -0.0760` (**FAIL**)
  - `H1_tele (a_e = -1.00)`: `D = +0.0436`, `m21 = -0.0961`, `p_fall = -0.0749`, `p_rise = -0.1185` (**FAIL** — misses `D ≥ 0.066` and produces negative `p_fall`!)
  - `SML (α = -0.50)`: `D = +0.0106`, `m21 = -0.0136` (**FAIL**)
  - `SML (α = -1.00)`: `D = +0.0514`, `m21 = -0.0412` (**FAIL** — confirms Astra's Stage 2 analytical prediction of `-0.045` to three decimal places!)
  - Simulated-absence runs matched empirical-mask runs closely (`H1 -1.0: D = +0.0414`, `SML -1.0: D = +0.0443`).

### Screen S5 & S5B — Heavy-Tailed Most-Recent-Jump Filter (`H2`, `+0` scalars, `screen5_jump_filter_2x2.py`)
- **Part S5 (LPD 2×2 screen across 5 origins × 4 panels):** `W13_emp` achieved `20/20` positive LPD origins (`+0.0575` nats equal-panel, beating `W13_gauss` on 4/4 panels: FB `+0.063 vs +0.037`, IG `+0.022 vs +0.015`, Comm `+0.015 vs +0.001`, Subm `+0.130 vs +0.068`, `max |Δcov90| = 0.0023`), **but** failed planted calibration (`cal_slope = 0.618`, outside `[0.8, 1.2]`) and exact 8-week enumeration max weight error (`0.0154 > 0.01`, mean `0.0026`).
- **Part S5B (Exact analytical Gaussian-mixture CRPS & MAE sanity check over `h = 1..4`):** **`NO-GO`** — confirmed that the LPD gain came purely from wider mixture tails protecting Gaussian log-density against outliers, NOT from improved state estimation:
  - `facebook_a`: `dCRPS = -0.00017 (SE 0.00057, 3/5)`, `dMAE = -0.00022 (SE 0.00072)`
  - `instagram_hm`: `dCRPS = +0.00127 (SE 0.00139, 3/5)`, `dMAE = +0.00201 (SE 0.00180)`
  - `reddit_comments_ext`: `dCRPS = +0.00037 (SE 0.00047, 2/5)`, `dMAE = +0.00054 (SE 0.00067)`
  - `reddit_submissions_long`: `dCRPS = +0.00004 (SE 0.00042, 1/5)`, `dMAE = +0.00030 (SE 0.00048)`
