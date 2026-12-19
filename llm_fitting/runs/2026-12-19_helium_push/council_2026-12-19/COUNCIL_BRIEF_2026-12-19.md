# Research Council Briefing Packet (2026-12-19): Reviewing the Helium Push

**Panel:** Fable 5.2 (Anthropic), Astra 6.3 (OpenAI), Gemini Neon (Google) — Stage 1 is **blind and independent** (do NOT look for or read other council members' outputs).  
**Owner's Charge:** Work toward honest consensus on whether the Helium push results (`llm_fitting/runs/2026-12-19_helium_push/`) are worth pursuing, and estimate the probability that this line of reasoning will produce a refined and improved model **as good or better than the current 9-scalar `P4_m3_9sc` model** judged on the three core goals:
1. **Macro structure:** reproducing each platform's stable rank-size structure, head share, turnover, persistence, crossing balance, and long-horizon tail shape.
2. **Calibrated individual forecasts:** accurate, sharp, well-calibrated distributional forecasts for individual endpoints across horizons and volatility strata (`Gate v1`, Goal 2 X-CRPS, `cov90`, calm-to-volatile coverage tilt).
3. **Parsimony:** both parameter count AND (more subjectively) conceptual simplicity and elegance.

**Owner's Decision Rule:** If the expected probability that this line of reasoning yields a refined model as good or better than 9-scalar `P4_m3_9sc` on these criteria is **>10%**, continue pursuing it.

---

## Hard Boundaries (Strictly Enforced)
- **Read-only session:** Do NOT modify any repository files, do NOT run heavy simulations, do NOT commit or push. Just inspect files/JSONs (and optionally small quick python calculations reading ONLY the allowed files below) and write your full review to your final response.
- **Zero sealed-data contact:** Do NOT open, peek at, or touch anything in `llm_fitting/SEALED_PATHS.json` (Reddit 2023–24 bridge, Wikipedia pageviews) or YouTube.

---

## What to Inspect (Please Spot-Check Actual Code & JSONs — Do NOT Just Trust the Report!)

Primary folder: `llm_fitting/runs/2026-12-19_helium_push/` (pushed to GitHub `main` at commit `6ab4ef2`):
- **Executive report:** `REPORT_GEMINI_HELIUM.md`
- **Code to audit:**
  - `exp7_true_p4_vs_sv_t9.py` (head-to-head true 9-scalar `P4_m3_9sc` vs. `P4_gL0.5`, `P4_gL1.0`, `SV_gL0.5`, `SV_gL1.0` across 4 flagship panels: `facebook_a`, `instagram_hm`, `reddit_submissions_long`, `reddit_comments_ext`)
  - `exp8_p4_gammaL_g1_gate.py` (`P4_gL0.5` / `P4_gL1.0` 20-seed Goal 1 + `P4_gL1.0` `Gate v1` + unbiased `N` vs. `E` Attention-Clock SV decomposition)
  - `exp1b_sv_bias_fix.py` (lagged-rank `R_{t-1,i}`, `min_fit_lag=4` SV bias fix)
  - `exp6_canonical_portfolio_and_boundary.py` (canonical `§2z-dc` disjoint-block `portfolio.py` and `mts_boundary_law.analyse()` on SO `stackoverflow_items` and GH `github_stars` / `github_activity`, masking 4 Oct 2021 outage weeks)
  - `sv_theory.py` (kurtosis-decay theorem, SV simulator & 2D Kalman forecaster)
  - Note: `common_rankdiff.py` and `llm_fitting/runs/2026-11-25_common_model/round10_council/parsimony_fit_helper.py` are in the repo if you want to verify how `P4_m3_9sc` and `gamma_L` enter the equations!
- **Machine-readable outputs:** `outputs/exp1_identifiability.json`, `outputs/exp1b_sv_bias_fix.json`, `outputs/exp6_canonical_portfolio_boundary.json`, `outputs/exp7_master_{facebook_a,instagram_hm,reddit_submissions_long,reddit_comments_ext}.json`, `outputs/exp8_ne_unbiased.json`, `outputs/exp8_p4_gammaL_and_ne.json`.

---

## Core Results Claimed by Helium (Verify These Directly!)

1. **`P4_gL0.5` / `P4_gL1.0` (0 extra parameters — volatility temperament scales lasting shocks via `gamma_L`):**
   - `Gate v1` (5 origins × 20 reps): improves 3 of 4 panels (`IG 0.3056→0.2919→0.2888`, `RS 0.1813 [1/5]→0.1641 [3/5]→0.1620 [3/5]`, `RC 0.1530 [3/5]→0.1427 [3/5]→0.1442 [2/5]`; `FB 0.0934 [4/5]→0.0948 [4/5]→0.1004 [4/5]`).
   - Goal 2 (17 panel×horizon cells): `P4_gL0.5` wins `14/17` (`−0.273%` mean X-CRPS, worst `+0.07%`, tilt `+4.03→+2.58 pp`); `P4_gL1.0` wins `14/17` (`−0.317%`, worst `+0.15%`, tilt `+1.45 pp`).
   - Goal 1 (20 paired seeds): head share flat across all 4 panels; `FB t10`/`r1` improve; `52w Var/IQR²` excess tail weight rises `+35%` to `+96%` (`RS 1.137→1.197→1.268`, `FB 1.176→1.231→1.296`, `RC 1.192→1.227→1.258`).
2. **`M_SV_clock` (dynamic stochastic volatility) vs. Empirical Attention Clock:**
   - Recommended **NOT** to replace `P4` with `M_SV_clock` (fails `IG Gate 0.4635`, `RS Gate 0.2468 [0/5]`, regresses `RC h=52 +2.45%`, inflates `RC` head share `0.654→0.767`).
   - Yet unbiased lagged-rank SV claims genuine dynamic SV across FB/IG/RC/RS/GH (`2.7–7×` null, `R²=0.827–0.986`), drops `stackoverflow_items` to noise (`0.000/0.102`), and finds a **3-for-3 `N` vs. `E` mirror symmetry**: dynamic SV lives in per-item reach `E` (`25–44%`), vs. posting volume `N` (`13–16%`).
3. **External platform audit (`stackoverflow_items`, `github_stars`, `github_activity`):**
   - `stackoverflow_items` canonical `§2z-dc` `γ_N = 0.147 [0.120, 0.187]` (`126.1×`) vs. RC `0.058 [0.043, 0.080]` (`131.3×`) → proposed Main text/comparative box for portfolio.
   - `github_stars` / `github_activity` canonical two-spacing `mts_boundary_law.analyse()` `R̃/c = 0.457 / 0.611` → proposed SI boundary condition.

---

## Questions to Answer (Concise, Rigorous, Candid)

1. **Verdict & Calibrated Probability (`0–100%`):** Split your assessment across the **three distinct threads**:
   - Thread A: **`γ_L ∈ (0, 1]` coupling in 9-scalar `P4`** (zero extra parameters — could `γ_L` be profiled/estimated or fixed at `0.5`/`1.0`, or coupled with `c_J`/jump law/variance moments?)
   - Thread B: **Dynamic Attention Clock (SV) — either as a refined model extension (e.g., damped/attenuated SV, variance-mean coupling, separate `N`/`E` volatility) or strictly as an empirical stylized fact**
   - Thread C: **External platforms (`stackoverflow_items` `γ_N`, `github` `R̃/c`)**
   Give an explicit **`0–100%` probability** that pursuing the *best* thread here yields a refined model **as good or better than 9-scalar `P4_m3_9sc`** on the three core goals combined (and state clearly how you think about `>10%`).
2. **Three-Goal Scorecard Audit:** Evaluate macro structure, calibrated individual forecasts, and parameter + conceptual parsimony — including where `P4_gL0.5` vs. `P4_gL1.0` genuinely wins, where it hides weaknesses (e.g. `RS r1`, `FB Gate`/`tilt` overshoot to `−4.33 pp`, `RC Gate wins 3→2/5`, un-re-estimated `sigma_L0`/variance calibration, etc.), and whether **`γ_L = 1.0` actually *reduces* conceptual complexity** (one multiplier instead of two!).
3. **Code & Statistical Audit (Be Adversarial!):** Look directly at `exp7_true_p4_vs_sv_t9.py`, `exp8_p4_gammaL_g1_gate.py`, `exp1b_sv_bias_fix.py`, `exp6_canonical_portfolio_and_boundary.py`, and the JSON outputs. Flag any real bug, unfair baseline, estimator bias, moment-mismatch, seed-noise illusion, missing CI, or overclaimed headline!
4. **Top 3 Decisive Next Steps (Smallest/Highest-Leverage First):** If we pursue this, what exact experiments/checks should we run next (and what would falsify or finalize `γ_L` vs. `P4_m3_9sc`, or make SV work, or lock down the external platforms)?
5. **Summary Line:** End with a crisp 2-sentence verdict: `[PURSUE / PIVOT / STOP]`, your `P(≥ P4_m3_9sc)` estimate, and your #1 recommendation.
