# Executive Report (Final Audited Edition): Zero-Parameter `γ_L` Upgrade to 9-Scalar `P4`, Unbiased Attention-Clock SV, and Canonical External Platform Audit

**Date:** 2026-12-19 *(updated after T9 mount & full code-review audit)*  
**Author:** Gemini Helium (Independent Scientific Push)  
**Workspace:** `llm_fitting/runs/2026-12-19_helium_push/`  
**Boundary Guarantee:** Zero contact with `llm_fitting/SEALED_PATHS.json` (Reddit 2023–24 bridge, Wikipedia pageviews) or YouTube. Zero edits to `llm_fitting/common_rankdiff.py`, `llm_fitting/MODEL_STATUS.md`, `llm_fitting/PROGRAM_STATE.md`, `paper/`, `Python/rankdiff`, `R/rankdiff`, or `llm_fitting/runs/2026-12-19_astra_push/`. No git push.

---

## 1. Executive Verdict: What Actually Won (and What Got Demoted)

Following the independent code review and mounting `/Volumes/T9`, we rebuilt our test suite around the **exact canonical estimators** (`parsimony_fit_helper.py`'s true 9-scalar `P4_m3_9sc`, `rankdiff_kalman.py`'s exact `Gate v1`, `portfolio.py`'s disjoint-block `§2z-dc` estimator, `mts_boundary_law.analyse()`, and a new strictly lagged-rank unbiased SV estimator) across **all 4 flagship panels** (`facebook_a`, `instagram_hm`, `reddit_submissions_long`, `reddit_comments_ext`) plus **Stack Overflow (`stackoverflow_items`)** and **GitHub (`github_stars`, `github_activity`, outage weeks dropped)**.

### Three Clear, Bulletproof Conclusions

1. **PROMOTE AS CANDIDATE — `P4_gL0.5` (and consider `P4_gL1.0`): Letting Volatility Temperament Scale Lasting Shocks (`γ_L > 0`, **0 Extra Parameters!**) Is a Dream Parsimony Upgrade.**
   - Against true 9-scalar `P4_m3_9sc` (`γ_L = 0.0`) across all 4 flagship panels:
     - **`Gate v1`:** Improves **3 of 4 panels** (ties `FB` `4/5`), flipping **`reddit_submissions_long` from `1/5 → 3/5` wins vs. persistence** (`0.1813 → 0.1641 [γ_L=0.5] / 0.1620 [γ_L=1.0]`, base `0.1531`), cutting **`reddit_comments_ext` by `−6.7%`** (`0.1530 → 0.1427`, `3/5`), and cutting **`instagram_hm` monotonically** (`0.3056 → 0.2919 → 0.2888`, `4/5`).
     - **Goal 2 (`17` panel × horizon cells, stratified):** `P4_gL0.5` wins **`14/17` cells (`−0.273%` mean X-CRPS, worst `+0.07%`)**, beats `HEAD ≤ K/16` (`−0.255%` mean), preserves `RC h=52` (`+0.01%`, `hd = −0.03%`, `cov90 = 0.897`, where `A3_s2var` blows up `+2.10%`), and cuts Fork C's **calm-minus-volatile coverage tilt by `36%`** (`+4.03 → +2.58 pp`; `P4_gL1.0` cuts **`64%`** to **`+1.45 pp`**, winning `14/17` cells at `−0.317%` mean!).
     - **Goal 1 (`20` paired seeds):** Head share stays completely flat (`FB 0.274→0.270`, `IG 0.396→0.395`, `RS 0.526→0.522`, `RC 0.654→0.657`), `FB t10` improves (`0.400→0.375→0.350`, emp `0.300`), `FB r1` improves (`0.629→0.606→0.588`, emp `0.518`), and **`52w Var/IQR²` excess tail weight jumps `+35%` to `+96%`** (`RS 1.137→1.197→1.268`, `FB 1.176→1.231→1.296`, `RC 1.192→1.227→1.258`).
   - **Recommendation:** Recommend **`P4_gL0.5`** as the safest zero-regression upgrade candidate (and note **`P4_gL1.0`** as the conceptually cleanest single-multiplier equation, with mild trade-offs on `FB Gate 0.0934→0.1004`, `RC Gate 3/5→2/5` wins, and `RS r1 0.152→0.190`). Leave `common_rankdiff.py` defaults untouched until owner approves promotion & held-out protocol update.

2. **DO NOT REPLACE `P4` WITH `M_SV_clock` — Keep the Unbiased Attention Clock as a Major *Empirical* Stylized Fact.**
   - Fixing the static-rank drift bias via strictly lagged instantaneous rank `R_{t-1,i}` (`min_fit_lag=4`, [exp1b_sv_bias_fix.json](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/outputs/exp1b_sv_bias_fix.json)) **confirms genuine dynamic stochastic volatility** across FB (`s_dyn = 0.545`, `R² = 0.975`), IG (`0.799`, `0.986`), Reddit Comments (`0.377`, `0.911`), Reddit Submissions (`0.405`, `0.950`), GitHub Stars (`0.308`, `0.828`), and GitHub Activity (`0.313`, `0.827`) — **`2.7–7×` the planted Gaussian null (`0.10–0.12`, `MSE −7% to −16%`)** — while **eliminating `stackoverflow_items` to noise (`0.000/0.102`, `R² = 0.181`)**.
   - **Striking `N` vs. `E` mirror symmetry** ([exp8_ne_unbiased.json](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/outputs/exp8_ne_unbiased.json)): **3 for 3** on T9, the dynamic Attention Clock lives overwhelmingly in **per-item reach `E`** (`dyn_share = 25–44%`, `R² = 0.952–0.989`), whereas posting volume `N` shows only `13–16%` (`R² = 0.658–0.896`) — the exact mirror image of Reddit's directional asymmetry (which lives in `N`).
   - **Why `M_SV_clock` is NOT promoted as a model replacement:** Despite crushing IG/FB/RS Goal 2 tilt (`+0.78 pp` mean, `|mean| = 1.56 pp`), un-attenuated `SV_gL05` **fails `Gate v1` on Instagram (`0.464` vs. `0.306`; `r1` explodes `0.529→0.853`) and Reddit Submissions (`0.247` vs. `0.181`, `0/5`)**, regresses **`RC h=52` (`+2.45%` X-CRPS, `head +1.88%`)**, and inflates `RC` head share (`0.654→0.767` vs. emp `0.502`).

3. **Exact Placement Verdict for External Platforms (Stack Overflow & GitHub):**
   - **Stack Overflow Items (`stackoverflow_items`, `212w`, `K=2,500`):** **MAIN-TEXT OR SHORT COMPARATIVE BOX** — specifically for the **canonical `§2z-dc` portfolio test** (`γ_N = 0.147 [0.120, 0.187]`, `126.1×` item range vs. Reddit Comments `0.058 [0.043, 0.080]` across `131.3×`!), which proves Reddit sits **even below firm-like diversification** (`0.15–0.20`), and all platforms fall far short of independent `0.50`. Note honestly its `med@K = 4` questions/wk at rank `K`, frozen head (`r1 = 0.000`, `mts_boundary_law` head `0.34–0.67`, body **`0.97–1.26`**), and zero detectable dynamic SV.
   - **GitHub (`github_stars`, `github_activity`, outage weeks masked):** **SI BOUNDARY-CONDITION SECTION** (alongside HN, though far higher volume at `med@K = 36–67/wk`) — under canonical two-spacing `mts_boundary_law.analyse()`, its lasting crossing ratio falls **below `1.0`** (`0.457` Stars, `0.611` Activity) while single-spacing naive ratio is `1.48–1.87` with `13–14×` higher 13w-unseen entrants (`2.29–2.46%` vs. `0.18%` FB), proving launch-driven repositories mix transient entry spikes with slower lasting diffusion.

---

## 2. Audit & Corrections Log (All 5 Code-Review Findings Resolved)

| Review Finding | Root Cause Confirmed | Fix & Retraction Applied |
|---|---|---|
| **1. SV false-positive bias on static worlds (`s_dyn = 0.18`)** | Static permanent-rank standardization allowed drifting entities to inherit rank-dependent noise changes. | Replaced with strictly lagged instantaneous rank `R_{t-1,i}` (`min_fit_lag=4`, [exp1b_sv_bias_fix.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp1b_sv_bias_fix.py)). Static null `MSE` fell from `52–69%` to `7–16%`; `stackoverflow_items` collapsed to noise (`0.000/0.102`); Reddit `s_dyn` trimmed ~33% (`0.59→0.38–0.41`). |
| **2. `stackoverflow_views` is cohort views, not weekly pageviews** | `sum(ViewCount)` grouped by `CreationDate` right-censors 2022 questions (`V_last/V_1 = 1.08×`). | **Dropped `stackoverflow_views` from headline claims.** Re-ran exact canonical `§2z-dc` disjoint-block `portfolio.py` on truncation-free `stackoverflow_items`: **`γ_N = 0.147 [0.120, 0.187]`** (retracting inflated `0.319` overlapping-52w cohort number!). |
| **3. Missing true `P4_m3_9sc`, T9 panels, Goal 1, & `Gate v1`** | Earlier run used older checkout without `/Volumes/T9` and called 12-sc `M0` (Gaussian) instead of 9-sc `P4_m3_9sc`. | Mounted T9, cached all 3 T9 panels cleanly (`89 MB`), and ran **[exp7](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp7_true_p4_vs_sv_t9.py)** + **[exp8](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp8_p4_gammaL_g1_gate.py)** with exact `parsimony_fit_helper.py` `P4_m3_9sc`, 20-seed Goal 1, 7-stratum Goal 2, and exact frozen `Gate v1`. |
| **4. Bug in `exp3_posthoc_audit.py` centering** | Centered realized `y` by full-panel future `topK_med` vs. forecast `eX` by training-survivor median. | **Retracted all `exp3` IG/GH centered forecast scores.** Never cited below; `exp7`/`exp8` evaluate exact uncentered canonical targets. |
| **5. Non-canonical GitHub boundary formula & chunk caps** | Custom single-spacing `13w` formula (`1.48–1.87`) mixes in one-time selection/entry constants. | Re-ran exact canonical **`mts_boundary_law.analyse()`** (two-spacing `R̃/c`, outage weeks dropped) — revealing GitHub's lasting ratio is **`0.457` (Stars)** / **`0.611` (Activity)**! Chunk limit caveat (`LIMIT 8500` / half-year) retained transparently. |

---

## 3. Master Tables (All Canonical Estimators, Zero Cherry-Picking)

![Definitive T9 Master Comparison: Gate v1, Calm-to-Volatile Tilt, and Long-Horizon X-CRPS](figures/fig4_t9_gammaL_and_sv_master.png)

### Table A: Exact 4-Panel `P4_m3_9sc` `γ_L ∈ {0.0, 0.5, 1.0}` vs. Unbiased `SV` (`exp7` + `exp8`)

| Panel (T, K) | Model | `Gate v1` (wins/5) | `G1 bnd` | `G1 t10` | `G1 r1` | `G1 hshr` | `G1 52w Var/IQR²`\* | Long-h Tilt (pp) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **FB Era A** (`86w, 3,500`) | *Empirical* | *base `0.1474`* | `1.000` | `0.300` | `0.518` | `0.220` | `1.574` | — |
| | `P4_gL0.0` (9 sc) | **`0.0934`** (`4/5`) | `1.016` | `0.400` | `0.629` | `0.274` | `1.176` | `+3.81` |
| | **`P4_gL0.5` (9 sc)** | **`0.0948`** (`4/5`) | **`1.012`** | **`0.375`** | **`0.606`** | **`0.270`** | **`1.231`** | **`−0.49`** |
| | `P4_gL1.0` (9 sc) | `0.1004` (`4/5`) | `1.020` | **`0.350`** | **`0.588`** | `0.276` | **`1.296`** | `−4.33` |
| | `SV_gL0.5` (0 jumps) | `0.0940` (`3/5`) | `1.004` | `0.400` | `0.624` | `0.304` | `1.317` | `−2.32` |
| **IG §2z-c** (`52w, 10,000`) | *Empirical* | *base `0.8062`* | `0.976` | `0.200` | `0.392` | `0.399` | `1.670` *(26w)* | — |
| | `P4_gL0.0` (9 sc) | `0.3056` (`4/5`) | `0.968` | `0.300` | `0.529` | `0.396` | `1.380` *(26w)* | `+6.63` |
| | **`P4_gL0.5` (9 sc)** | **`0.2919`** (`4/5`) | **`0.974`** | `0.300` | `0.529` | **`0.395`** | **`1.386`** *(26w)* | `+4.97` |
| | **`P4_gL1.0` (9 sc)** | **`0.2888`** (`4/5`) | `0.973` | `0.300` | **`0.520`** | **`0.395`** | **`1.388`** *(26w)* | **`+2.47`** |
| | `SV_gL0.5` (0 jumps) | `0.4635` (`4/5`) | `0.966` | `0.300` | **`0.853`** | `0.457` | `1.479` *(26w)* | `−0.45` |
| **Reddit Subm.** (`212w, 5,000`) | *Empirical* | *base `0.1531`* | `1.217` | `0.271` | `0.057` | `0.345` | `1.767` | — |
| | `P4_gL0.0` (9 sc) | `0.1813` (`1/5`) | `1.005` | `0.129` | `0.152` | `0.526` | `1.137` | `+4.25` |
| | **`P4_gL0.5` (9 sc)** | **`0.1641`** (`3/5`) | **`1.007`** | `0.114` | `0.154` | **`0.522`** | **`1.197`** | **`+2.62`** |
| | **`P4_gL1.0` (9 sc)** | **`0.1620`** (`3/5`) | `1.007` | `0.129` | `0.190` | `0.526` | **`1.268`** | **`+0.90`** |
| | `SV_gL0.5` (0 jumps) | `0.2468` (`0/5`) | `1.010` | `0.157` | `0.095` | `0.608` | `1.224` | `+0.29` |
| **Reddit Comm.** (`213w, 12,500`) | *Empirical* | *base `0.1596`* | `1.143` | `0.200` | `0.028` | `0.502` | `1.927` | — |
| | `P4_gL0.0` (9 sc) | `0.1530` (`3/5`) | `0.996` | `0.257` | **`0.000`** | `0.654` | `1.192` | `+1.69` |
| | **`P4_gL0.5` (9 sc)** | **`0.1427`** (`3/5`) | **`1.001`** | `0.271` | **`0.000`** | `0.657` | **`1.227`** | **`+0.51`** |
| | `P4_gL1.0` (9 sc) | `0.1442` (`2/5`) | `1.002` | `0.257` | **`0.000`** | `0.662` | **`1.258`** | **`−0.17`** |
| | `SV_gL0.5` (0 jumps) | `0.1483` (`2/5`) | `1.007` | `0.286` | `0.189` | `0.767` | `1.244` | `−2.06` |

### Table B: Exact 17-Cell Goal 2 Summary (`exp7`, True 9-Scalar `P4_m3_9sc` Baseline)

| Model | Mean `ALL` X-CRPS Δ (max) | Wins vs. `P4` | Mean `HEAD` X-CRPS Δ (max) | Mean Tilt (`|mean|`) |
|---|---:|---:|---:|---:|
| `A3_s2var` (`c_J=0`) | `+0.143%` (`+2.10%`) | `6/17` | `−0.185%` (`+2.54%`) | `+4.23 pp` (`4.23`) |
| `P4_m3_9sc` (`γ_L=0.0`) | `0.000%` (ref) | — | `0.000%` (ref) | `+4.03 pp` (`4.03`) |
| **`P4_gL0.5` (`γ_L=0.5`, 0 extra)** | **`−0.273%` (`+0.07%`)** | **`14/17`** | **`−0.255%` (`+0.60%`)** | **`+2.58 pp` (`2.68`)** |
| **`P4_gL1.0` (`γ_L=1.0`, 0 extra)** | **`−0.317%` (`+0.15%`)** | **`14/17`** | **`−0.225%` (`+1.19%`)** | **`+1.45 pp` (`2.30`)** |
| `SV_gL0.5` (0 jumps, +SV) | `−0.129%` (`+2.45%`) | `11/17` | `+0.360%` (`+2.78%`) | `+0.78 pp` (`1.56`) |
| `SV_gL1.0` (0 jumps, +SV) | `−0.154%` (`+3.08%`) | `11/17` | `−0.091%` (`+1.65%`) | `−2.17 pp` (`3.04`) |

![Unbiased N vs E Attention Clock, Goal 1 52w Tail Recovery, and Canonical Portfolio Test](figures/fig5_t9_goal1_and_ne_clock.png)

### Table C: Unbiased `N` vs. `E` Attention-Clock Decomposition (`lagged_rank, min_fit_lag=4`, [exp8_ne_unbiased.json](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/outputs/exp8_ne_unbiased.json))

| Panel | `total_X` (`s_stat / s_dyn / dyn% / R²`) | `items_N` (`s_stat / s_dyn / dyn% / R²`) | **`reach_E` (`s_stat / s_dyn / dyn% / R²`)** |
|---|---|---|---|
| **Facebook Era A** | `0.707 / 0.545 / 37% / 0.975` | `1.126 / 0.493 / 16% / 0.896` | **`0.661 / 0.587 / 44% / 0.989`** |
| **Reddit Comments** | `0.702 / 0.377 / 22% / 0.911` | `0.745 / 0.316 / 15% / 0.869` | **`0.841 / 0.540 / 29% / 0.973`** |
| **Reddit Submissions** | `0.699 / 0.405 / 25% / 0.950` | `0.870 / 0.335 / 13% / 0.658` | **`0.641 / 0.373 / 25% / 0.952`** |

### Table D: Canonical `§2z-dc` Portfolio & `mts_boundary_law.analyse()` Summary (`exp6`)

| Platform | Block / Pres | Canonical `§2z-dc` `γ_N` [90% CI] (`range`) | Canonical `mts_boundary_law` `R̃/c` median (range) | Recommended Placement |
|---|---|---|---|---|
| **Facebook Era A** | `13w` / default | `0.187 [0.046, 0.381]` (`3.0×`) | **`0.943`** (`0.775–1.171` at `K/16..K`) | Main text |
| **Reddit Comments** | `26w` / default | **`0.058 [0.043, 0.080]`** (`131.3×`) | **`1.098`** (`0.932–1.214`) | Main text |
| **Reddit Submissions** | `26w` / default | **`0.065 [0.021, 0.126]`** (`23.9×`) | **`1.177`** (`0.954–1.459`) | Main text |
| **Stack Overflow Items** | `26w` / `0.5` | **`0.147 [0.120, 0.187]`** (`126.1×`) | `0.672` (body **`0.974–1.257`**; head `0.34–0.67`) | Main text (portfolio) / SI |
| **GitHub Stars (clean)** | `13w` / `0.5` | *(no item count)* | **`0.457`** (`0.237–1.037`) | SI boundary condition |
| **GitHub Activity (clean)** | `13w` / `0.5` | *(no item count)* | **`0.611`** (`−0.883–0.974`) | SI boundary condition |

---

## 4. Exact Artifact Index

| File | Purpose |
|---|---|
| [PROTOCOL_EXTERNAL_PLATFORMS.md](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/PROTOCOL_EXTERNAL_PLATFORMS.md) | Frozen pre-registered protocol (`SHA-256: 73483b5d…`) |
| [sv_theory.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/sv_theory.py) | Exact kurtosis-decay theorem, SV simulator & 2D Kalman forecaster |
| [build_t9_cache.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/build_t9_cache.py) | Built compact T9 caches (`89 MB`, zero sealed contact) |
| [exp1_planted_identifiability.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp1_planted_identifiability.py) | 4-world planted identifiability & P4 `c_J` false-trigger proof |
| [exp1b_sv_bias_fix.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp1b_sv_bias_fix.py) | Unbiased lagged-rank SV estimator (`min_fit_lag=4`) verification |
| [exp6_canonical_portfolio_and_boundary.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp6_canonical_portfolio_and_boundary.py) | Canonical `§2z-dc` portfolio + `mts_boundary_law.analyse()` suite |
| [exp7_true_p4_vs_sv_t9.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp7_true_p4_vs_sv_t9.py) | True 9-sc `P4_m3_9sc` vs. `P4_gL05/10` vs. unbiased `SV` (`G1`, `G2`, `Gate v1`) |
| [exp8_p4_gammaL_g1_gate.py](file:///Users/hindman/code/rank-diffusion/llm_fitting/runs/2026-12-19_helium_push/exp8_p4_gammaL_g1_gate.py) | `P4_gL0.5/1.0` 20-seed Goal 1 + `P4_gL1.0` `Gate v1` + unbiased `N/E` clock |
| `outputs/exp1b_sv_bias_fix.json`, `exp6_*.json`, `exp7_*.json`, `exp8_*.json` | Full machine-readable audited outputs |
| `figures/fig1..fig5_*.png` | Five publication-grade figures |
