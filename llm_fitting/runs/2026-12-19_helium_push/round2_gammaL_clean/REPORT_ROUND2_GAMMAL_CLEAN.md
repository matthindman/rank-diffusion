# Council Round 2 Report (2026-12-19): Clean, Variance-Conserving, Fully Refit Thread A Test

**Verdict: `RETAIN P4_m3_9sc` (`γ_L = 0.0`). Close the fixed-`γ_L` branch without retuning.**  
Following the unanimous 3-lab Research Council consensus (**Astra 6.3 `32%`, Fable 5.2 `37%`, Gemini Neon `45%` — mean `38%`**, [COUNCIL_CONSENSUS_2026-12-19.md](../council_2026-12-19/COUNCIL_CONSENSUS_2026-12-19.md)), we repaired every evaluation defect and ran the locked 4-arm fully refit `γ_L` comparison across all 4 canonical Round 3 development panels (`facebook_a` with `spec_b=True`, `instagram_hm`, `reddit_submissions_long`, `reddit_comments_ext`).

**Once evaluated cleanly, Helium's `14/17` win headline disappears and all three `γ_L > 0` arms fail the council's pass rule.**

---

## 1. Evaluation Repairs Implemented (Zero Edits to Canonical Files)
All code lives in [run_round2_gammaL.py](run_round2_gammaL.py); `common_rankdiff.py`, `MODEL_STATUS.md`, `PROGRAM_STATE.md`, `paper/`, and package trees remain untouched:
- **Exact clipped-lognormal normalization `w_γ(v) = v^γ / E[v^γ]`** (eliminates the `6–10%` Jensen variance leak at `γ_L = 0.5`).
- **True constrained refit** propagating `w_γ` inside `_model_increment_ratio`, `σ_L0`, `jump_c`, `_closed_form_atlas_drift`, `_refine_drift_smooth`, `_volatility_posterior`, `filter_endpoints` (`qL`), `CommonState`, and `M=39` forecasts.
- **Locked 4 arms (all 9 scalars under P4 restriction):**
  - `P4`: `γ_L = 0.0`, `scale_jumps = False` (unchanged incumbent `P4_m3_9sc`).
  - `A1`: `γ_L = 1.0`, `scale_jumps = False` (diffusive only, full refit).
  - `A1J`: `γ_L = 1.0`, `scale_jumps = True` (true single multiplier: `√w_γ` on both diffusive `σ_L` and jump amplitude, `λ_J` fixed).
  - `A05`: `γ_L = 0.5`, `scale_jumps = False` (ablation benchmark, exact `w_0.5` norm).
- **Forecast-independent Goal 2 cohort** (zero `all(isfinite(fc))` filter; conditional-on-presence `X` uses `apply_absence=False`; censored `logR` and absence Brier use `apply_absence=True`). **Invariance check PASSED on 4/4 panels** (`P4` standalone == `P4` inside 4-arm suite).
- **Fair `M(M-1)` CRPS**, **exact `spec_b=True` on `facebook_a`**, **paired entity-level SEs**, **51-cell `|cov90 − 0.90|`**, **exact `Gate v1`** (5 origins, 20 reps, 2,000-draw bootstrap CI coverage, `w1`, paired split deltas vs. `P4`), and **20-seed Goal 1 scored against simulated permanent rank `pr_ord`** with IQR bands.
- **Note on prefix universe:** Uses the canonical Round 3 `panel_cache/*.npz` matrices (4K universe, identical to `round3_frozen_gate.py` / `parsimony_ablation_g1.py`) for exact apples-to-apples incumbent parity.

---

## 2. Master Scorecard (All 4 Flagship Panels)

### Table 1: 17-Cell & 51-Cell Aggregate Goal 2 Scorecard

| Arm | Mean `dX` (max, wins) | `HEAD dX` | Mean `dR` (max, wins) | 17-cell `cov90` | `tilt` (`|mean|`) | **51-cell `|cov90−0.90|`** | Verdict |
|---|---:|---:|---:|---:|---:|---:|---|
| **`P4` (`γ_L=0`, ref)** | `0.000%` | `0.000%` | `0.000%` | **`0.9006`** | `+3.26 pp` (`3.26`) | **`2.176 pp`** | **INCUMBENT** |
| **`A05` (`γ_L=0.5`, refit)** | `−0.117%` (`+0.326%`, `10/17`) | `−0.144%` | `−0.195%` (`+0.207%`, `12/17`) | `0.8964` | `+1.94 pp` (`2.43`) | `2.399 pp` *(worse)* | **FAIL** |
| **`A1` (`γ_L=1.0`, diff-only)** | `−0.180%` (`+0.342%`, `9/17`) | `−0.028%` | `−0.231%` (`+0.234%`, `12/17`) | `0.8883` | `+0.21 pp` (`2.76`) | **`2.724 pp`** *(+25% worse)* | **FAIL** |
| **`A1J` (`γ_L=1.0`, +jumps)** | **`+0.456%` (`+2.831%`, `7/17`)** | `+0.200%` | **`+0.498%` (`+3.202%`, `6/17`)** | `0.8750` | `−3.05 pp` (`3.75`) | **`2.952 pp`** *(+36% worse)* | **HARD FAIL** |

### Table 2: Per-Panel 51-Cell `|cov90 − 0.90|` (pp) & Exact `Gate v1`

| Panel (base Gate) | `P4` `|cov|` / Gate (`w_b`, `covCI`) | `A05` `|cov|` / Gate (`w_b`, `dP4±SE`) | `A1` `|cov|` / Gate (`w_b`, `dP4±SE`) | `A1J` `|cov|` / Gate (`w_b`, `dP4±SE`) |
|---|---|---|---|---|
| **`facebook_a`** (`0.1474`) | **`1.665`** / **`0.0803`** (`5/5`, `80%`) | `2.674` / `0.0876` (`4/5`, `+0.007±0.016`) | **`4.353`** / **`0.1099`** (`3/5`, `+0.030±0.015`) | **`4.353`** / **`0.1099`** (`3/5`, `+0.030±0.015`) |
| **`instagram_hm`** (`0.8690`) | **`2.188`** / **`0.3618`** (`4/5`, `80%`) | `2.465` / **`0.4100`** (`4/5`, `+0.048±0.029`) | `3.126` / `0.3712` (`4/5`, `+0.009±0.033`) | `3.126` / `0.3789` (`4/5`, `+0.017±0.037`) |
| **`reddit_submissions_long`** (`0.1649`) | `3.491` / `0.2046` (`1/5`, `60%`) | `3.270` / `0.1845` (`2/5`, `−0.020±0.007`) | **`2.757`** / **`0.1816`** (`1/5`, `−0.023±0.015`) | `2.792` / `0.1845` (`2/5`, `−0.020±0.018`) |
| **`reddit_comments_ext`** (`0.1581`) | `1.263` / `0.1540` (`2/5`, `60%`) | `1.266` / `0.1485` (`2/5`, `−0.006±0.011`) | **`1.148`** / `0.1469` (`2/5`, `−0.007±0.012`) | `1.887` / **`0.1361`** (`4/5`, `−0.018±0.020`) |

### Table 3: Step 1 Cross-Period Diagnostic & Full-Panel `s_L0 / c_J` Refit Rebalancing

| Panel | Early `log v̂` → Late `log e²_long` slope [90% CI] | Legacy `fit_gamma_L` (`nb_v`) | `P4`: `s_L0 / c_J` | `A05`: `s_L0 / c_J` | `A1/A1J`: `s_L0 / c_J` |
|---|---:|---:|---:|---:|---:|
| **`facebook_a`** | **`0.774 [0.722, 0.823]`** | `0.000` (`16`) | `0.0775 / 0.3503` | `0.0883 / 0.2423` | `0.1070 /` **`0.0000`** |
| **`instagram_hm`** | **`0.950 [0.891, 1.006]`** | `0.000` (`19`) | `0.0200 / 0.2495` | `0.0200 / 0.2495` | `0.0200 / 0.2495` |
| **`reddit_submissions_long`** | **`1.138 [1.094, 1.184]`** | **`0.917`** (`39`) | `0.0586 / 0.1793` | `0.0574 / 0.1973` | `0.0634 / 0.1370` |
| **`reddit_comments_ext`** | **`1.069 [1.048, 1.090]`** | **`1.000`** (`39`) | `0.0467 / 0.1955` | `0.0254 / 0.3597` | `0.0254 / 0.3597` |

### Table 4: Goal 1 (20 Paired Seeds, Simulated `pr_ord`, Median `[IQR]`)

| Panel | Metric | Empirical | `P4` (`γ_L=0`) | `A05` (`γ_L=0.5`) | `A1` (`γ_L=1.0`, diff) | `A1J` (`γ_L=1.0`, +j) |
|---|---|---:|---:|---:|---:|---:|
| **`facebook_a`** | `t10` / `viqr_52` | `0.537` / `1.546` | **`0.535 [0.500,0.565]`** / `1.172` | `0.605 [0.543,0.639]` / `1.206` | **`0.702 [0.646,0.731]`** / **`1.392`** (`+59%`) | `0.702` / `1.392` |
| **`instagram_hm`** | `hshr` / `viqr_26` | `0.626` / `1.707` | `0.616 [0.612,0.620]` / `1.387` | `0.616` / `1.394` | `0.616` / `1.397` (`+3%`) | **`0.624`** / **`1.472`** (`+26%`) |
| **`reddit_submissions_long`** | `r1` / `viqr_52` | `0.075` / `2.545` | `0.435 [0.298,0.559]` / `1.166` | `0.425` / `1.230` | **`0.387 [0.306,0.487]`** / `1.296` (`+9%`) | `0.401` / **`1.428`** (`+19%`) |
| **`reddit_comments_ext`** | `r1` / `viqr_52` | `0.043` / `1.977` | `0.000 [0.000,0.048]` / `1.186` | `0.000` / `1.276` | `0.000` / `1.286` (`+13%`) | **`0.144 [0.057,0.286]`** / **`1.468`** (`+36%`) |

*(Note: `hshr` and `t10` use the exact raw weekly top-`K/16` share and `min(26, T//4)`-week turnover in `g1_metrics_sim_prord`, matching Empirical and all 4 simulated arms identically.)*

---

## 3. Why All Three `γ_L > 0` Arms Failed — Three Clean Scientific Lessons

1. **Rare permanent jumps (`c_J`) do NOT scale with `v_i^{1/2}` (`A1J` is decisively falsified).** Scaling jumps destroys `reddit_comments_ext` at all 5 horizons (up to **`+2.831 ± 0.075%`**, **`+37.7 SE` worse** at `h=52`, `vol_low` crashes to `0.804`, `tilt = −10.66 pp`) and `reddit_submissions_long` at `h=52` (**`+1.397 ± 0.145%`**, `+9.6 SE` worse).
2. **Even diffusive-only `γ_L > 0` (`A1`, `A05`) is unstable across platforms and loses on `P4`'s strongest panel.**
   - On `reddit_submissions_long`, `A1` crushes `P4` (`h=13..52`: **`−0.89%` to `−1.09%`, `14–16.5 SE`**, `15-cell |cov|` `3.49→2.76 pp`, `Gate` `0.205→0.182`).
   - On `facebook_a`, refitting `γ_L = 1.0` **zeroes out `c_J` (`0.3503 → 0.0000`)**, causing `vol_low` `cov90` to collapse **`0.909 → 0.805`**, `12-cell |cov|` to explode `1.665 → 4.353 pp`, `Gate` to worsen `0.0803 → 0.1099`, and `t10` to jump `0.535 → 0.702`.
   - On `reddit_comments_ext` (our largest panel, `50K` subreddits), **refitting `γ_L` collapses `s_L0` (`0.0467 → 0.0254`) and doubles `c_J` (`0.1955 → 0.3597`)**, making **every `γ_L > 0` arm lose `X-CRPS` at ALL 5 horizons** (`A1`: `+0.07%` to `+0.27%`, `A05`: `+0.11%` to `+0.33%`).
3. **Resolving the apparent paradox (`Step 1 slope = 0.77–1.14` vs. `FB/RC` failure):** Early `v̂_i` genuinely predicts later long-horizon variance on all 4 panels (4-for-4, CIs far above `0`!), **but imposing a *static* `γ_L` into the current `s_L0 / c_J` moment-splitting estimator over-extrapolates calm entities at long horizons (`FB h=26`!) and destabilizes the discrete jump split (`FB` `c_J → 0`, `RC` `c_J` doubles).**

---

## 4. Side Check Resolved: Stack Overflow Exact Poisson Adjustment
Reconciling Astra (`0.135`) vs. Gemini Neon (`~0.11`) on `stackoverflow_items` (`52w` blocks 1–2):
- Saved `exp6` strata raw `γ_N = 0.1474` → exact `2/mean_items` Poisson-adjusted: **`0.1346`** (matches Astra!).
- Direct entity-level raw `γ_N = 0.1315` → exact `(1/n₁ + 1/n₂)` Poisson-adjusted: **`0.1253`**.
- Bottom 3 strata (`86.5%` of tags) stay flat (`0.2141 → 0.2026 → 0.1965` after subtraction).

---

## 5. Final Program Recommendation
Per the council's pre-committed stop rule: **Retain 9-scalar `P4_m3_9sc` (`γ_L = 0.0`) as the canonical incumbent and close the fixed-`γ_L` branch for the paper without further retuning.** Note the **Step 1 empirical fact (`slope = 0.77–1.14`)** and **clean `A1J` falsification** as strong evidence that *if* this line is ever revisited in a future paper, it requires a **bounded/mean-reverting volatility law decoupled from the `s_L0 / c_J` jump split**, not a static `γ_L` scalar on `P4`.

**Artifacts:** `outputs/round2_{facebook_a,instagram_hm,reddit_submissions_long,reddit_comments_ext}.json`
