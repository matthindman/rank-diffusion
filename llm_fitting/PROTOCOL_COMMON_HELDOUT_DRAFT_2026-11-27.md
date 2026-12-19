# DRAFT Pre-Registered Held-Out Confirmation Protocol: Common Rank-Diffusion Model (`Common-S2` / `Common-S3`)

**Status:** **DRAFT — AWAITING OWNER APPROVAL & COMMIT BEFORE ANY SEALED DATA CONTACT**  
**Date:** 2026-11-27  
**Supersedes / complements:** `llm_fitting/BRIDGE_PROTOCOL_V3_DRAFT_2026-10-18.md` (retains bridge-specific `P1–P8` hypotheses and adds the unified `Common-S2` / `Common-S3` cross-platform protocol).  
**Frozen Code Target:** `llm_fitting/common_rankdiff.py` at commit `fdaf0be` (Round 6 Champion, validated by Round 10A Council Screens S1–S5).  
**Strict Sealed-Data Rule (`AGENTS.md`):** Zero files inside `llm_fitting/SEALED_PATHS.json` may be opened at value level until (1) the owner approves and commits this protocol, (2) an end-to-end synthetic rehearsal passes on origin-safe runners, and (3) the owner explicitly authorizes opening the named dataset in conversation.

---

## 1. Frozen Model Triad (Zero Post-Unseal Tuning or Amendment)

All three models run strictly from `llm_fitting/common_rankdiff.py` (commit `fdaf0be`) with zero platform-name switches, zero score tuning, and origin-safe inputs (within each rolling origin `T0`, universe membership, permanent ranks, centering `med_K`, and parameters use **strictly** `[:T0]` — correcting the development-cache full-period universe caveat):

1. **Primary Model — `Common-S2` (`scale_moment="meta"`, `asymmetry=False`, 11–12 free scalars):** Smooth all-rank Atlas balancing drift, size-dependent lasting diffusion + rare Gaussian jump split (`λ_J = 0.02/wk` convention, capped at rank $K$, active iff `gap_share > 0.20`), AR(1) passing swings, observation noise, persistent entity volatility (`s_vol`), intermittent absence vs. bottom-buffer exit, and Astra R4 conditional-median volatility filtering.
2. **Stated Asymmetry Comparator — `Common-S3` (`scale_moment="meta"`, `asymmetry=True`, 14–15 free scalars):** Replaces symmetric jumps with capped-exponential positive fading surges (`κ_3, κ_5`) + ~1-year persistent entity drift (`σ_d`, fixed `hl_d = 52w`, active iff `T ≥ 75` and positive net gapped covariance).
3. **Smooth-Diffusion Ablation — `Common-S2-var` (`scale_moment="variance"`, `asymmetry=False`, 11 free scalars):** Identical to `Common-S2` with rare jump splitting disabled, isolating the core-vs-tail trade-off on unseen platforms.
4. **Reference Baselines:** Historical-mobility ("persistence"), rank-bin climatology, train-tuned `EWMA`, `no_change`, and `zero_share_shift`.

---

## 2. Sequential Unsealing Order & Non-Amendment Rule

Datasets are unsealed strictly **one at a time** in the fixed order below. Results from an earlier dataset **never** modify code, thresholds, or predictions for later datasets:

1. **Stage H1 — Reddit 2023–24 Bridge (`SEALED`, WD drive):** First held-out confirmation, testing temporal generalization on the same ecosystem *outside both COVID-19 (2020) and July 2021*.
2. **Stage H2 — YouTube Channels (`SEALED / UNACQUIRED`):** First unseen single-producer creator-feed ecosystem (intake must establish comparable weekly item counts $C$ and total activity $X$, or test is declared unadjudicated).
3. **Stage H3 — Wikipedia Pageviews (`/Volumes/T9`, pilot month currently `EXPOSURE UNKNOWN`):** Requires an explicit exposure audit establishing a verified untouched calendar window of sufficient length (`T ≥ 75` weeks for drift power) before value-level opening.

---

## 3. Pre-Registered Quantitative & Sign Predictions

### A. Predictive Benchmarks (All Eligible Held-Out Panels)
- **Exact Frozen `Gate v1`** (5 origins × 20 reps, 2,000 bootstraps, origin-safe inputs): `Common-S2` beats historical-mobility persistence on ≥ 50% of origins on every panel with `T ≥ 75` and no secular collapse; paired 90% CIs reported per panel.
- **Goal 2 Common-Cohort Forecast (`M = 39`, exact `[x_(2), x_(38)]`):**
  - `Common-S2` beats `rank_bin` climatology on `logR CRPS` and `fair head Brier` in **≥ 85% of platform-horizon cells** (`h ∈ {1, 4, 13, 26, 52}` as supported by panel length).
  - `Common-S2` beats train-tuned `EWMA` on analytical `Kalman MAE` in **≥ 75% of cells**.
  - Exact 90% interval coverage lies in **`[0.86, 0.94]`** on all stationary panels.
- **Goal 1 Aggregate Structure (20 paired seeds):** `Common-S2` boundary crossing ratio within **`[0.90, 1.10]`**, finite arithmetic head shares (zero blowups), and crossing share of exits within `±10 pp` of empirical.

### B. Substantive Cross-Platform Hypothesis Tests (Zero Added Scalars)

| Dataset | Test ID | Exact Pre-Registered Hypothesis & Pass Criterion |
|---|---|---|
| **Reddit 2023–24 Bridge** | **H1-P5** | **Decline asymmetry outside both 2020 & July 2021:** Faller-minus-riser $D > 0$ (50-cluster 90% CI strictly above `0`) on both Comments and Submissions, with `Common-S3` predicting `D > 0` and `ρ > 0` out of moment. |
| **Reddit 2023–24 Bridge** | **H1-NE** | **Item-volume dominance & conditional retention:** Exact additive `D_N / D ≥ 0.50` (`D_N - 0.5D` positive) on both ladders, AND residual 4-week `ΔN` (controlling for `ΔX`, prior level, volatility, permanent rank) predicts next 4-week `ΔX` above the 95th percentile of matched within-calendar identity shuffles. |
| **Reddit 2023–24 Bridge** | **H1-Vol** | **Persistent volatility temperament & weak diversification:** Within-rank volatile-third ÷ quiet-third next-half weekly variance `≥ 2.0×` (Poisson null `≤ 0.10`), and portfolio exponents $\gamma_N, \gamma_E \le 0.20$ (far below independent `0.50`). |
| **Reddit 2023–24 Bridge** | **H1-Head** | **Stationary vs. secular concentration check:** Report whether re-selected head share stabilizes inside `Common-S2`'s 90% out-of-period band or continues compressing, decomposed via `head share = item share × relative karma/item`. |
| **YouTube** | **H2-Prod** | **Single-producer reach dominance:** Where intake provides comparable weekly video count $C$ and views/engagement $X$, per-item reach $E$ carries **> 50%** of lasting variance (`σ_L²(E) > σ_L²(N)`), `m12_E > 0` accounts for `> 50%` of positive `m12`, and residual `ΔN` fails to beat the shuffle null (matching Meta single-producer pages rather than Reddit communities). |
| **YouTube** | **H2-Core** | **Shared backbone:** Heavy tails persist at `h = 13–52w` (`Var/IQR² > 1.3`), and within-rank volatile vs. quiet thirds differ by `≥ 2.0×` in next-half weekly variance. |
| **Wikipedia** | **H3-Drift** | **Event-driven attention without community drift:** On an audited untouched window with `T ≥ 75` weeks, estimated persistent drift $\hat{\sigma}_d$ is weak or zero (`< 0.005/wk`, below Reddit's `~0.009/wk`), and `Common-S2` matches or beats `Common-S3` on `Gate v1` and `X CRPS`. |
| **Wikipedia** | **H3-Core** | **Shared backbone:** Crossing-dominated exits (`≥ 85%` active below $K$ or returning within 13w), heavy tails persisting to `h = 13–52w`, and persistent short-run volatility temperament (`≥ 2.0×`). |

---

## 4. Pre-Release Checklist (Required Before Unsealing Any Dataset)

1. Owner reviews and approves this protocol (and specifies any adjustments to `H1–H3` thresholds or intake definitions).
2. Build and commit an **origin-safe confirmation runner** (no full-panel universe lookahead, no full-era noise-floor lookahead), verified via a full **end-to-end synthetic rehearsal** passing `scripts/health_check.sh`.
3. Freeze commit hash in `llm_fitting/MODEL_STATUS.md` and `llm_fitting/EXPOSURE_LEDGER.md`.
4. Owner explicitly authorizes unsealing **one named dataset at a time** in conversation.
