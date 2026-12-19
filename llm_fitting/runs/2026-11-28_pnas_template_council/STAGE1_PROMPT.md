# Stage 1 Blind Research Council Prompt: PNAS Template & `\skel` Outline for the 9-Scalar `rank-diffusion` Core Paper

**Date:** 2026-11-28  
**Council Member Role:** Independent blind architect (Stage 1 of 2-stage 3-model Research Council: Opus 5.5, Astra 6.2, Gemini Neon). Do **not** inspect or reference any other council member's files in `llm_fitting/runs/2026-11-28_pnas_template_council/`.  
**Mode:** Read-only design & architecture. Return your complete proposal in Markdown (do NOT edit repository files).

---

## 1. Mission & Non-Negotiable Constraints

We are designing a **new PNAS Research Report LaTeX template (`pnas-new.cls`) and detailed paragraph-by-paragraph outline** (plus a companion **SI Appendix outline**) for the `rank-diffusion` core paper. Our aim is to build the strongest possible PNAS architecture that excites editors and reviewers across **computational social science, statistical physics, and quantitative media studies**.

### 1.1 Hard Scientific & Scope Constraints
1. **Core Model Spine — The 9-Scalar Reduced Grammar (`P4_m3_9sc`):**
   - Center the paper on the **9-scalar reduced Common Rank-Diffusion model (`P4_m3_9sc`: 7 dynamical + 2 absence scalars)**, making the rigorous empirical argument via the **14-arm parsimony & mechanism ablation cliff** (`12 → 9 → 8 → 6`, plus `A2_svol0`, `A3_s2var`, and pure closed-form `C2_9sc_pure_param`) that **9 scalars is the minimal complete grammar of digital attention dynamics without model collapse**.
   - Situate `P4_m3_9sc` transparently alongside: (a) the 12-scalar Round 6 parent (`M0_R6` / `Common-S2`), (b) the legacy ~500-parameter knot benchmark (`Model A`), (c) the pure analytical 9-scalar SDE with zero non-parametric tables (`C2_9sc_pure_param`), and (d) the optional 14–15-scalar asymmetry comparator (`Common-S3`: persistent drift + fading positive surges) that captures Reddit's decline asymmetry and 52-week head share-shift direction.
2. **Core Substantive Findings:**
   - Anchor the paper in the five vetted cross-platform substantive findings from `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` plus the Round 10A Screen S3 additive `N/E` attribution & incremental volume-retention result (`llm_fitting/runs/2026-11-25_common_model/round10_council/ROUND10A_REPORT.md`):
     1. *Macro-stability vs. micro-churn & heavy-tailed lasting change* (overtaking exits 96–99% FB/Reddit, 76%+22% IG; crossing ratio 0.94 [0.86, 1.04]; `Var/IQR² = 1.6×–2.3×` at 52w; typical-movement calibration starves exits by 29–68%; dropping jump scale `A3_s2var` blows up Reddit Comments head CRPS +6.81% and drops head `cov90` −6.7 pp).
     2. *Size does not protect* (weak diversification on Reddit: $\gamma_N = 0.065\text{–}0.078$, $\gamma_E = 0.042\text{–}0.120$ vs. 0.50 independent items and 0.15–0.20 firms; setting lasting size-exponent $\beta = 0$ in `P4_m3_9sc` loses zero predictive power (`-0.01%` mean X-CRPS); flatter ladder geometry at the head raises head-vs-body turnover by `+0.061` [0.031, 0.091] on Submissions, explaining why the top turns over fastest on FB and Reddit Comments).
     3. *Individual volatility heterogeneity & rank-dependent short-run turbulence* (within fixed permanent-rank tiers, volatile vs. quiet thirds differ `2.85×–3.85×` in next-half weekly variance across all 4 panels, split-half `r = 0.62–0.68` vs. count-noise placebo `0.00–0.04`, `r = 0.24–0.32` with 13–52w forecast miss size; removing `s_vol` (`A2_svol0`) increases mean CRPS `+3.26%` and quiet-endpoint CRPS up to `+19.43%`; meanwhile, tying $b_\xi = b_{\text{obs}} = b_T$ works seamlessly, whereas setting $b_T = 0$ (`P5_homog_8sc`) triggers a sharp cliff: Reddit rank-1 churn jumps 3–6×, departures halve, outer/high-vol CRPS & `cov90` fail).
     4. *Platform regimes: Reddit decline asymmetry vs. Meta reach dynamics* (on Reddit, large declines persist ~3× more strongly above the homogeneous null than large gains: $D = +0.132$ `[+0.08, +0.19]` Comments, $+0.222$ `[+0.15, +0.28]` Submissions, positive at all 6 origins, surviving cluster bootstraps & collapse exclusion; 64–72% of $D$ lives in item volume $N$; holding total 4-week gain, prior size, volatility, and rank constant, volume-driven gains retain better over the next 4 weeks on BOTH Reddit panels `partial r = +0.080 / +0.073` vs. shuffle 95th pct `+0.023`, exact null on FB `+0.008` and IG `+0.021`; matched-date 86w FB shows zero drift / excess reversion $z \approx -5$; lasting variance runs through $E$ (`63–74%`) and Meta positive `m12` (`92–100%+` in $E$) on single-producer Meta pages vs. $N$ (`65–77%`) on multi-contributor Reddit communities; transparent reporting of Instagram's opposite-sign $D = -0.087$ and unidentified drift at $T = 52$; sign-preserving time-permutation null rules out a hidden Markov decline state).
     5. *Rank ≠ concentration & the forecasting boundary* (`r/AskReddit` #1 in 209/213w while share fell `11.3% → 4.9%`; `r/memes` #1 in 196/212w while share fell `7.0% → 1.8%`; Submissions re-selected top-78 share fell `50.2% → 34.0%`, newcomers replacing `36%` vs `~100%` stationary, outside stationary forecast band `[49.0%, 64.2%]`, driven entirely by item volume `22.4% → 8.7%` while relative karma/post rose `2.25× → 3.92×`; uncertainty intervals are far more predictable than long-run direction, and closer aggregate variogram fits (`R9-E` two-exponential) lost 14/17 individual CRPS cells).
3. **Data Scope, Sealed-Data Firewall & Future-Proof Modularity:**
   - Cover **ONLY the 4 DEVELOPMENT panels**: `facebook_a` (86w, $K=3,500$, Era A, Spec-B daily floor), `instagram_hm` (52w, $K=10,000$, §2z-c query-censored apparatus — *never* raw Instagram), `reddit_comments_ext` (213w, $K=12,500$), and `reddit_submissions_long` (212w, $K=5,000$).
   - **NEVER touch, inspect, or cite values from SEALED/EXPOSURE-UNKNOWN datasets** (`llm_fitting/SEALED_PATHS.json`, `llm_fitting/EXPOSURE_LEDGER.md`).
   - Do **NOT** write sections for Wikipedia or YouTube — **but** design all tables, figures, macro registries (`KEY NUMBERS`), and narrative structure so that adding **YouTube**, **Wikipedia**, or **Reddit 2023–24** later is a clean plug-and-play drop-in (e.g., platform-as-row/column modularity, platform-agnostic theoretical architecture, clean slot in Discussion/outlook).
   - Be epistemically rigorous: label development-data evaluations honestly (rolling-origin development evaluations with full-period 4K candidate universes and Era A Spec-B floor; never claim true held-out confirmation yet; uphold every "Claim We Explicitly Refuse to Make" from `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` and binding reviewer language from `MODEL_STATUS.md`).
4. **STRICT ANTI-AI-PROSE RULE & `\begin{skel}...\end{skel}` REQUIREMENT:**
   - **DO NOT write the paper's body prose anywhere** — including Abstract and Significance Statement! PNAS screens with Pangram and the human author will write 100% of body prose.
   - **What you MAY write directly:** Candidate paper titles, section & subsection headings, LaTeX display equations, table shells/headers/verified numeric cells, figure plans & concise structural figure captions, word budgets, and `KEY NUMBERS` macro lists.
   - **How EVERY body paragraph (including Abstract and Significance Statement) MUST be structured:** Using the `\begin{skel}...\end{skel}` drafting environment borrowed from the author's YouTube manuscript (`/Users/hindman/Documents/GitHub/youtube-attention-manuscript/main.tex` — terse, gray, sans-serif bulleted scaffold, toggleable via `\skeltrue` / `\skelfalse`). Every planned paragraph must specify telegraphic, non-prose bullets for:
     - **JOB:** Rhetorical/analytical job of the paragraph (1 telegraphic line)
     - **CLAIMS:** Specific claims tagged `[Observed]`, `[Model-based]`, `[Ablation]`, `[Development]`
     - **NUMBERS & SOURCES:** Exact verified numbers with file/section pointers (e.g., `PARSIMONY §3`, `SUBSTANTIVE §2`, `ROUND10A §2`, `SYNTHESIS §4.2–4.3`, `MODEL_STATUS §2z-ea`)
     - **CITES:** Exact BibTeX keys from `paper/references.bib` (plus any `[ADD BIB]` recommendations)
     - **CAVEATS / REFUSED CLAIMS:** Exact scope boundaries, hedges, or pitfalls to avoid
     - **TRANSITION:** Bridge to the next paragraph

---

## 2. Repository Files to Inspect (Read-Only)

Use your read-only tools (`Read`, `Glob`, `Grep`) to inspect the exact files below if you need numbers, details, or BibTeX keys beyond the compact digest in §3:
1. `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` (5 vetted stylized facts, evidence tables, refused claims)
2. `llm_fitting/runs/2026-11-25_common_model/round10_council/PARSIMONY_ABLATION_REPORT.md` (Round 10B 14-arm ablation cliff: `M0_R6`, `P1–P6`, `A1–A3`, `A5–A6`, `C1–C2`)
3. `llm_fitting/runs/2026-11-25_common_model/round10_council/ROUND10A_REPORT.md` (5-screen diagnostic battery S1–S5B, Screen S3 `N/E` attribution & incremental volume retention)
4. `llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md` (Rounds 1–9 equations, exact Gate v1, Goal 1, Goal 2 17-cell tables, dead-end registry)
5. `llm_fitting/runs/2026-10-20_v5_revision/MEMO_PNAS_POLICY_opus-5.5.md` (PNAS single-anonymous review, self-citation of Hindman 2018 ch. 5, Pangram, AI disclosure & code-plotted figures)
6. `llm_fitting/runs/2026-10-19_literature_and_design_reviews/REPORT_T3_opus-5.5.md` and `REPORT_T3_gpt-6-astra.md` (empirical analyses of 31 local PNAS exemplar papers)
7. `paper/pnas_outline_v2.tex`, `paper/pnas_draft.tex` (first 120 lines for `pnas-new.cls` layout/sidebar fixes), `paper/references.bib`
8. Do **NOT** read any sealed paths listed in `llm_fitting/SEALED_PATHS.json`.

---

## 3. Verified Fact & Exemplar Digest (Quick Reference)

### 3.1 PNAS Official Policies & Revealed Editorial Preferences
- **Format & Length:** `pnas-new.cls` (`v1.47`, `pnasresearcharticle`), preferred 6 pp (~4,000 words, 4 figures, ~50 refs), max 12 pp. Among the 31 local PNAS modeling exemplars (`REPORT_T3`), median is **9 pages** (closest papers 6–12 pp: Juul 6, Kawakatsu 7, Mori 7, Hendrick 8, Sireci 11, George 11, Mallmin 12), median **4 main figures** (13–14 of 31 have exactly 4), Significance Statement median **116 words** (limit 50–120, stakes-first, readable by an undergrad outside the field, distinct from Abstract), Abstract median **211 words** (limit 250; closest exemplars carry 0–4 quantitative anchors, active voice, zero unsupported causal bridges).
- **Revealed Structural Norms (`REPORT_T3` across 31 exemplars):**
  - Unheaded Introduction (29/31), ending in "Here we..." preview.
  - Results headings: declarative claim-sentences in the closest stochastic-model exemplars (George, Mallmin, Sireci, Gagler) or sharp evaluative/topical phrases; **0/31 use "What/Where/How" headings or "How..." titles**.
  - Fig. 1 includes a schematic in 18/31 exemplars (teaches reader the phenomenon + mechanism immediately).
  - Rivals & ablations organized **by inference** right beside the data (Sireci, George, Xue, Juul), then assembled in Discussion (600–1,300 words in exemplars; never end Discussion on procedural caveats—close on a forward outlook).
  - Active first person ("we show/find/test", median 14 per 1,000 words); crisp sentences (~27 words median, separate claim sentence from caveat sentence); plain vocabulary defined at first use (avoid undefined jargon like "ladder", "worlds", "slide").
  - **Dual classification** steers handling editors (10/31 papers; e.g., Social Sciences + Applied Mathematics as in Juul & Ugander 2021, or Applied Mathematics / Economic Sciences).
  - **Single-anonymous review & AI policy (`MEMO_PNAS_POLICY`):** Cite Hindman (2018) *The Internet Trap* ch. 5 openly in neutral numbered style (no novelty/priority claims like "for the first time"); disclose AI coding/analysis/review assistants by exact model/version in Materials & Methods, explicitly state figures are rendered by deterministic plotting code (matplotlib) with zero generative AI imagery, and affirm full human authorship of prose (Pangram compliance).
- **Additional Web-Verified PNAS Exemplars (beyond the 31 local exemplars):**
  - **Gelastopoulos, Sage, & van de Rijt (2025), *PNAS* 122(23): e2408163122** ("Reinforcement generates systematic differences without heterogeneity"): directly pits intrinsic heterogeneity against stochastic reinforcement in generating inequality.
  - **Sun, Caccioli, & Livan (2023), *PNAS* 120(34): e2305196120** ("Ranking mobility and impact inequality in early academic careers"): 4 main figs + 1 table + 25 SI figs, stochastic rank-transition model showing lock-in at top/bottom academic strata ("Academic Great Gatsby Curve") — a crisp foil for digital attention, where the top turns over *fastest*!
  - **Peng, Romero, & Horvát (2022), *PNAS* 119(25): e2119086119** ("Dynamics of cross-platform attention to retracted papers"): cross-platform collective attention across digital ecosystems.
  - **Gleeson et al. (2014), *PNAS* 111(29): 10411–10415** ("A simple generative model of collective online behavior", already in `references.bib`).

### 3.2 Key Quantitative Anchors (Verified — Always Cross-Check Against Source Reports)
- **The 9-Scalar Reduced Grammar (`P4_m3_9sc`, `PARSIMONY_ABLATION_REPORT`):**
  - 5 modules, 9 free scalars ($1+1+4+1+2 = 9$), dropping 3 from Round 6 `M0_R6` (12 sc): $\lambda_{\text{exit}} = 0$, $\beta = 0$, $b_\xi = b_{\text{obs}} = b_T$.
    1. Persistent Core (1): $\sigma_L$ (scale-invariant smooth weekly lasting volatility, $\beta=0$)
    2. Rare Permanent Jumps (1): $c_J$ (jump variance at fixed $\lambda_J = 0.02/\text{wk}$, rank scaling inherited from $b_T$, capped at rank $K$)
    3. Short-Run Turbulence (4): $\phi, a_\xi, a_{\text{obs}}, b_T$ (passing AR(1), 1-week burst noise / Spec-B floor, one shared rank-noise slope)
    4. Individual Volatility Heterogeneity (1): $s_{\text{vol}}$ (persistent entity multiplier $v_i$, split-half identified, $E[v_i]=1$)
    5. Intermittent Absence (2): $a_{\text{abs}}, b_{\text{abs}}$ (logit non-terminal absence vs. log permanent rank)
  - **14-Arm Complexity Cliff (119 stratum × horizon Goal 2 cells + 20-seed Goal 1):**
    - `M0_R6` (12 sc): ref; exact frozen `Gate v1` = FB `0.089`, IG `0.306`, Comm `0.113`, Subm `0.178` (vs. 500-param `Model A`: `0.103 / 0.257 / 0.123 / 0.188`; persistence: `0.147 / 0.869 / 0.158 / 0.165`); Goal 2 `logR CRPS` & fair head Brier beat `rank_bin` 17/17; `Kalman MAE` beats `EWMA` 15–16/17; `cov90` `0.88–0.91` FB/IG/Comm, `0.92–0.94` Subm.
    - `P4_m3_9sc` (9 sc): Mean X-CRPS Δ = **`-0.01%`** vs. `M0_R6` (FB `-0.37%`, IG `-0.83%`, RS `-0.11%` / Head `-3.83%`, RC h=52 `+0.45%`); max rank-stratum Δ `+0.89%`, max vol-stratum Δ `+0.84%`, max `|Δcov90| = 0.014`; **PASSES Astra noninferiority on 119/119 cells**; preserves Goal 1 boundaries `0.996–1.024`, top-10 turnover, departure decomposition (IG `72/27` vs EMP `76/22`; caveat: IG `r1` rises `0.618 → 0.775` vs EMP `0.392`).
    - `P5_homog_8sc` (8 sc, drop $b_T$): **CLIFF — FAILS BOTH.** RC `r1` `0.000 → 0.179` (EMP `0.028`), RC `dep` halves `0.0127 → 0.0069`, RS `r1` `0.100 → 0.254` (EMP `0.057`), RS `dep` `0.0126 → 0.0050`; RC h=52 X-CRPS `+1.97%` (`+2.57%` outer, `+3.21%` high-vol, `cov90 = 0.847`); IG outer `cov90 = 0.849`.
    - `P6_minimal_6sc` (6 sc, drop absence): IG returning departures `26.5% → 0.0%`, IG total `dep` `0.0594` vs EMP `0.1382`.
    - `A2_svol0` (11 sc, drop $s_{\text{vol}}$): **FAILS.** Mean X-CRPS `+3.26%`, max all `+7.03%`, quiet-endpoint (`vol_low`) CRPS **`+19.43%`** (RS h=1) and `+11.06%` (RC h=1), quiet `cov90 = 0.985`.
    - `A3_s2var` (11 sc, drop $c_J$): **FAILS IN STRATA.** Aggregate `+0.20%` hides RC h=52 Head CRPS **`+6.81%`** (UB `+11.71%`), head `cov90` drops `-6.7 pp` (`0.854`), IG `r1` `0.618 → 0.814`.
    - `C2_9sc_pure_param` (9 sc, pure closed-form Atlas drift + Gaussian innovations, ZERO non-parametric tables): Goal 2 mean X-CRPS **`-0.19%`** (IG `-1.10%`, RC `-0.88%`, RS `-1.06%` / Head `-5.14%`), passes 119/119 Goal 2 cells! Goal 1 trade-off: drops RC `dep` `0.0127 → 0.0074` (EMP `0.0159`) and RS `dep` `0.0126 → 0.0099` (EMP `0.0123`), showing *exactly* what the 6-step drift refinement buys (long-run macro boundary accuracy) vs. what the pure 9-scalar SDE delivers (100% of forecasting power).
    - `Common-S3` (14–15 sc, opt-in asymmetry comparator): adds rank-scaled fading positive surges ($\lambda_s, \mu_s, \text{hl}_s$ from $\kappa_3, \kappa_5$) + persistent drift ($\sigma_d$, $\text{hl}_d = 52$w from gapped covariance); reproduces Reddit persistence ($\rho = +0.104/+0.088$ vs `+0.145/+0.155`), out-of-moment asymmetry ($D = +0.149/+0.163$ vs `+0.132/+0.222`), 10-decile hook, and Submissions 52w head share-shift correlation (`+0.81` vs `S2`'s `-0.44`), while revealing remaining limits (leverage `0.89` vs `1.11–1.13`; Instagram opposite-sign $D = -0.087$).

---

## 4. Required Output Format for Stage 1

Produce a comprehensive, sharp, editorially opinionated Markdown blueprint with these **8 numbered sections**:

1. **Editorial Strategy, Classification & Exemplar Rationale** (PNAS classification, target editors, exact page/word/figure/table budget, how specific exemplars from the 31 local + 4 web exemplars shape your choices).
2. **Candidate Paper Titles (4–5 ranked options)** with one recommended primary title and rationale (no "How..." titles; scope-accurate across the 4 development panels).
3. **Core Argument & Model-Spine Strategy** (how to center `P4_m3_9sc` via the 14-arm ablation cliff + `C2_9sc_pure_param`, integrate `Common-S3` and the 5 substantive findings cleanly, and guarantee drop-in modularity for future YouTube/Wikipedia additions).
4. **Main-Text Display-Item Plan (Figures & Tables)** (exact panel-by-panel design for every main figure and main table, including Fig. 1 schematic/puzzle design, draft structural captions, and future-platform extensibility).
5. **Main-Text Equations Plan** (exact LaTeX display equations for Main Text vs. SI, with plain-English interpretive scaffolding plan).
6. **Complete Paragraph-by-Paragraph `\begin{skel}...\end{skel}` Blueprint** for the entire Main Text:
   - Significance Statement (1 `\begin{skel}` block, target 100–115 words)
   - Abstract (1 `\begin{skel}` block, target 200–220 words)
   - Unheaded Introduction (paragraph-by-paragraph `\begin{skel}` blocks + section word budget)
   - Results (every subsection with proposed claim-oriented heading + word budget + paragraph-by-paragraph `\begin{skel}` blocks)
   - Discussion (paragraph-by-paragraph `\begin{skel}` blocks + word budget, ending on outlook)
   - Materials and Methods (subsection/paragraph `\begin{skel}` blocks + word budget, including mandatory PNAS AI disclosure & data availability)
   - **REMINDER: ZERO PROSE. Every body paragraph MUST be telegraphic `\begin{skel}` bullets (`JOB`, `CLAIMS`, `NUMBERS & SOURCES`, `CITES`, `CAVEATS`, `TRANSITION`).**
7. **Companion SI Appendix Blueprint (`pnas_si_template_9sc.tex`)** (explicit Main Text vs. SI routing table + SI section-by-section `\begin{skel}` outline + SI tables/figures manifest).
8. **Top 5 PNAS Board / Referee Objections & Architectural Pre-Emptions** (explicitly mapping each objection to the exact paragraph, table row, or panel that neutralizes it).
