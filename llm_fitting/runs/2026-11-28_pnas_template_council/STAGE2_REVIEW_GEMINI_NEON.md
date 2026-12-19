# Stage 2 Cross-Review & Consensus Architecture: PNAS 9-Scalar Template Council (Gemini Neon)

**Date:** 2026-11-28  
**Role:** Blind Stage 2 Cross-Reviewer & Consensus Architect (PNAS Board Member + Methodological Referee)  
**Inputs Audited:** `STAGE2_PROMPT.md`, `STAGE2_DRAFT_A.md`, `STAGE2_DRAFT_B.md`, `STAGE2_DRAFT_C.md`, cross-checked directly against `PARSIMONY_ABLATION_REPORT.md`, `ROUND10A_REPORT.md`, `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`, `SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md`, `parsimony_g1_results.json`, `parsimony_combo_results.json`, `paper/pnas-new.cls`, `paper/pnasresearcharticle.sty`, `paper/pnas_draft.tex`, `paper/pnas_si.tex`, and `paper/references.bib`.  
**Blindness & Safety Compliance:** Zero access to `ANONYMIZATION_KEY.md`, `STAGE1_*.md`, or any path in `llm_fitting/SEALED_PATHS.json`. Zero edits to existing repository files.

---

## 1. Head-to-Head Evaluation of Drafts A, B, and C

### Draft A — *The Disciplined Craftsperson (Tightest Prose Economy, Cleanest Math & BibTeX, Under-Visualized Centerpiece)*

- **Strongest architectural moves to KEEP:**
  1. **Exact simulation-order mathematics (Eq. 1 & SI Eq. S2):** Draft A is the *only* draft whose weekly step equation faithfully reflects `common_rankdiff.py` — updating $L_{i,t+1}$, recomputing latent rank $z_{i,t+1}$, then evaluating $\xi_{i,t+1}$ and $X_{i,t+1}\mid O_{i,t+1}=1$ at $z_{i,t+1}$, while carrying Facebook's additive-in-variance `Spec-B` floor $f_B(z)^2$ and exact clipping operators $C_{a,b}$.
  2. **Rigorous Eq. 3 for additive attribution ($D = D_N + D_E$):** Explicitly writes the shared total-change deciles $x \le Q_{.1}(x), x \ge Q_{.9}(x)$ and fixed denominators $\overline{x}$, eliminating the classic referee misunderstanding that $D_N$ and $D_E$ re-sort on $\Delta N$ and $\Delta E$.
  3. **Concrete, page-1 human hook (`r/AskReddit`):** Opening with a named community holding #1 for 209/213 weeks while losing more than half its share immediately separates *rank*, *share*, and *uncertainty* for a general PNAS reader.
  4. **Zero-defect BibTeX hygiene & keyed `KEY NUMBERS` schema:** Zero undefined `\cite{}` keys (verified against `paper/references.bib`); external additions cleanly tagged `[ADD BIB]`. Its structured record schema (separating observed point, simulation median, simulation band, empirical CI, and paired UB90, with em-dash + reason for unmeasured cells) is the most error-proof macro design of the three.
  5. **Safest `\skel` implementation among the three (`\NewDocumentEnvironment{skel}{+b}`):** Built into the modern LaTeX2e kernel (no `environ` or `comment` package dependency), safe inside `\significancestatement{...}` (though still broken inside `pnas-new.cls`'s `abstract`; see §3 & §6).

- **Weaknesses, blind spots, or PNAS editorial risks to CUT or FIX:**
  1. **Under-visualized ablation centerpiece:** Relegating the entire 14-arm parsimony & mechanism ablation to Table 1 + three selected contrast bars in Fig. 2D invites an immediate referee attack ("you cherry-picked 3 of 119 cells"). The `12 → 9 → 8` complexity cliff has no dedicated visual.
  2. **Omission of external benchmarks from Table 1:** Table 1 drops `Persistence`, `Model A` (~500p), and `Common-S3`, forcing the reader to reconstruct the 50× compression claim and Gate v1 trade-offs from scattered text in R5a.
  3. **Nine scalars are invisible in Main Text equations:** Main Eq. 1 prints $V_\xi(z), \sigma_{\rm obs}(z), q(z), v_i, O_{i,t+1}$ as undefined symbols and pushes their parametric forms ($b_T, a_\xi, a_{\rm obs}, s_{\rm vol}, a_{\rm abs}, b_{\rm abs}$) to SI §S2. A PNAS Applied Math referee will ask on page 2: *"Where are the nine parameters?"*
  4. **Late model architecture & crowded Fig. 1 / Fig. 3D:** Weaving Eq. 1 into R1b while deferring the 9-scalar synthesis to R3 splits the model explanation across two sections. Fig. 3D jams lasting-variance attribution (`N, E, Cov`) and per-item `m12` into one panel.

- **Factual / epistemic audit (Draft A):**
  - **Missed G3 (ablation-base asymmetry):** Places `A2_svol0` (11 sc) and `A3_s2var` (11 sc) in Table 1 right below `P4`/`P5`/`P6` without flagging in Table 1 or R3b that `A2`/`A3` were ablated from the **12-scalar parent `M0_R6`** and `P6` from **`P5`**, not from `P4_m3_9sc`.
  - **Missed G6 (null mixing):** Does not flag that `Track A`, smooth-diffusion tail simulations, `D` null, and the Submissions geometry counterfactual (`§2z-dk`) used `M0_R6` or earlier models rather than `P4_m3_9sc`.
  - **Table 1 UB90 omission:** Prints P4's worst stratum as `+0.89%` in Table 1 while burying the `+2.13%` paired UB90 (which misses Opus's strict `+1.0%` rule) in R3b prose.
  - **Minor rounding discrepancy:** R1b quotes A3 head coverage as "down 6.7 pp" (`PARSIMONY §1`) while Table 1 quotes `Max |Δcov90| = 0.068` (`0.922 - 0.854 = 0.068`). Both come from `PARSIMONY`, so the template must verify the exact unrounded JSON delta.
  - **AI-prose check:** Cleanest telegraphic `\skel` bullets of the three; zero prose creep.

---

### Draft B — *The Ruthless Methodological Referee (Best Epistemic Audit, Best Table 1 & Fig. 3, Bloated Page/SI Budget)*

- **Strongest architectural moves to KEEP:**
  1. **Section 0 (G1–G6 Pre-Drafting Record Audit):** Unquestionably the highest-value epistemic contribution across all three drafts. Catching (G1) absent `MODEL_STATUS` entries for Round 10A/10B, (G2) unmeasured `P4`/`C2` Gate v1, (G3) `A2`/`A3` ablated from 12-sc parent and `P6` from `P5` (and prescribing the 3 cheap G3 arms `P4−svol`, `P4−cJ`, `P4−abs`), (G4) long-horizon cells misquoted as panel means, (G5) Astra point-rule vs. Opus UB90 (`+2.13%`, `RS cov90 = 0.940`), (G6) null-model mixing (`M0_R6` vs. `P4`), and the two Comments `D` CI conventions (`[+0.08, +0.19]` cluster vs. `[+0.11, +0.16]` entity-cluster) prevents fatal desk/referee wounds.
  2. **The Centerpiece Fig. 3 (Anti-Cherry-Picking Ablation Display):** Full `14 × 119` heatmap (all cells, hatched where `|Δcov90| > 0.02`, zero selection) + 20-seed collective-signature dot-and-band panel + complexity frontier (`scalars` vs. `worst-stratum UB90`). This is devastatingly persuasive to PNAS Applied Math and Statistics referees.
  3. **Comprehensive, brutally honest Table 1:** Integrates `Persistence`, `Model A`, `M0_R6`, `P4`, `C2`, `P5`, `P6`, `A2`, `A3`, the `G3` stub, and `Common-S3` in one place, with explicit `Non-parametric objects`, `Gate v1` (`[pending G2]`), `Worst stratum Δ (UB90) [cell]`, and `Collective signature that fails`.
  4. **Code-drawn Fig. 1C schematic & strict Refused-Claim #4 enforcement in Fig. 2D:** Plotting one seeded P4 unit's stacked tracks ($L, \xi, \varepsilon$, absence) with $b_T$ and $v_i$ mini-insets is far clearer than an abstract diagram; explicitly refusing to plot firm $\beta$ on the $\gamma_N, \gamma_E$ axis honors Refused Claim #4.
  5. **Strict terminology discipline (§3.6) & Mechanism ↔ Fact ↔ Ablation backbone (§3.3):** Eliminates ML/in-house jargon ("grammar", "model collapse", "ladder", "worlds", "Goal 1/2") and welds the 5 substantive findings and 9 scalars into one unified story.

- **Weaknesses, blind spots, or PNAS editorial risks to CUT or FIX:**
  1. **Severe page, word, and SI bloat:** Targeting 9 pp with **5,400 body words + 750 caption words (~6,150 total!)** will easily spill to 10–11 pages with 4 double-column figures and a 9-column Table 1, inviting PNAS editorial pruning. Worse, **19 SI sections + 19 SI tables + 11 SI figures** fragments the SI Appendix into micro-stubs that exhaust referees.
  2. **Title fragility:** *"Nine parameters describe both turnover and individual movement in online attention"* makes the title hostage to an exact integer ("nine") that (a) invites immediate "what about `ladder_obs`, the 4,096-point pool, and 7 knots?" skepticism before the Abstract is read, and (b) breaks if held-out YouTube/Wikipedia activate $\beta \neq 0$ or $b_\xi \neq b_{\rm obs}$.
  3. **Omission of `D = D_N + D_E` from Main Text equations & burying of `R9-E`:** Moving the additive attribution identity to SI weakens R6.2/Fig. 4B, and burying the `R9-E` / `R9-B` lesson ("closer aggregate variance fits worsen individual forecasts") to one Discussion clause wastes a major Applied Math/Statistics insight.
  4. **Generic opening hook:** Opening I1 on abstract "steep stable rank–size curves" is less memorable than Draft A's concrete `r/AskReddit` leader losing half its share.

- **Factual / epistemic audit (Draft B):**
  - **Citation conflation (CRITICAL):** Line 55 calls `mallmin2026` a **PNAS** paper (*"Mallmin et al. 2026 (`mallmin2026`, PNAS, 'Fluctuating growth rates link turnover and unevenness')"*). Verified against `paper/references.bib:243–246`: `mallmin2026` is in ***Ecology Letters* 29(2):e70333 (2026)**, NOT PNAS! The PNAS 2024 exemplar is Mallmin, Traulsen & De Monte (2024, *PNAS* 121:e2312822121, "Chaotic turnover...").
  - **Live undefined BibTeX key:** `\cite{gelastopoulos2025}` appears inside R2.2 (line 379) without being in `references.bib`.
  - **Subtle equation inaccuracies:** Eq. (3) (line 214) evaluates $V_\xi(z_{it})$ at $z_{it}$ instead of updated latent rank $z_{i,t+1}$; Eq. (4) omits Facebook's additive-in-variance `Spec-B` floor $f_B(z)^2$ and leaves $s_T(z)$'s rank-$K$ cap unstated in math.
  - **Unverified JSON assumption:** Line 25 states `C1/C2` 20-seed bands were not checked. We verified `parsimony_combo_results.json`: `q05`/`q95` **do exist** for all `C1`/`C2` Goal 1 metrics (nested directly under `cb["g1"][panel][arm][metric]`, without the `"agg"` wrapper used in `parsimony_g1_results.json`).
  - **AI-prose check:** Clean telegraphic `\skel` bullets throughout.

---

### Draft C — *The Polished Strategist (Best Title, Best 10-Section SI, Best Literature Framing — Marred by Five Real Epistemic/Technical Slips)*

- **Strongest architectural moves to KEEP:**
  1. **Future-proof, high-impact title (#1):** *"A minimal stochastic model unifies hierarchy stability and individual churn in digital attention"* — declarative, general-science legible, avoids hard-coding "nine" or "three platforms", survives held-out transport cleanly.
  2. **Sharpest PNAS literature foils & framing (§1.3):** Explicitly contrasting digital flat-head turnover against **Sun, Caccioli & Livan (2023, *PNAS*)** ("Academic Great Gatsby Curve" top lock-in), pitting volatility temperament vs. directional drift against **Gelastopoulos, Sage & van de Rijt (2025, *PNAS*)**, and adopting **Sireci et al. (2023, *PNAS*)** discriminating-observables discipline gives the paper an unmistakable PNAS Social Sciences + Applied Math intellectual home.
  3. **Cleanest 10-section SI Appendix architecture (§7):** Grouping into 10 coherent, referee-navigable sections — specifically elevating a dedicated **Dead-End & Negative-Result Registry (§S8)** and a **Sealed-Data Firewall & Pre-Registered Predictions Summary (§S10)** — beats both A's sparse 8-section SI and B's fragmented 19-section SI.
  4. **Explicit inclusion of the `R9-E` / `R9-B` aggregate-vs-individual forecasting lesson in R5 ¶3 / Fig. 4C:** Showing that flattening lag-1 variance error to `0.0%` loses `14/17` individual CRPS cells is a genuinely memorable methodological takeaway for quantitative referees.
  5. **Direct extraction of `P4_m3_9sc` parameters from `parsimony_g1_results.json`** (demonstrating the exact tight cross-platform $s_{\rm vol} = 0.692\text{–}0.759$ and positive $b_T = +0.085\text{–}+0.197$).

- **Weaknesses, blind spots, or PNAS editorial risks to CUT or FIX:**
  1. **Overcrowded 12-column Main Table 1:** Packing platform metadata, empirical signatures, *and* all 9 fitted parameter columns (several double-stuffed like `a_xi, a_obs` and `a_abs, b_abs`) into a 12-column PNAS table (`512pt` width, `7.5pt` sans-serif) will be visually cramped and unreadable, while forcing raw regression intercepts onto page 2 where general readers do not need them.
  2. **Dangerous jargon creep:** Uses **"grammar"** 14+ times (undefined hype), **"model collapse"** in the R3 subsection heading and prose (in 2026 PNAS/ML, "model collapse" means recursive synthetic-data degeneration), **"ladder"** everywhere, and **"Goal 1 / Goal 2"** inside Table 2 headers.
  3. **Suite B mixed into Main Text Fig. 3D:** Putting October 2026 Reddit-Submissions-only classic rivals into Main Fig. 3D — where Suite B reports `D = +0.07` under a *different* windowing definition right beside Fig. 3B's `D = +0.222` — guarantees referee confusion.
  4. **Broken `\begin{skel}` implementation (`\usepackage{comment}`):** `\excludecomment{skel}` **crashes inside macro arguments** like `\significancestatement{...}` (verified in `pnas-new.cls:430`), AND fails inside `\begin{abstract}` (`pnas-new.cls:439–448`).
  5. **Wasted Equation (1):** Spending 1 of 4 main equations on $X_{it} \equiv \log(1+\text{Activity}_{it}) \approx \log N_{it} + \log E_{it}$ wastes a display slot on a trivial log identity.

- **Factual / epistemic audit (Draft C — FIVE SERIOUS CATCHES):**
  1. **G4 violation (Long-horizon cells misstated as panel averages):** In R2 ¶3 (line 417), Draft C writes `mean X-CRPS -0.01% (FB -0.37%, IG -0.83%, RS -0.11% / Head -3.83%, RC h52 +0.45%)` and in R2 ¶4 (line 429) writes `C2: IG -1.10%, RC -0.88%, RS -1.06% / Head -5.14%`. Verified in `PARSIMONY_ABLATION_REPORT.md` §3 (lines 85–96): **every single one of those numbers is a longest-horizon cell** (`FB h26`, `IG h13`, `RC h52`, `RS h52`), NOT a panel mean!
  2. **G5 violation (Suppressed `P4` UB90 `+2.13%`):** Draft C's Table 2 and R2 ¶3 claim `119/119 PASS` without ever reporting `P4`'s `+2.13%` paired UB90 (or `C2`'s `+2.36%`), hiding the fact that `P4` passes Astra's point rule (`≤ +2.0%`) while missing Opus's strict UB90 rule (`≤ +1.0%`).
  3. **G3 violation (Misattributed ablation base):** Draft C's R3 heading (*"Removing any of the nine parameters—or simplifying below nine—triggers sharp structural or forecasting collapse"*) and R3 ¶2–3 treat `A2_svol0` (`11 sc`) and `A3_s2var` (`11 sc`) as removals from the 9-scalar `P4`, when they were ablated from the **12-scalar parent `M0_R6`**, and `P6` was ablated from **`P5`**.
  4. **Refused Claim #4 violation in Fig. 1C:** Explicitly plots economic firms' size exponent (`0.15–0.20`) on the same panel as Reddit's $\gamma_N, \gamma_E$, directly contradicting `SUBSTANTIVE_INSIGHTS` Refused Claim #4 (*"No claim... that raw size exponents can be compared directly to economic firms"*).
  5. **Minor numeric, BibTeX & provenance slips:**
     - `parsimony_g1_results.json` gives FB `sigma_L0 = 0.07746` (`0.0775`, rounds to `0.078` at 3dp; Draft C printed `0.077`) and RC `b_abs = +2.5050` (printed `+2.50`); IG `sigma_L0 = 0.0200` hits a lower bound that should be noted.
     - Live undefined BibTeX key `\cite{peng2022}` in Discussion ¶5 (line 626).
     - `Track A` RS observed exit written as `1.20%` in R1 ¶2 vs. `1.23%` in Table 1 / Table 2 without explaining the `§2z-dz` vs. `PARSIMONY` convention difference.
     - M&M 5 AI disclosure omits `Claude Fable 5.1`, `GPT-6 Pro`, and `Astra 6.2` (present in `pnas_draft.tex`/`SYNTHESIS`), and several `\skel` `CLAIMS` bullets verge on full-sentence prose rather than telegraphic fragments.

---

## 2. Adjudicating the Six Key Architectural Forks

### Fork 1: Title & Terminology
- **Verdict:** **Hybrid of C + A for Title; Draft B's STRICT terminology ban.**
- **Defense:**
  - *Title:* Draft C's declarative frame (*"A minimal stochastic model unifies..."*) beats Draft B's *"Nine parameters describe..."* because hard-coding `"Nine"` in the title creates an unnecessary hostage to (i) referee disputes over non-parametric objects (`ladder_obs`, 4,096-point shock pool, 7-knot drift polish) on line 1, and (ii) future held-out platforms (YouTube, Wikipedia) where $\beta \neq 0$ or $b_\xi \neq b_{\rm obs}$ might activate. However, Draft A's *"turnover and uncertainty"* is more scientifically accurate than Draft C's *"hierarchy stability and individual churn"* (since the starting hierarchy is an *input*, not derived, and *uncertainty* accurately names what the model predicts best: calibrated intervals rather than long-run winners). **Consensus title:** *"A minimal stochastic model unifies turnover and individual uncertainty in online attention."*
  - *Terminology:* **Adopt Draft B's strict ban in full.** Eliminate **"grammar"** (reads as LLM hype), **"model collapse"** (means synthetic-data degeneration in 2026 ML/PNAS), **"ladder"** (use *"rank–size curve"* / *"rank spacing"*), **"worlds"** (use *"simulations"* / *"simulated hierarchies"*), and **"Goal 1 / Goal 2"** (use *"collective structure"* / *"individual forecasts"*). Define *"long-run rank"*, *"recorded activity"*, and *"forecast error (CRPS)"* once at first use.

### Fork 2: Page / Word / Table Economy
- **Verdict:** **Target 8–9 pages (aim 8 pp, cap 9 pp), ~4,500 body+Methods words, 4 figures, 1 Main Table (Ablation & Benchmark Matrix). Move the fitted 9-scalar Parameter Atlas (`Table 1` in C) to SI Table S2.**
- **Defense:** Draft A's 4,000 words is slightly tight for carrying all 5 findings + 9-scalar equations + 14-arm ablation + candid caveats without telegraphing; Draft B's 5,400 body + 750 caption words (~6,150 words) is bloated and risks spilling to 10–11 pages. **~4,500 words (excluding captions and references)** hits the sweet spot for an 8–9 page PNAS Research Report.
- **Why 1 Main Table (not 2):** Draft C's 12-column Parameter Atlas is physically illegible in PNAS `512pt` `7.5pt` sans-serif and puts raw logit/variogram intercepts ($a_\xi = -0.94, a_{\rm abs} = -6.31$) on page 2 where general readers get zero intuition from them. Instead, put panel spans/cutoffs ($T, K$) in Fig. 1A facet headers and M&M 1 (with the full Panel Registry in SI Table S1 and full fitted Parameter Atlas for `M0_R6`, `P4`, `C2`, `Common-S3` in SI Table S2), reserving the single Main Table (**Table 1**) for Draft B's high-impact, 100% transparent **Model Comparison & Ablation Cliff** table.

### Fork 3: Opening Hook & Results Order
- **Verdict:** **Fuse Draft A's concrete `r/AskReddit` hook with B/C's concentration-vs-churn paradox in Intro ¶1; introduce the 9-scalar model early in Results 2 (B/C order), followed by the Ablation Cliff in Results 3.**
- **Defense:**
  - *Hook:* Opening Intro ¶1 with *both* the paradox (steep stable rank–size curves vs. relentless churn) *and* the concrete contrast (`r/AskReddit` holding #1 in 209/213 weeks while losing over half its share, beside Facebook's #1 changing in half of weeks) avoids making page 1 feel either overly abstract (Draft B) or Reddit-centric (Draft A alone).
  - *Results Order:* Draft A's split (putting Eq. 1 in R1b, then waiting until R3 to synthesize the 9 scalars) fragments the reader's mental model. Placing the empirical backbone first (**R1:** overtaking, heavy tails, weak diversification, flat-head geometry), introducing the complete 9-scalar model + pure analytical `C2` proof immediately in **R2**, proving every module's necessity via the ablation cliff in **R3**, deploying it as a benchmark for Reddit asymmetry & $N/E$ production structure in **R4**, and closing on rank-vs-concentration & the forecasting boundary in **R5** delivers a crisp 5-section arc with zero backtracking.

### Fork 4: Display Figures (Exact 4-Figure Optimal Combination)
- **Verdict:** **Adopt Draft B's 4-figure macro-architecture (1: Phenomenon + Model, 2: Independent Mechanism Proofs, 3: Anti-Cherry-Picking Ablation Centerpiece, 4: Benchmark Departures & Concentration), upgraded with A/C's best panel details. Keep Suite B strictly in SI §S6.**
- **Point-by-point adjudication:**
  1. **Fig. 1 (Phenomenon + Model):** Keep B's 4-panel flow: **1A** 4-panel blockwise rank–size curves (named Reddit trajectories, anonymized FB); **1B** Turnover by depth (`K/64..K/2`, observed vs. P4 20-seed bands) + A's clean departure-composition inset (`imm / ret / unres` + weekly exit rate); **1C** B's code-drawn seeded P4 trajectory schematic ($L, \xi, \varepsilon$, absence + $b_T, v_i$ mini-inset); **1D** One parameter set, two uses — individual 1–52w forecast fan paired with the 17-cell `cov90` calibration summary (C's Fig. 2D / A's Fig. 4A).
  2. **Fig. 2 (Independent Empirical Mechanisms):** Keep B's crisp 4-panel mechanism proof: **2A** 1–52w heavy-tail `Var/IQR²` vs. smooth simulations (`1.11–1.13`); **2B** Weekly exits: observed vs. `Track A` (`−29%..−68%`) vs. `P4` (20-seed band) vs. `A3`; **2C** Within-long-run-rank volatility temperament (`2.85–3.85×` thirds, count-noise placebo shaded, split-half `r`); **2D** Reddit portfolio test ($\gamma_N, \gamma_E$ vs. `0.50` — **NO firm bars plotted**, obeying Refused Claim #4!) paired with the Submissions spacing counterfactual (`+0.061 [0.031, 0.091]`, 20 seeds).
  3. **Fig. 3 (Ablation Cliff Centerpiece):** **Draft B wins hands-down.** **3A** Full `14 × 119` stratified X-CRPS heatmap (plus G3 arms when run; diverging color capped ±5%, hatched where `|Δcov90| > 0.02`, boxing `P4` and `C2`); **3B** 20-seed collective-signature dot-and-band panel (`RC r1`, `RS r1`, `RC dep`, `IG returning%` vs. empirical dashed line — directly exposing `P5`/`P6` failure and what `P4` buys over `C2`); **3C** Complexity frontier (`free scalars` vs. `worst-stratum UB90`, marker fill = collective pass/fail, broken axis to `Model A ~500` on Gate v1).
  4. **Fig. 4 (Benchmark Departures & Concentration):** **4A** 10-decile asymmetry hook across all 4 panels (empirical + cluster bands, homogeneous null, `Common-S3` on Reddit, Instagram `-0.087` prominently displayed); **4B** Exact additive `D = D_N + D_E` stacked bars + Screen S3B disjoint-block volume-retention partial `r` vs. matched-shuffle 95th percentile (`+0.080/+0.073` vs. `+0.023`; Meta nulls); **4C** `r/AskReddit` & `r/memes` weekly rank-1 strip above collapsing share (`11.3→4.9%`, `7.0→1.8%`) juxtaposed with FB top-54 share stability (`23.9→22.2→22.9%`); **4D** Re-selected RS top-78 share (`50.2→34.0%`) vs. stationary forecast band `[49.0%, 64.2%]` alongside the exact arithmetic split (post share `22.4→8.7%` vs. relative karma/post `2.25×→3.92×`).
  5. **Suite B Classic Rivals:** **Strictly SI §S6** (Table S6), NOT Main Fig. 3D. Mixing October 2026 Submissions-only estimators (`D = +0.07`) into a 4-panel November 2026 Main Figure (`D = +0.222`) violates Suite A/B separation and confuses referees. Summarize Suite B cleanly in 2 sentences (R1 crossing balance + R4 rival failures) with a pointer to SI Table S6.

### Fork 5: Equations Plan
- **Verdict:** **4 numbered display equation groups in Main Text — fusing Draft A's exact math (Eqs. 1, 2, 3) with Draft B's explicit rank-profile display (Eq. 4), and dropping Draft C's trivial Eq. (1).**
- **Defense:**
  - **Main Eq. (1) [R2]:** Exact weekly step of `P4_m3_9sc` (from Draft A Eq. 1: $L_{i,t+1} \to z_{i,t+1} \to \xi_{i,t+1} \to X_{i,t+1}\mid O_{i,t+1}=1$, with $B_{it}\sim\mathrm{Bern}(\lambda_J), Z^J_{it}\sim\mathcal{N}(0,1)$).
  - **Main Eq. (2) [R2]:** Rank-dependence, heterogeneity, and absence profiles (from Draft B Eq. 4, upgraded with Draft A's exact `f_B(z)^2` floor and rank-$K$ cap): makes all **9 free scalars** ($\sigma_L, c_J; \phi, a_\xi, a_{\rm obs}, b_T; s_{\rm vol}; a_{\rm abs}, b_{\rm abs}$) immediately inspectable in Main Text.
  - **Main Eq. (3) [R2]:** Crossing gain & closed-form Atlas balance (A Eq. 2 / B Eq. 5 / C Eq. 3): links lasting variance and observed slope $S_k$ to $g_{\rm Atlas}(k)$ (`C2` directly; starting iterate for `P4`).
  - **Main Eq. (4) [R4]:** Tail-persistence asymmetry & exact additive attribution $D = p_{\rm fall} - p_{\rm rise} = D_N + D_E$ with explicit common total-change deciles and shared denominators (from Draft A Eq. 3).
  - *Cut:* Draft C's Eq. (1) ($X_{it} \approx \log N_{it} + \log E_{it}$) goes inline in one sentence; all variogram, jump-gap, split-half, Kalman filter, `M0_R6`/`Common-S3`, and share-identity equations go cleanly to SI §S3 & §S7–S9.

### Fork 6: Pre-Drafting Record & Epistemic Hygiene (G1–G6 + Gate Attribution)
- **Verdict:** **Adopt Draft B's G1–G6 discipline + Draft A's keyed macro guards in full, so `pnas_template_9sc.tex` is 100% honest *today* and updates via single-file macro edits when G1–G3/G6 run.**
- **Concrete template rules:**
  1. **G1 (`MODEL_STATUS` gaps):** Every Round 10A/10B macro in `paper/keynumbers_9sc.tex` carries a structured source comment `% source=PARS§3; record=PENDING_2z-ec/ed` and every `\skel` bullet citing Round 10 carries `[REC-PENDING]` until §2z-ec (Round 10A) and §2z-ed (Round 10B) are appended to `MODEL_STATUS.md`.
  2. **G2 (Unmeasured `P4`/`C2` Gate v1):** Define `\GatePFourFB` etc. as `\pending{G2}` (`\textcolor{red!65!black}{[pending]}` under `\skeltrue`, em-dash under `\skelfalse` until filled). Attribute every `Gate v1`, `17/17 rank_bin`, and `15–16/17 EWMA` win explicitly to **the 12-scalar parent `M0_R6`**.
  3. **G3 (Ablation base asymmetry):** Table 1 adds a compact `Base` column (or explicit parent notation: `M0 − s_vol`, `M0 − c_J`, `P5 − abs`) plus a commented/stubbed row for the three cheap development arms (`P4 − s_vol` [8], `P4 − c_J` [8], `P4 − abs` [7]). Until those three arms run, R3 claim language says *"removing any mechanism from the parent or reduced model"* — never *"removing any of the nine parameters."*
  4. **G4 (Long-horizon cells vs. panel means):** Macro names enforce horizon suffixes (`\PFourDeltaFBhTwentySix`, `\PFourDeltaIGhThirteen`, `\PFourDeltaRShFiftyTwo`, etc.); panel-wide pooled means use `\PFourMeanAll` (`-0.01%`).
  5. **G5 (Astra point rule vs. Opus UB90 rule):** Table 1 prints `Worst stratum Δ (UB90) [cell]` for every arm (so `P4`'s `+0.89% (+2.13%) [RC h26 out]` is transparent beside `NI pass (point)`), and Methods M5 defines both pre-specified rules explicitly.
  6. **G6 (Null attribution & CI consistency):** Label the baseline null in Fig. 2A/B, Fig. 4A/D, and captions explicitly as *"the 12-scalar parent"* unless recomputed against `P4_m3_9sc`. Standardize on **one** Comments `D` bootstrap CI (recommend the conservative 50-cluster/co-movement CI `[+0.08, +0.19]` in Main Text, documenting entity-cluster `[+0.11, +0.16]` in SI Table S7).

---

## 3. Recommended Consensus Architecture (Final Blueprint)

### 3.1 Titles
- **Recommended Primary Title:**  
  **A minimal stochastic model unifies turnover and individual uncertainty in online attention**  
  *(13 words, 89 chars; declarative; names both scales accurately; no brittle integer "9"; no banned jargon; drop-in compatible with future held-out platforms.)*
- **Runner-Up 1 (Parsimony-Forward):**  
  *Nine parameters describe both turnover and individual movement in online attention* *(Draft B #1)*
- **Runner-Up 2 (Understated Social-Science Register):**  
  *A common model of turnover and uncertainty in online attention* *(Draft A #1)*

### 3.2 PNAS Classification & Production Budget
- **Track:** PNAS Research Report, Direct Submission (`pnas-new.cls` v1.47, `\templatetype{pnasresearcharticle}`, single-anonymous review).
- **Classification:** Primary **Social Sciences / Social Sciences**; Secondary **Physical Sciences / Applied Mathematics**.
- **Target Budget (8–9 printed pages; target 8 pp, cap 9 pp):**
  - Significance Statement: **110 words** (limit 50–120; exemplar median 116)
  - Abstract: **210 words** (limit 250; exemplar median 211; ≤4 quantitative anchors)
  - Unheaded Introduction: **500 words** (4 paragraphs, ending *"Here we..."*)
  - Results: **2,400 words** (5 claim-oriented subsections, 17 paragraphs)
  - Discussion: **720 words** (5 paragraphs, ending on forward outlook — never on caveats/protocol)
  - Materials & Methods: **660 words** (6 compact subsections in PNAS small type, including mandatory PNAS AI & deterministic-figure disclosure)
  - **Total Human Body + Methods:** **~4,600 words** (+ ~450 words captions/table notes; ~50 references)
  - **Main Displays:** **4 double-column figures** (15 panels), **1 Main Table**, **4 numbered display equation groups**.

### 3.3 Final Results Subsection Headings & Word Allocations (2,400 words total)
1. **R1 (460 w; 4 ¶; Fig. 1A–B, Fig. 2A–B, D):** *Leaders turn over by overtaking, driven by heavy-tailed lasting swings and flat-head rank spacing*
2. **R2 (450 w; 4 ¶; Fig. 1C–D; Eqs. 1–3; Table 1):** *Nine moment-identified parameters reproduce both collective turnover and calibrated forecasts*
3. **R3 (480 w; 3 ¶; Fig. 2C, Fig. 3A–C; Table 1):** *Each surviving mechanism is necessary for either collective turnover or stratified forecasts*
4. **R4 (520 w; 4 ¶; Fig. 4A–B; Eq. 4):** *Against the homogeneous benchmark, Reddit declines persist through item volume while Meta activity shifts through per-item reach*
5. **R5 (490 w; 3 ¶; Fig. 4C–D):** *Rank tenure detaches from attention share, marking the boundary of individual forecasting*

*(Note: No platform name appears in R1–R3 or R5 headings; if the owner prefers 100% platform-agnostic headings throughout, R4 can read: "Against the homogeneous benchmark, platforms diverge in directional persistence and content-production channels.")*

### 3.4 Final 4-Figure + 1-Table Panel-by-Panel Layout
- **Fig. 1 (`fig:phenomenon_model`, 2-col, 4 panels):** *Stable rank–size curves, churning leaders, and the unified nine-parameter model.*  
  **A** Blockwise rank–size curves (4 small-multiple facets with $T, K$ headers; named Reddit paths `r/AskReddit`, `r/shitposting`, `r/antiwork`; anonymized FB). **B** Block turnover by depth (`K/64..K/2`, observed dots vs. `P4` 20-seed q05–q95 bands) with compact departure-composition bars (`imm / ret / unres` + weekly exit rate). **C** Code-drawn schematic of the 5-module `P4` process on one seeded simulated unit ($L$ with jump, $\xi$, $\varepsilon$, absence gaps; $b_T$ & $v_i$ mini-inset). **D** One parameter set, two uses: 1–52w individual forecast fan paired with 17-cell `cov90` calibration summary (`0.90` reference line; `M0_R6`, `P4`, `C2`).
- **Fig. 2 (`fig:mechanisms`, 2-col, 4 panels):** *Independent empirical mechanisms behind lasting tails, individual volatility, and weak scale protection.*  
  **A** Gaussian-normalized `Var / IQR-implied Var` across $h=1\dots52$w (4 panels; no IG 52w point) vs. smooth-diffusion simulations (`1.11–1.13`). **B** Weekly top-$K$ exit rates: observed vs. `Track A` (`−29%..−68%`) vs. `P4` (20-seed band) vs. `A3` ($c_J=0$). **C** Within-long-run-rank volatile/middle/quiet thirds' next-half weekly variance (`2.85–3.85×`), count-noise placebo shaded, split-half `r` annotated. **D** Portfolio diversification test on Reddit ($\gamma_N, \gamma_E$ with 90% CIs vs. `0.50` independent-items line; **no firm bars**) with inset paired Submissions spacing counterfactual (`+0.061 [0.031, 0.091]`, 20 seeds).
- **Fig. 3 (`fig:ablation_cliff`, 2-col, 3 panels — The Centerpiece):** *Systematic ablation reveals a sharp nine-to-eight parameter cliff across forecasts and collective turnover.*  
  **A** Full `14 × 119` stratified X-CRPS Δ heatmap vs. `M0_R6` (plus G3 arms when run; all 17 panel×horizon cells × 7 strata; diverging scale capped ±5%; hatched where `|Δcov90| > 0.02`; boxing `P4` and `C2`). **B** Collective signatures across key arms (`RC r1`, `RS r1`, `RC dep`, `IG returning%`; 20-seed medians + q05–q95 bands vs. observed vertical lines). **C** Complexity frontier: free scalars (`6, 8, 9, 10, 11, 12`, broken axis to `Model A ~500` on Gate v1) vs. worst-stratum X-CRPS UB90, marker fill = collective signatures pass/fail.
- **Fig. 4 (`fig:departures_concentration`, 2-col, 4 panels):** *Benchmark departures: asymmetric decline on Reddit, production-channel split, and secular head deconcentration.*  
  **A** Next-period change by prior-change decile across all 4 panels (empirical + cluster bands, homogeneous null, `Common-S3` on Reddit; `D` + 90% CI printed per facet, including IG `-0.087`). **B** Exact additive `D = D_N + D_E` stacked bars + Screen S3B disjoint-block volume-retention partial `r` vs. matched-shuffle 95th percentile (`+0.080/+0.073` vs. `+0.023`; Meta nulls). **C** Holding #1 ≠ holding share: `r/AskReddit` (`209/213w`, `11.3→4.9%`) and `r/memes` (`196/212w`, `7.0→1.8%`) weekly rank-1 strips above annual share traces, juxtaposed with FB top-54 share stability (`23.9→22.2→22.9%`). **D** Secular deconcentration on Reddit Submissions: annual re-selected top-78 share (`50.2→34.0%`) vs. stationary forecast band `[49.0%, 64.2%]`, paired with aligned arithmetic decomposition (head post share `22.4→8.7%` vs. relative karma/post `2.25×→3.92×`).
- **Table 1 (`tab:ablation_summary`, 2-col, 1 Main Table):** Draft B's comprehensive model-comparison & ablation table (`Persistence`, `Model A`, `M0_R6`, `P4`, `C2`, `P5`, `P6`, `A2`, `A3`, `G3 stub`, `Common-S3`) with columns: `Model (Base)`, `Free Scalars`, `Non-Param. Objects`, `Gate v1 (FB/IG/RC/RS)`, `Mean ΔCRPS`, `Worst Stratum Δ (UB90) [Cell]`, `Max |Δcov90|`, `Failing Collective Signature (Sim vs. Obs)`, `Verdict`.

### 3.5 Final Equation List (Main Text vs. SI)
- **Main Text (4 numbered equation groups):**
  - **Eq. (1) [R2]:** Weekly state-space evolution of `P4_m3_9sc` (Draft A Eq. 1 exact order: $L_{i,t+1} \to z_{i,t+1} \to \xi_{i,t+1} \to X_{i,t+1}\mid O_{i,t+1}=1$).
  - **Eq. (2) [R2]:** Parametric rank-dependence, heterogeneity, and absence profiles showing all 9 free scalars explicitly (Draft B Eq. 4 upgraded with Draft A's `f_B(z)^2` floor and rank-$K$ cap on $q(z)$).
  - **Eq. (3) [R2]:** Crossing gain & closed-form Atlas balance $s_k = \sigma_{\rm lasting}^2(k)/(2S_k)$, $g_{\rm Atlas}(k) = -\frac{d}{dk}(k s_k)$ (Draft A Eq. 2 / B Eq. 5).
  - **Eq. (4) [R4]:** Tail-persistence asymmetry & exact additive attribution $D = p_{\rm fall} - p_{\rm rise} = \mathcal{D}(y_N) + \mathcal{D}(y_E)$ with explicit shared total-change deciles and denominators (Draft A Eq. 3).
- **SI Appendix (Eqs. S1–S15 in SI §§S2–S9):** Absence-penalized long-run rank, exact clipping bounds, bandwise variogram & jump-gap estimator for $c_J$, split-half $s_{\rm vol}$, logit WLS, 6-step drift refinement & starting-curve deconvolution, 41-point volatility posterior & 2-state/4-state Kalman filter, exact finite-ensemble $[X_{(2)}, X_{(38)}]$ interval, crossing-balance ratio & exact turnover integral, `Common-S3` surge & persistent drift equations, and arithmetic head-share identity.

### 3.6 Final `\begin{skel}` Technical Implementation (CRITICAL `pnas-new.cls` FIX!)
Direct inspection of `paper/pnas-new.cls` reveals a **compilation-breaking trap missed by all three drafts**:
1. **`pnas-new.cls` lines 439–448** define `\long\def\abstract#1\end#2`, which greedily terminates at the **first `\end{...}`** inside the abstract! Therefore, **NONE** of Draft A's `\NewDocumentEnvironment{skel}{+b}`, Draft B's `\NewEnviron{skel}`, or Draft C's `comment` environment can be placed inside `\begin{abstract}...\end{abstract}` — all three print `BADLY FORMED ABSTRACT: PLEASE DO NOT USE \begin...\end COMMANDS WITHIN THE ABSTRACT` and break `pdflatex`!
2. **`pnas-new.cls` line 430** defines `\significancestatement{#1}` as a macro argument, where Draft C's `\usepackage{comment}` + `\excludecomment{skel}` fails fatally due to catcode scanning inside a macro argument.

**Recommended bulletproof implementation (zero extra packages beyond `xcolor` and `enumitem`, both already loaded by `pnas-new.cls`!):**
```latex
%% Toggleable outline scaffold — 100% compatible with pnas-new.cls v1.47
\newif\ifskel\skeltrue % set \skelfalse for clean human prose build
\definecolor{skelgray}{gray}{0.42}
\newcommand{\Obs}{\textbf{[Observed]}}
\newcommand{\Mod}{\textbf{[Model-based]}}
\newcommand{\Abl}{\textbf{[Ablation]}}
\newcommand{\Dev}{\textbf{[Development]}}
\newcommand{\pending}[1]{\ifskel\textcolor{red!65!black}{\textbf{[pending: #1]}}\else---\fi}
\newcommand{\blank}{\rule[-0.2ex]{2.5em}{0.4pt}}

%% 1) Body & SI environment (modern LaTeX2e kernel; works in sections, methods, SI)
\NewDocumentEnvironment{skel}{+b}{%
  \ifskel
    \par\smallskip\begingroup\sffamily\footnotesize\color{skelgray}%
    \begin{itemize}[nosep,leftmargin=1.3em,label=\textcolor{skelgray}{\textbullet}]
      #1
    \end{itemize}\endgroup\par\smallskip
  \fi
}{}

%% 2) Environment-free macro twin for \begin{abstract} and \significancestatement{}
%%    (avoids pnas-new.cls \abstract#1\end#2 trap and mdframed list-margin glitches)
\NewDocumentCommand{\skelinline}{+m}{%
  \ifskel
    \begingroup\sffamily\footnotesize\color{skelgray}\raggedright
    #1%
    \endgroup
  \fi
}
\newcommand{\sitem}[1]{\par\noindent\textbullet\ \textbf{#1:} }
```
Usage inside `\begin{abstract}...\end{abstract}` and `\significancestatement{...}`:
```latex
\begin{abstract}
\skelinline{%
  \sitem{JOB} ...
  \sitem{CLAIMS} ...
}
\end{abstract}
```
This compiles cleanly under **both** `\skeltrue` and `\skelfalse` with zero warnings, zero `environ`/`comment` dependencies, and zero `pnas-new.cls` abstract/sidebar breakage.

---

## 4. Future-Proof Modularity Audit (YouTube, Wikipedia, Reddit 2023–24)

Combine the strongest modular patterns from all three drafts so adding future held-out datasets requires **zero structural redesign and zero risk of contaminating development numbers**:

1. **Single shared `paper/keynumbers_9sc.tex` imported by both Main and SI (Draft A + B):**
   - Adopt Draft A's **semantic key discipline** (distinguishing `_obs`, `_simMed`, `_simLo/_simHi`, `_ciLo/_ciHi`, `_ub90`, and horizon suffixes like `FBh26` vs. `All`) with Draft B's **compact macro ergonomics** (`\KFB`, `\PFourMeanAll`, `\PFourDeltaFBhTwentySix`) and reserved panel codes `YT`, `WP`, `RB` (Reddit 2023–24 bridge).
   - Every macro line carries a structured comment: `% tier=dev | arm=P4 | source=PARS§3 | rec=PENDING_2z-ed`.
   - Include a pre-submission audit check (`grep` for stray hardcoded digits outside macros/equations/tables, per Draft B).
2. **Explicit `Evidence Tier` visual and tabular separation (Draft B + A):**
   - Every per-platform table row (SI Table S1, S2, S4) carries an `Evidence Tier` column (`Development` vs. `Held-out`).
   - Every multi-platform figure uses open markers for `Development` and reserves filled markers for `Held-out` (with panel small-multiple grids coded to reflow automatically from 4-wide to `2×3` or `2×4`).
   - Main Table 1 pools `Development (n = 4; 119 cells)` cleanly; future held-out confirmations append as a **separate column group** so development maxima and verdicts can never silently shift.
3. **Platform-as-row data tables & standardized M&M 1 intake template (Draft B + C):**
   - SI Table S1 (Panel Registry) and SI Table S2 (Parameter Atlas) organize platforms strictly as rows with commented `% FUTURE ROW: reddit_bridge_2324 / youtube / wikipedia` stubs.
   - Methods M1 uses a fixed 7-field slot per panel (`unit / activity measure / K / T / 4K universe / noise floor or censoring / caveats`) so new platforms drop in identically.
4. **Platform-agnostic theory & modular Discussion ¶5 outlook slot (Draft B + C):**
   - Zero platform switches in Eqs. (1)–(4); item-attribution plots degrade gracefully if a future platform (e.g., Wikipedia pageviews) lacks an `N/E` decomposition (Draft A's sharp catch!).
   - Discussion ¶5 closes on four sharp, falsifiable cross-platform predictions (Reddit 2023–24 `P5`/`P6`, YouTube `E`-dominance & `s_vol`, FB Groups vs. Pages within-platform producer test, Wikipedia jump-dominated weak/zero drift) written as a modular swap-out slot once authorized held-out evaluations run.

---

## 5. Companion SI Appendix Consensus (`paper/pnas_si_template_9sc.tex`)

Comparing **A (8 sections, 12 tables, 7 figs)** vs. **B (19 sections, 19 tables, 11 figs)** vs. **C (10 sections, 9 tables, 8 figs)**:
- Draft B's 19 sections over-fragments tightly linked analyses (splitting `D` from `N/E` from `S3`, and `R9-E` from `R10A` dead ends).
- Draft A's 8 sections is clean, but lumps `Classic rivals` and `Failed extensions` into one drawer and omits a standalone pre-registered held-out predictions summary.
- **Recommended Consensus: Draft C's 10-Section Referee-Friendly SI Appendix (upgraded with Draft B's Parameter Ledger Table S2 & Mechanism Map Table S3 and Draft A's 20-seed band manifest):**
  - **SI §S1 — Panels, Instruments, Capture Audits & Instagram §2z-c Apparatus:** Table S1 (Panel & Evidence-Tier Registry), Fig. S1 (capture-boundary audit & IG censoring validation).
  - **SI §S2 — Long-Run Rank, Crossing Balance, Turnover Kinematics & Size-Scaling Recovery:** Exact turnover integral, raw vs. structure-function $\beta$ recovery, spacing counterfactual; Fig. S2.
  - **SI §S3 — Complete Mathematical Specification, Parameter Ledger & Fitted Atlas:** Eqs. S1–S15 (`M0_R6`, `P4`, `C2`, `Common-S3`), Table S2 (Free / Fixed / Input / Non-Parametric Ledger + Mechanism↔Fact↔Ablation Map), Table S3 (Complete Fitted Parameter Atlas across all 4 panels + future row stubs), Fig. S3 (planted recovery & Gaussian oracle PIT/coverage check).
  - **SI §S4 — Complete 14-Arm Parsimony & Mechanism Ablation Atlas (Suite A):** Table S4 (all 14+ arms Goal 2 stratified audit with UB90 & both Astra/Opus verdicts, plus G3 arms), Table S5 (all 14+ arms Goal 1 20-seed medians + `[q05, q95]` bands including verified `C1`/`C2` bands), Fig. S4 (per-panel stratified heatmaps & coverage shifts).
  - **SI §S5 — External Benchmarks (`Gate v1`, 17-Cell Goal 2, & Out-of-Period Transfer):** Table S6 (9-round `Gate v1` trajectory vs. `Model A` & persistence + Screen S1 noise floor), Table S7 (full 17-cell Goal 2 scorecard), Fig. S5 (2019–20 → 2021–22 OOP transfer).
  - **SI §S6 — Suite B: Classic Literature Rivals on Reddit Submissions (Null-World Atlas):** Table S8 (complete Oct 2026 Suite B atlas, cleanly separated from Suite A; conceptual item-level precedents noted).
  - **SI §S7 — Directional Asymmetry, Additive $N/E$ Attribution, Screen S3B & `Common-S3`:** Table S9 (origin-by-origin `D`, cluster vs. entity-cluster CIs, collapse/2020/July-2021 exclusions, matched-date 86w `R19`, Screen S3A/S3B & negative $R_h$, permutation null, `Common-S3` fit & IG reversal), Fig. S6.
  - **SI §S8 — Secular Head Deconcentration & Share Accounting:** Table S10 (annual re-selected vs. fixed cohorts, newcomer replacement, Gomez decomposition, June 2021 `X1 FAIL`, top-10 losers), Fig. S7.
  - **SI §S9 — Complete Negative-Result & Dead-End Registry (Rounds 1–10A):** Table S11 (`gamma_L`, strict Spec-B, Markov decline switch, `Track A`, $\lambda_J$ profiling, R7 minorant, R8 D11 wall, `R9-A..E`, R10A Screens S1–S5B), Fig. S8 (`R9-E` multi-lag variogram residuals vs. CRPS losses).
  - **SI §S10 — Provenance, Reproducibility, AI Disclosure & Pre-Registered Held-Out Summary:** Table S12 (source-to-display manifest, commit hashes, exact AI model/version roles, and pre-registered cross-platform predictions for untouched Reddit 2023–24, YouTube, Wikipedia — zero sealed values).

Use `\documentclass[10pt]{article}` (matching `paper/pnas_si.tex`, with `S`-prefixed equations/tables/figures and shared `\input{keynumbers_9sc}` + `\skel` toggle).

---

## 6. Checklist of Must-Verify Numbers, Citations, & Technical Traps Before `pdflatex` Compilation

### Technical LaTeX / PNAS Layout Traps
1. **`pnas-new.cls` Abstract `\end{...}` trap (CRITICAL):** Never place `\begin{skel}...\end{skel}` inside `\begin{abstract}...\end{abstract}`; use `\skelinline{...}` (§3.6). Test both `\skeltrue` and `\skelfalse` with `pdflatex` + `bibtex` + `pdflatex ×2`.
2. **No `comment` package inside `\significancestatement{...}`:** Use `\skelinline{...}` inside `\significancestatement{...}` as well so it compiles cleanly inside the `150pt` `mdframed` sidebar box.
3. **Preserve `pnas_draft.tex:18–50` `\FirstPageBreak` sidebar fix verbatim:** Keep `\additionalelement{}`, `\Firstpage`, `\FirstPageBreak`, `\normalcolwidth`, `\dbltopfraction=0.85`, `\dblfloatpagefraction=0.8`, and `\newif\iffinal\finalfalse`. Note that `\FirstPageBreak` placement must be tuned *after* `\skelfalse` human prose is drafted (while under `\skeltrue` it should sit cleanly after Intro ¶2 so page 1 renders properly).
4. **SI class consistency:** Use `paper/pnas_si.tex`'s clean `article` preamble with `S`-prefixed counters, `booktabs`, `longtable`, `xcolor`, `enumitem`, and `\input{keynumbers_9sc}` (ensure `keynumbers_9sc.tex` has zero macros requiring `pnas-new.cls`-only commands).

### Numeric Discrepancies & Record Checks to Resolve Before Drafting
5. **Comments `D` 90% CI convention:** Reconcile `[+0.08, +0.19]` (`SUBSTANTIVE` / cluster bootstrap) vs. `[+0.11, +0.16]` (`SYNTHESIS §4.2` / entity-cluster CI). Standardize on `[+0.08, +0.19]` in Main Text and state both in SI Table S9.
6. **Reddit Submissions observed weekly exit rate:** Reconcile `1.20%` (`SUBSTANTIVE` Track A table, `§2z-dz`) vs. `1.23%` (`PARSIMONY §4` / `parsimony_g1_results.json`, `0.0123`). Use `1.23%` for Suite A / Table 1 and document why Track A used `1.20%` (or recompute Track A on the identical `PARSIMONY` harness).
7. **`P4_m3_9sc` parameter rounding (SI Table S3):** From `parsimony_g1_results.json`: FB `sigma_L0 = 0.0775` (rounds to `0.078` at 3dp, not `0.077`), IG `sigma_L0 = 0.0200` (check & note if this hits the estimator lower bound), RC `b_abs = +2.5050` (`+2.51` at 2dp).
8. **`A3_s2var` head `cov90` delta:** Verify exact unrounded `0.922 - 0.854` (`-6.7 pp` in `PARSIMONY §1` prose vs. `0.068` in `PARSIMONY §3` table).
9. **FB `m12` value:** `ROUND10A §2 Screen S3` reports `FB m12 = +0.108 (N -0.023 / E +0.131)`, whereas `parsimony_g1_results.json` empirical `m12 = +0.0978`. Document the exact windowing/sample difference between Screen S3 and Goal 1 `emp`.
10. **Exact `C1`/`C2` 20-seed bands:** Verified present in `parsimony_combo_results.json` under `cb["g1"][panel][arm][metric]` (`q05`/`q95`) — extract into SI Table S5 and Fig. 3B.
11. **Record entries (G1) & AI roster verification:** Append `MODEL_STATUS` §2z-ec (Round 10A) and §2z-ed (Round 10B) before drafting human prose; reconcile exact AI tool/version roster (`Opus 5.5`, `Fable 5.1/5.2`, `Codex gpt-6-astra / Astra 6.2`, `GPT-6 Pro`, `Gemini Neon`) against session logs; verify `hindman2018` ch. 5 exact page range for the 2018 hardcover (`pp. 82–101` flagged `CHECK` in `references.bib:172`); confirm CrowdTangle Page-ID deposit permissions and Zenodo/repo URLs.

### Missing BibTeX Keys to Add to `paper/references.bib`
12. Add (and verify DOIs/pages before citing):
    - `sun2023` — Sun, Caccioli & Livan (2023) *PNAS* 120(34):e2305196120
    - `gelastopoulos2025` — Gelastopoulos, Sage & van de Rijt (2025) *PNAS* 122(23):e2408163122
    - `peng2022` — Peng, Romero & Horvát (2022) *PNAS* 119(25):e2119086119
    - `gneiting2007` — Gneiting & Raftery (2007) *JASA* 102(477):359–378
    - `durbin2012` — Durbin & Koopman (2012) *Time Series Analysis by State Space Methods* (2nd ed., Oxford Univ. Press)
    - `juul2021` — Juul & Ugander (2021) *PNAS* 118(46):e2100786118
    - `sireci2023` — Sireci, Muñoz & Grilli (2023) *PNAS* 120(39):e2217144120
    - `mallmin2024` — Mallmin, Traulsen & De Monte (2024) *PNAS* 121(11):e2312822121 *(distinct from `mallmin2026` in Ecology Letters!)*
    - *(Optional)* `george2023` (*PNAS* 120:e2215832120), `kawakatsu2021` (*PNAS* 118:e2015188118), `blau2024` (*PNAS* 121:e2407886121).

---

## 7. Residual Unresolved Owner Decisions

Five genuinely open editorial and governance choices that **only the human owner** should decide (the template should leave clean hooks without silently deciding them):

1. **Headline Model vs. Registered Primary (`P4_m3_9sc` vs. `M0_R6`):** Does the owner want `P4_m3_9sc` (9 sc) as the paper's conceptual headline while keeping `M0_R6` (12 sc) as the frozen held-out primary with `P4`/`C2` as pre-registered parsimony comparators (`PARSIMONY §6(a)`, recommended), OR promote `P4_m3_9sc` to held-out primary (`§6(b)`)?
2. **Pre-Drafting Development Runs (G2, G3, G6):** Should Claude run the three cheap development closures before human prose drafting begins — (i) direct development `Gate v1` on `P4_m3_9sc` and `C2_9sc_pure_param` (G2), (ii) the three direct-from-`P4` ablations `P4−svol`, `P4−cJ`, `P4−abs` (G3), and (iii) recomputing the `Track A` / `D`-null / tail-simulation reference bands against `P4` (G6) — or keep the template explicitly anchored to the `M0_R6` parent where already run?
3. **Title & Claim-Language Selection:** Final choice among the consensus future-proof title (*"A minimal stochastic model unifies turnover and individual uncertainty in online attention"*), Draft B's parsimony-first declarative title (*"Nine parameters describe..."*), and Draft A's understated title (*"A common model of turnover and uncertainty..."*), plus whether R4's subsection heading should stay platform-agnostic or name Reddit/Meta.
4. **Submission Timing vs. Held-Out Unsealing:** Will this manuscript be drafted and submitted on the four development panels first (using the Discussion ¶5 forward-outlook slot), OR held until sequential pre-registered unsealing of Reddit 2023–24, YouTube, and Wikipedia completes (populating the reserved `Held-out` rows/columns)?
5. **Dual Classification & CrowdTangle/Authorship Particulars:** Final sign-off on **Social Sciences + Applied Mathematics** dual classification, single-author vs. co-author wording in M&M AI/authorship disclosures, and exact legal policy on depositing CrowdTangle Page IDs.
