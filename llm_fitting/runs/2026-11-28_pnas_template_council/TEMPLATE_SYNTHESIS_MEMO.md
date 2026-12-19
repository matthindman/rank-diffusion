# Council Synthesis & Editorial Decision Memo: PNAS 9-Scalar Core Paper Template

**Date:** 2026-11-28  
**Arbiter:** Gemini 4 Neon (High)  
**Research Council (3 Models × 2 Blind Stages):**
- **Draft A** (`STAGE2_DRAFT_A.md`) = **Astra 6.2** (`codex exec -m gpt-6.2-astra`)
- **Draft B** (`STAGE2_DRAFT_B.md`) = **Opus 5.5** (`claude -p --model opus --effort high`)
- **Draft C** (`STAGE2_DRAFT_C.md`) = **Gemini Neon** (independent blind `self` subagents in Stage 1 and Stage 2)

**Final Deliverables Built & Compiled (Zero AI Body Prose; Zero Sealed-Data Contact):**
1. [paper/keynumbers_9sc.tex](file:///Users/hindman/Documents/GitHub/rank-diffusion/paper/keynumbers_9sc.tex) — Shared single-source-of-truth numeric registry with status tags (`\KNrec`, `\KNrpt`, `\KNpend`).
2. [paper/pnas_template_9sc.tex](file:///Users/hindman/Documents/GitHub/rank-diffusion/paper/pnas_template_9sc.tex) (+ verified PDF [paper/pnas_template_9sc.pdf](file:///Users/hindman/Documents/GitHub/rank-diffusion/paper/pnas_template_9sc.pdf)) — Compilable `pnas-new.cls` Research Report template & paragraph-by-paragraph `\skel` blueprint.
3. [paper/pnas_si_template_9sc.tex](file:///Users/hindman/Documents/GitHub/rank-diffusion/paper/pnas_si_template_9sc.tex) (+ verified PDF [paper/pnas_si_template_9sc.pdf](file:///Users/hindman/Documents/GitHub/rank-diffusion/paper/pnas_si_template_9sc.pdf)) — Companion 9-section SI Appendix outline & Main-vs-SI placement map.

*(Existing `paper/pnas_draft.tex`, `paper/pnas_outline*.tex`, `paper/pnas_si.tex`, `paper/references.bib`, and all frozen model files were left strictly untouched.)*

---

## 1. Where All Three Council Models Agreed (High-Confidence Consensus)

1. **PNAS Track & Dual Classification:** Direct Submission (`pnasresearcharticle`), dual-classified as **Social Sciences (primary) + Applied Mathematics (secondary)**—following Juul & Ugander (2021) among the 31 local PNAS exemplars (`REPORT_T3`) to land with computational social science / media handling editors while keeping statistical physics and stochastic-process referees reachable.
2. **Core Narrative Spine:** Center the paper on the **9-scalar reduced Common Rank-Diffusion model (`P4_m3_9sc`)**—connecting macro turnover and calibrated individual uncertainty via declared moments (zero score tuning), mapping each surviving module to an independent model-free regularity, proving via equal-count closed-form `C2_9sc_pure_param` that forecasting power lives in the SDE rather than lookup tables, and deploying the homogeneous model as a precision benchmark to isolate Reddit's volume-driven decline asymmetry and secular head deconcentration.
3. **Display Economy & Separation Rules:** **4 double-column main figures + 1 Main Table**; keep **Suite B** (October 2026 Reddit-Submissions-only classic rivals) and the **12-column fitted parameter atlas** strictly in the **SI Appendix**; keep **Instagram** strictly through the §2z-c censoring apparatus and display its opposite-sign `D = -0.087` transparently.
4. **Strict Anti-AI-Prose & PNAS Compliance:** Zero body prose anywhere (including Abstract and Significance Statement); mandatory Methods AI disclosure naming exact tools/versions, deterministic `matplotlib` plotting provenance (zero generative imagery), and sole human prose authorship (Pangram compliance); open neutral numbered self-citation of Hindman (2018) ch. 5 under single-anonymous review (zero priority/novelty language).
5. **Critical Stage 2 Technical Catch (`pnas-new.cls` Abstract Trap):** All three Stage 2 reviewers independently caught that `paper/pnas-new.cls:440` defines `\long\def\abstract#1\end#2`, which crashes `\begin{skel}...\end{skel}` inside `\begin{abstract}` (`BADLY FORMED ABSTRACT`), and that `\usepackage{comment}` breaks inside `\significancestatement{}` when toggled off. The final template solves both cleanly via `\NewDocumentEnvironment{skel}{+b}` for body/SI plus a delimiter-safe command twin `\skelitems{...}` passed as macros (`\AbstractSkel`, `\SigStatementSkel`) into front-matter containers.

---

## 2. How the Arbiter Adjudicated Disagreements Across the Six Forks

| Architectural Fork | Council Split (Stage 1 & 2) | Arbiter Decision & Rationale |
|---|---|---|
| **1. Primary Title & Terminology** | **Astra:** *"A common model of turnover and uncertainty..."* (understated noun phrase) · **Opus:** *"Nine parameters describe..."* (Stage 1) → *"Random growth with unequal volatility reproduces..."* (Stage 2) · **Gemini:** *"A minimal stochastic model unifies..."* | **Primary:** *"A minimal stochastic model reproduces turnover and individual uncertainty in online attention"* (4 runner-ups preserved in `\title` header comments). Captures both scales accurately, uses honest verb *"reproduces"* (development data), avoids brittle integer *"nine"* (survives held-out platforms if $\beta$ or $b_\xi \neq b_{\rm obs}$ activates), and adopts **Opus's full terminology ban** (no *"grammar"*, *"model collapse"*, *"ladder"*, *"worlds"*, *"100% pure"*, *"Goal 1/2"*, *"How..."* titles). |
| **2. Page, Word & Table Budget** | **Astra:** 8 pp / 4,000 w / 1 table · **Opus:** 9 pp / 5,400 w (Stage 1) → 8–9 pp / 4,700 w (Stage 2) / 1 table · **Gemini:** 8 pp / 4,200 w / 2 tables | **Target 8 pages (ceiling 9 pp), ~4,500 body+Methods words (+ ~500 caption/note words), 4 figures, 1 Main Table.** 4,000 w starves required caveats; 5,400 w spills to 10+ pp. Moving Gemini's 12-column fitted parameter atlas to **SI Table S3** avoids illegible 7.5pt crowding and lets **Main Table 1** show full model parentage, Gate v1, separate max-point/max-UB90 cells, collective diagnostics, and both verdicts cleanly. |
| **3. Opening Hook & Results Order** | **Astra:** Open on `r/AskReddit` rank-vs-share; weave Eq. 1 in R1b, full model in R3 · **Opus:** Open on Facebook #1 churn (enforcing owner's 2026-10-21 Facebook-central framing); model in R2 · **Gemini:** Concentration-vs-churn paradox; model in R2 | **Dual cross-platform opening + Model early in R2 (5 Results subsections):** Intro ¶1 opens on **Facebook's #1 page changing in 52% of weeks** while the rank–size curve holds its shape *alongside* `r/AskReddit` keeping #1 while losing >50% of share—honoring the owner's 2026-10-21 Facebook-central rule (`pnas_draft.tex:63–64`) while preserving Astra's vivid concrete hook. **R1** establishes overtaking & heavy tails, **R2** introduces the complete 9-scalar model, **R3** delivers the constrained ablation & volatility/diversification tests, **R4** isolates directional asymmetry & $N/E$ channels, and **R5** closes on rank≠share & forecasting limits. |
| **4. Exact 4-Figure Layout** | **Opus:** 14×119 full heatmap in Fig. 3A (Stage 1) → all-cell dot strip + mechanism-pair Fig. 2 (Stage 2) · **Astra:** 3 selected contrasts in Fig. 2D (Stage 1) → dedicated ablation Fig. 3 (Stage 2) · **Gemini:** Suite B classic rivals in Fig. 3D | **Consensus 4 Figures:** **Fig. 1** Phenomenon + code-drawn seeded `P4` schematic (Opus 1C) + exit-composition bars (Astra 1D); **Fig. 2** Independent empirical mechanisms (heavy tails, volatility thirds + placebo, Reddit $\gamma_N/\gamma_E$ **without** firm bars per Refused Claim 4, head turnover + spacing inset); **Fig. 3** Dedicated ablation figure using an **all-119-cell dot strip** along `12→9→8→6` + `C2` (preventing cherry-picking without a 1.5mm-cell heatmap, which moves to legible 4-panel SI Fig. S4), 20-seed Comments departures (`M0/P4/C1/C2/P5`), parent-based `A2/A3` mean-vs-worst-cell+UB90, and Instagram returning-exit / `r1` trade-off; **Fig. 4** Decile hooks across all 4 panels, additive $D_N+D_E$ + volume-retention shuffles, `r/AskReddit` + `r/memes` + Facebook flat top-54 share (Gemini 4A), and re-selected Submissions head share + post-share × karma/post identity. **Suite B moves strictly to SI §S8 / Table S10.** |
| **5. Main-Text Equations** | **Astra:** 3 equation groups (weekly step, balance, exact $D=D_N+D_E$) · **Opus:** 5 equations (Stage 1) → 3 groups (Stage 2) · **Gemini:** 4 groups (with $X\approx \log N + \log E$) | **3 numbered display equation groups fitting PNAS's 8.7 cm column:** **Eq. (1)** exact simulation-order weekly step (`common_rankdiff.py:1486`) stacked cleanly with the shared-$b_T$ rank-noise and absence profiles so all 9 fitted scalars are visible on page 2; **Eq. (2)** crossing gain & closed-form Atlas balance; **Eq. (3)** Astra's exact additive $D = \mathcal{D}(y_N) + \mathcal{D}(y_E)$ on common total-change deciles & denominators. Drop Gemini's approximate $X \approx \log N + \log E$ display. |
| **6. Companion SI Structure** | **Astra:** 8 sections · **Opus:** 19 sections (Stage 1) → 10 sections (Stage 2) · **Gemini:** 10 sections (including registered-protocol §S10) | **9 referee-navigable SI sections (§S1–§S9, 12 tables, 8 figures):** Combines Gemini's clean thematic grouping with Opus's Parameter Ledger & Mechanism Map (Table S2) and Astra's provenance/future-interface manifest (Table S12), while merging Suite B + Negative-Result Registry cleanly (§S8) and avoiding premature "pre-registered protocol" claims (describing `PROTOCOL_COMMON_HELDOUT_DRAFT` honestly as a draft awaiting adoption). |

---

## 3. High-Value Factual & Methodological Catches Integrated From Stage 2

Every one of these council catches was re-verified directly against `parsimony_{g1,g2,combo}_results.json`, `audit_parsimony.py`, `common_rankdiff.py`, and `paper/references.bib` before writing the templates:

1. **Split Max-Point vs. Max-UB90 Cells (Astra Stage 2 catch, JSON-verified):** `audit_parsimony.py` maximized point loss and paired UB90 independently while printing only the max-point cell label. In reality:
   - `P4_m3_9sc`: worst point loss = **`+0.89%`** at **`RC h26 outer`** (whose own UB90 is **`+1.09%`**); maximum UB90 = **`+2.13%`** at **`RS h26 outer`** (point loss `+0.45%`); strict-band coverage exits occur at `RS h26 all` (`0.9402`) and `RS h26 head` (`0.9449`) — NOT `RS h52 all` (`0.9399`, inside `[0.86, 0.94]`).
   - `C2_9sc_pure_param`: worst point loss = **`+1.54%`** at **`RS h1 head`** (own UB90 `+2.11%`); maximum UB90 = **`+2.36%`** at **`FB h26 head`** (point `+1.15%`); beats `M0_R6` on point CRPS in `60/119` cells (passing the tolerance rule in `119/119`).
2. **Exact Ablation Parentage (Opus G3 + Astra Stage 2):** `A2_svol0` and `A3_s2var` were ablated from the **12-scalar parent `M0_R6`**, and `P6_minimal_6sc` removed absence from **`P5_homog_8sc`** (so the direct Instagram returning-exit contrast is **`34.5% → 0.0%`**, whereas `26.5%` is `P4`'s share). Main Table 1 includes an explicit **`Base`** column (`12`, `9`, `8`) and reserves a `[pending: G3]` row for direct-from-`P4` ablations.
3. **Record & Gate Hygiene (Opus G1–G6):** Round 10A/10B values are tagged `\KNrpt{...}` (subtle gray `†` in `\skeltrue` mode until `MODEL_STATUS` §§2z-ec/ed are appended); `P4`/`C2` `Gate v1` cells render `\KNpend{G2}` (`[pending: G2]`), attributing `Gate v1` and `17/17 rank_bin` / `15–16/17 EWMA` wins strictly to `M0_R6`; longest-horizon deltas (`FB h26`, `IG h13`, `RC h52`, `RS h52`) are explicitly horizon-labeled (G4); Comments `D` standardizes on the 50-cluster co-movement 90% CI `[+0.08, +0.19]` (with entity-cluster `[+0.11, +0.16]` in SI §S6); exact simulator `v_i` formula (`common_rankdiff.py:1483`) is used in SI Eq. (S3).
4. **Citation Verification:** Confirmed `mallmin2026` in `paper/references.bib` is *Ecology Letters* `29(2):e70333` (distinct from Mallmin et al. 2024, *PNAS* `121(11):e2312822121`). To avoid editing `paper/references.bib` unasked, all live `\cite{}` calls use existing verified keys while recommended additions are flagged with `\addbib{key}` (zero `bibtex` errors).

---

## 4. PNAS Exemplars Shaping the Final Architecture

- **Juul & Ugander (2021, *PNAS* 118:e2100786118):** Social Sciences + Applied Mathematics dual classification; sufficiency/controlled-comparison logic; closing Discussion on a forward outlook after caveats.
- **Sireci et al. (2023, *PNAS* 120:e2217144120):** Discriminating-observable discipline (*"not all statistical patterns are equally informative"*) motivating the pivot from crossing balance to stratified CRPS, 52w tails, and $D$; assembling rival readings systematically in Discussion.
- **George & O'Dwyer (2023, *PNAS* 120:e2215832120) & Kawakatsu et al. (2021, *PNAS* 118:e2015188118):** Verbal-then-equation-then-parameter-count exposition; code-drawn Fig. 1 schematic (18/31 exemplars); candid failure counts; restrained scope across systems.
- **Mallmin et al. (2024, *PNAS* 121:e2312822121) & Mallmin et al. (2026, *Ecology Letters*):** Enduring aggregate distributions over rapid leader turnover; claim-sentence Results headings.
- **Sun, Caccioli & Livan (2023, *PNAS* 120:e2305196120):** 4-figure, 1-table economy + substantive empirical foil (academic top-tier lock-in inverted by digital flat-head turnover).
- **Gelastopoulos, Sage & van de Rijt (2025, *PNAS* 122:e2408163122):** Theoretical foil pitting intrinsic heterogeneity against stochastic reinforcement (sharpened here to volatility heterogeneity vs. directional drift).
- **Peng, Romero & Horvát (2022, *PNAS* 119:e2119086119) & Gleeson et al. (2014, *PNAS* 111:10411–10415):** Cross-platform digital attention lineage & parallel platform-row structure.

---

## 5. Modularity Design for Seamless Future Additions (YouTube, Wikipedia, Reddit 2023–24)

1. **Shared Single-Source Macro Registry (`paper/keynumbers_9sc.tex`):** Both Main Text and SI import one file with reserved panel slots (`YT`, `WP`, `RBRC`, `RBRS` — keeping Reddit 2023–24 Comments and Submissions cleanly separate). Missing keys flag visibly in `\skeltrue` and error in `\skelfalse`.
2. **Evidence-Tier Separation:** Per-platform rows (SI Tables S1 & S3) carry an explicit `Tier` (`Dev.` vs. `Held-out`); Main Table 1 freezes the 4-panel (`119`-cell) development block so future held-out confirmations append as a **separate column group** without altering development maxima.
3. **Platform-Agnostic Theory & Graceful Eligibility Degradation:** Eqs. (1)–(3) contain zero platform switches; small-multiple figure grids reflow automatically (`4 → 2×3`); datasets without an item-count decomposition (e.g., Wikipedia pageviews) populate Figs. 1, 2A–B, 3, and 4A/C while cleanly skipping the $N/E$ attribution panel.
4. **Swappable Discussion ¶5 Outlook Slot & Standardized M1 Intake Template:** Discussion ¶5 and M1 are pre-structured so authorized held-out results drop straight in without rewriting the paper's narrative spine.

---

## 6. Owner-Only Decisions & Pre-Drafting Checklist

Before drafting human prose, five decisions rest solely with the owner:
1. **Headline Model vs. Prospective Primary (`D1`):** Keep `P4_m3_9sc` (9 sc) as the paper's conceptual headline while registering `M0_R6` (12 sc) primary + `P4`/`C2` parsimony comparators (`PARSIMONY §6(a)`), OR promote `P4` to held-out primary (`§6(b)`)?
2. **Title & Claim Headings (`D2`):** Choose among the 5 candidate titles in `pnas_template_9sc.tex` and approve the 5 Results headings.
3. **Opening Anchor (`D3`):** Confirm the hybrid Facebook-#1-churn + `r/AskReddit`-rank-vs-share opening (honoring the 2026-10-21 Facebook-central rule).
4. **Optional Pre-Drafting Development Closures (`D4`):** Authorize appending `MODEL_STATUS` §§2z-ec/ed (G1), running direct development `Gate v1` on `P4`/`C2` (G2), running the 3 cheap direct-from-`P4` ablations `P4−svol`, `P4−cJ`, `P4−abs` (G3), and verifying the `49.0%–64.2%` stationary band provenance (G6) — or draft immediately with the template's explicit `†` / `[pending]` tags.
5. **Submission Timing, Classification & Disclosure (`D5`):** Confirm development-first submission vs. waiting for authorized held-out runs; confirm **Social Sciences + Applied Mathematics**; confirm final AI-model roster, CrowdTangle Page-ID policy, and `hindman2018` ch. 5 exact page range; and approve adding the recommended verified BibTeX entries (`sun2023`, `gelastopoulos2025`, `peng2022`, `juul2021`, `sireci2023`, `george2023`, `kawakatsu2021`, `mallmin2024`, `gneiting2007`, `durbin2012`, `blau2024`) to `paper/references.bib`.

---

## 7. v2 Rebalance Addendum (Post-Owner Feedback: Substantive-First, Reader-Centered)

Following owner feedback that v1 over-reified the model and internal statistical plumbing (Astra-style ablation ledger, arm codes, UB90 cell splits, and G1–G6 audit talk in the Main Text) at the expense of the core substantive discoveries and competing-theory comparisons, `paper/pnas_template_9sc.tex` and `paper/pnas_si_template_9sc.tex` were rebalanced to **v2**:

1. **Phenomenon-First Framing & Lighter Budget:** Shifted to a phenomenon-first primary title (*"Stable hierarchies, churning leaders, and the stochastic dynamics of online attention"*), trimmed body+Methods target to a spacious **~4,000 words (7–8 PNAS pages)**, tightened every `\skel` block to 3 crisp telegraphic items (≤3–4 numbers per paragraph), and stripped all internal arm codes (`M0_R6`, `P4_m3_9sc`, `A2_svol0`, `Track A`, `Screen S3B`, `UB90`, `G1–G6`) out of Main Text prose.
2. **Five Substantive Findings Lead the Narrative:**
   - **Results 1 (Fig. 1):** Quiet majorities vs. heavy-tailed lasting swings (`1.6×–2.3×` at 52w) + overtaking churn (`96–99%`) + typical-movement exit shortfall (`-29% to -68%`).
   - **Results 2 (Fig. 2):** Weak diversification ($\gamma_N, \gamma_E \approx 0.04\text{–}0.12$ vs. `0.50`) + flat-head faster turnover (`+0.061`, inverting Sun et al. 2023) + universal individual volatility temperament (`2.85×–3.85×`, placebo `0.00–0.04`).
   - **Results 3 (Fig. 3, Table 1, Eqs. 1–2):** The 9-parameter model in plain English **pitted head-to-head against all competing literature theories** (Neutral Copying, Random Rank Jumps, Firm-Like Zipf Growth, Gibrat, Symmetric Heterogeneous Growth, and Climatology/EWMA) plus the 4-mechanism necessity proof and closed-form analytical twin.
   - **Results 4 (Fig. 4A–B, Eq. 3):** Reddit's 3× decline asymmetry vs. matched-date Facebook & opposite-sign Instagram + single-producer ($E$) vs. community ($N$) channel split + 4-week volume-retention test.
   - **Results 5 (Fig. 4C–D):** Rank ≠ concentration (`r/AskReddit`, `r/memes`, re-selected top-78 volume contraction while karma/post rose `2.25× → 3.92×`) + uncertainty-vs-direction forecasting boundary (`R9-E` losing `14/17`).
3. **Competing Models × Empirical Facts Replaces the Internal Ablation Table:** Main **Table 1** now directly answers *"why no existing model produces these joint results"* across two cleanly separated horizontal bands (Panel A: Classic Literature Rivals on Submissions; Panel B: Forecasting Baselines, Mechanism Removals, and Our 9-Parameter Model), while **100% of the Stage 2 methodological precision** (all 14 arms, exact split max-point vs. max-UB90 cells, Astra/Opus rules, `P5→P6` base, pending `P4`/`C2` Gate v1, and G1–G6 audit records) is preserved intact in **SI §S4–S5 & §S9** and `Table 1` footnotes.

