# Stage 2 Cross-Review & Consensus Prompt: PNAS 9-Scalar Template Council

**Date:** 2026-11-28  
**Council Member Role:** Stage 2 Reviewer & Consensus Architect (one of 3 models: Opus 5.5, Astra 6.2, Gemini Neon).  
**Mode:** Read-only cross-review. Do **NOT** edit repository files, do **NOT** touch sealed paths (`llm_fitting/SEALED_PATHS.json`), and do **NOT** read `ANONYMIZATION_KEY.md` or `STAGE1_*.md`.

---

## 1. Your Inputs (Read All Three Anonymized Drafts in Full)
Read these three anonymized Stage 1 proposals in `llm_fitting/runs/2026-11-28_pnas_template_council/`:
1. `STAGE2_DRAFT_A.md`
2. `STAGE2_DRAFT_B.md`
3. `STAGE2_DRAFT_C.md`

*(Each was produced independently and blindly from `STAGE1_PROMPT.md`.)*

---

## 2. Stage 2 Mandate: Ruthless Editorial Cross-Critique + Consensus Architecture

Act like a tough, constructive **PNAS Board Member + Methodological Referee** comparing Drafts A, B, and C head-to-head. Do **not** be diplomatic or sycophantic—preserve real disagreements and make sharp, decisive architectural recommendations for the final arbiter (who will build `paper/pnas_template_9sc.tex`, `paper/pnas_si_template_9sc.tex`, and `TEMPLATE_SYNTHESIS_MEMO.md`).

Structure your Stage 2 review into **7 crisp sections**:

### 1. Head-to-Head Evaluation of Drafts A, B, and C
For each draft (`A`, `B`, `C`), state:
- **Strongest architectural moves to KEEP** (specific panels, tables, equations, framing, or epistemic catches).
- **Weaknesses, blind spots, or PNAS editorial risks to CUT or FIX** (e.g., page bloat vs. under-explanation, hidden assumption leaks, weak opening hook, missing numbers, jargon, figure overcrowding, or fragile modularity).
- **Factual / epistemic audit:** Flag any subtle inaccuracy, misattributed metric (e.g., `M0_R6` vs `P4` Gate v1, long-horizon cell vs. panel mean, `A2`/`A3` ablation base vs `P4` base, `P4` Astra point rule vs. strict UB90 rule, Suite A vs. Suite B mixing, CI convention mismatch, or AI-prose creep inside `\skel` blocks).

### 2. Adjudicating the Six Key Architectural Forks
Take a clear, defended side on each concrete disagreement across Drafts A, B, and C:
1. **Title & Terminology:** Declarative "Nine parameters describe..." (B) vs. "A common model of turnover and uncertainty..." (A) vs. "A minimal stochastic model unifies..." (C)? Should we adopt B's strict ban on "grammar", "model collapse", "ladder", "worlds"?
2. **Page / Word / Table Economy:** 8 pp / 4,000 w / 1 table (A) vs. 9 pp / 5,400 w / 1 table (B) vs. 8 pp / 4,200 w / 2 tables (C)? Should the fitted 9-scalar parameter atlas (`Table 1` in C) sit in Main Text or SI?
3. **Opening Hook & Results Order:** Opening on `r/AskReddit` rank-vs-share (A) vs. classic concentration-vs-churn paradox (B/C)? Putting the 9-scalar model early in Results 2 (B/C) vs. weaving Eq. 1 into Results 1b and the full ablation table in Results 3 (A)?
4. **Display Figures (Exact 4-Figure Optimal Combination):** Mix and match the best panels across Drafts A, B, and C into one killer 4-figure plan (specifically adjudicating: Fig. 1 schematic + trajectories vs. portfolio test; Fig. 3 full 14×119 heatmap [B] vs. compact cliff + A2/A3 [C] vs. selected contrast bars [A]; whether Suite B classic rivals belong in Main Fig. 3D [C] or strictly SI [A/B]).
5. **Equations Plan:** 3 equation groups (A: weekly step, balance, additive $D$) vs. 5 equations (B: obs, lasting, passing, rank laws, balance) vs. 4 groups (C: $X=N+E$, stacked 9-sc model, balance, $D=D_N+D_E$)?
6. **Pre-Drafting Record & Epistemic Hygiene (Draft B's G1–G6 & Draft A's Gate Attribution):** How should `pnas_template_9sc.tex` handle unmeasured `P4`/`C2` Gate v1 cells, `A2`/`A3` ablated from 12-sc parent vs. 9-sc `P4`, `P4`'s `+2.13%` UB90, `MODEL_STATUS` gaps, and `M0_R6` vs. `P4` null labels so the template is 100% honest *right now* while making updates effortless once those checks run?

### 3. Recommended Consensus Architecture (Final Blueprint)
Give your exact recommended synthesis for the final arbiter:
- Final recommended primary title + top 2 runner-ups
- Final PNAS classification, page/word/figure/table budget
- Final Results subsection headings (exact claim-oriented wording) + word allocations
- Final 4-figure + table(s) panel-by-panel layout
- Final equation list (Main Text vs. SI)
- Final `\begin{skel}` technical implementation (comparing A's `\NewDocumentEnvironment{skel}{+b}` vs. B's `\NewEnviron` vs. C's `comment` package — especially compatibility inside `pnas-new.cls`'s `\significancestatement{...}` and `\begin{abstract}...\end{abstract}`!)

### 4. Future-Proof Modularity Audit (YouTube, Wikipedia, Reddit 2023–24)
Which modular design elements from A, B, and C (`keynumbers_9sc.tex` macro naming, Evidence-Tier column `Development` vs. `Held-out`, platform-as-row tables, small-multiple figure grid, Discussion outlook slot) should be combined in the final template?

### 5. Companion SI Appendix Consensus (`pnas_si_template_9sc.tex`)
Compare A's 8-section SI vs. B's 19-section SI vs. C's 10-section SI and recommend the cleanest, most referee-friendly PNAS SI Appendix structure.

### 6. Checklist of Must-Verify Numbers, Citations, & Technical Traps Before `pdflatex` Compilation
List any exact numeric discrepancies, missing BibTeX keys, or LaTeX/PNAS layout traps the final arbiter MUST fix when generating `paper/pnas_template_9sc.tex` and `paper/pnas_si_template_9sc.tex`.

### 7. Residual Unresolved Owner Decisions
List the 3–5 genuinely open editorial choices that only the human owner should make (never silently decided by the council).
