# Anonymized Stage 1 Proposal: Draft A

## 1. Editorial strategy, classification & exemplar rationale

**PNAS Research Report, Direct Submission.** Primary classification **Social Sciences / Social Sciences**. Secondary classification **Physical Sciences / Applied Mathematics**. Target a handling editor who studies inequality, collective behavior, or quantitative media, with a second reader who can assess stochastic processes and probabilistic forecasting. Historical handling precedents include Duncan Watts and Adrian Raftery for Juul and Ugander, Alan Hastings for George and O’Dwyer, and Yu Xie for Gelastopoulos et al. These are examples of editorial fit, not predictions of assignment. [PNAS submission guidelines](https://www.pnas.org/author-center/submitting-your-manuscript) · [Local editorial analysis, §5](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-10-19_literature_and_design_reviews/REPORT_T3_gpt-6-astra.md) · [Gelastopoulos et al.](https://doi.org/10.1073/pnas.2408163122)

**Editorial decision.** Open with an outlet that kept first place while losing more than half its share. That example makes three distinct quantities intelligible on page one: the identity of the leader, the share it controls, and the uncertainty about its next move. Introduce the nine-scalar model as an answer to a specific question: how much of that movement can one set of equations reproduce at both the collective and individual scales? Put the largest failure of the model back beside the opening example in Fig. 4.

| Production target | Exact allocation |
|---|---:|
| Printed article | 8 pages, including references |
| Human-authored text | 4,000 words, excluding captions, table notes and references |
| Significance / Abstract / unheaded Introduction | 110 / 210 / 420 words |
| Results / Discussion / Materials and Methods | 1,900 / 650 / 710 words |
| Main displays | 4 figures, 1 table, 3 numbered equation groups |
| Caption and table-note allowance | 260 additional words |
| Main references | Budget 45 |
| Pagination | p. 1 opening and sidebar · pp. 2–5 Results and displays · p. 6 Discussion · p. 7 Methods and availability · p. 8 references, with float spillover absorbed on pp. 6–7 |

Eight pages allows one more display than the journal’s illustrative six-page format. The local sample has a median of four figures across 31 papers and nine pages across the 29 PDFs measured for length. The significance and abstract targets sit near the sample medians of 116 and 211 words. Page and word counts here are production targets for the human-authored version. [PNAS submission guidelines](https://www.pnas.org/author-center/submitting-your-manuscript) · [Local exemplar review](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-10-19_literature_and_design_reviews/REPORT_T3_opus-5.5.md)

| Exemplar | Decision for this paper |
|---|---|
| Juul and Ugander · Sireci · George and O’Dwyer | Put the controlled change beside the observation it explains. Give the observed-versus-constant-slope geometry comparison a panel and the equal-count P4–C2 comparison adjacent table rows. |
| Mallmin · George · Gagler | Use claim-oriented Results headings and one plain-language reading per displayed equation. Keep the opening unheaded, as in 29/31 exemplars. |
| Kawakatsu · Mori | Introduce the measurement unit and mechanism visually. Fig. 1 combines the phenomenon with a labeled schematic, a device present in 18/31 local exemplars. |
| Gelastopoulos, Sage and van de Rijt | Pair repeatable differences between outlets with a count-noise placebo and an ablation. Treat an outlet’s volatility as predictive information without inferring an intrinsic trait. [Paper](https://doi.org/10.1073/pnas.2408163122) |
| Sun, Caccioli and Livan | Borrow the four-figure, one-table economy and the explicit mobility-by-depth comparison. Scope the opposite head gradient to Facebook and Reddit Comments. [Paper](https://doi.org/10.1073/pnas.2305196120) |
| Peng, Romero and Horvát | Give platforms parallel rows while retaining the native activity measure and observation apparatus in each label. [Paper](https://doi.org/10.1073/pnas.2119086119) |
| Gleeson et al. | Give a recognizable mechanism and an observable consequence on the same page. Cite item-level copying as intellectual lineage. The directly scored rivals have a separate manifest. [Paper](https://doi.org/10.1073/pnas.1313895111) |

**Template design.** `pnas_template_9sc.tex` and `pnas_si_template_9sc.tex`, proposed names only. Main preamble from `pnas_draft.tex`, including `\documentclass[9pt,twocolumn,twoside]{pnas-new}`, `\templatetype{pnasresearcharticle}`, `\additionalelement{}`, `\Firstpage`, the local `\FirstPageBreak` sidebar fix, and restoration of `\normalcolwidth`. Set the break after fitting the human opening. Preserve the distinct Abstract and Significance containers. Use the old outline for placement only. The author’s `skel` environment supplies the gray sans-serif list. Add the requested switch by capturing the environment body so that `\skelfalse` suppresses its contents as well as its list markers. [Main layout and sidebar](/Users/hindman/Documents/GitHub/rank-diffusion/paper/pnas_draft.tex:15) · [Earlier outline](/Users/hindman/Documents/GitHub/rank-diffusion/paper/pnas_outline_v2.tex) · [Author’s scaffold definition](/Users/hindman/Documents/GitHub/youtube-attention-manuscript/main.tex:328)

```latex
\usepackage{xcolor,enumitem}
\newif\ifskel
\skeltrue
\definecolor{skelgray}{gray}{0.45}
\NewDocumentEnvironment{skel}{+b}{%
  \ifskel
    \par\smallskip\begingroup\sffamily\footnotesize\color{skelgray}%
    \begin{itemize}[nosep,leftmargin=1.4em,label=\textbullet]
      #1
    \end{itemize}\endgroup\par\smallskip
  \fi
}{}
```

**Source key for the blueprint.** `F1`–`F5` follow the **source dossier’s** numbering: tails, size, asymmetry, concentration, volatility. `P` denotes the parsimony report, `A` the diagnostic screens, `S` the rounds 1–9 synthesis, `MS` the canonical record, and `Policy` the local PNAS memo. Round 10 numbers carry their report citations directly. Their canonical entry and direct P4/C2 gate scores remain outstanding. [F](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md) · [P](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-11-25_common_model/round10_council/PARSIMONY_ABLATION_REPORT.md) · [A](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-11-25_common_model/round10_council/ROUND10A_REPORT.md) · [S](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md) · [MS](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/MODEL_STATUS.md) · [Policy](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-10-20_v5_revision/MEMO_PNAS_POLICY_opus-5.5.md) · [BibTeX registry](/Users/hindman/Documents/GitHub/rank-diffusion/paper/references.bib)

## 2. Candidate paper titles

| Rank | Candidate | Editorial rationale |
|---:|---|---|
| **1** | **A common model of turnover and uncertainty in online attention** | Names the two outcomes the same equations must earn. “Uncertainty” accommodates forecast intervals without promising the identity of next year’s winners. “Common” refers to architecture across panels. |
| 2 | **Turnover and individual volatility in online attention hierarchies** | Leads with the most readily observed joint finding and the strongest forecasting ablation. |
| 3 | **Random growth and the changing ranks of online attention** | Closest to the theoretical lineage. Leaves room for Reddit’s directional departures. |
| 4 | **The uneven predictability of online attention** | Strongest general-audience option. Requires the Abstract to identify collective turnover immediately. |
| 5 | **A stochastic model of attention to pages and online communities** | Most explicit about units and scope. Less informative about the empirical result. |

## 3. Core argument & model-spine strategy

| Position in argument | Evidence doing the work | Boundary carried with it |
|---|---|---|
| **1. Start with a distinction a reader can see.** | A community can keep rank one while losing share. Most weekly exits from the recorded top \(K\) on Facebook and Reddit remain visible just below the cutoff. | Occupancy, share, and departure are three different outcomes. |
| **2. Make the nine scalars earn their place.** | Five modules. Smooth lasting movement, oversized lasting shifts, passing and one-week variation, repeatable outlet volatility, intermittent absence. Use the same estimated dynamics for simulation and endpoint ensembles. | Nine free scalars **per panel**, seven dynamical and two observation-presence parameters. Condition on the initial rank–size curve. |
| **3. Separate a compact restriction from a physical law.** | Weak item diversification, a controlled spacing comparison, and the constrained slope fits explain why the model spends one scalar on rank-dependent short-run noise while fixing the smooth lasting exponent. | The observed head gradient belongs to Facebook and Comments. The geometry intervention was run on Submissions. |
| **4. Make the strongest rival equally simple.** | P4 and C2 both have nine scalars and pass the 119-cell point rule. C2 uses analytic balancing drift and Gaussian innovations. Comments departures distinguish them. P5’s aggregate score also looks excellent while its strata and departures fail. | “Smallest jointly adequate specification on the tested path.” Equal-count C2 deserves billing in the main table. Formal strict promotion remains unearned. |
| **5. Let the common model expose a residual.** | Reddit’s decline asymmetry, its decomposition into posting volume and activity per item, and conditional retention. Introduce Common-S3 here, beside the measured residual. | S3 fits other moments. Its directional successes, leverage miss, and Instagram sign error appear together. |
| **6. Return to the opening unit.** | Re-select the head each year. Separate loss by incumbents from replacement by newcomers. Compare share forecasts, interval calibration and direction on their own scales. | A stationary model can locate a secular change it did not predict. Future tests get a clearly identified comparison. |

**Model roles.** `Model A` is the approximately 500-knot-parameter legacy benchmark, with distinct structure and movement stacks. `M0_R6` / `Common-S2` is the recorded 12-scalar parent and owner of the direct external comparisons. `P4_m3_9sc` is the paper’s conceptual center and reduced development candidate. `C2_9sc_pure_param` isolates what the additional empirical machinery buys. `Common-S3` is the 14–15-scalar directional comparator, with fading positive surges and persistent drift where identified. No adoption or protocol decision follows from choosing the paper’s center. [MS §§2z-ea–eb](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/MODEL_STATUS.md:14482) · [P §§2–6](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-11-25_common_model/round10_council/PARSIMONY_ABLATION_REPORT.md)

**`KEY NUMBERS` registry.** Use one keyed record per estimate, with fields `panel`, `instrument`, `evidence_tier`, `suite`, `arm`, `estimand`, `horizon`, `stratum`, `denominator`, `estimate`, `interval_type`, `lower`, `upper`, `reps_or_origins`, `source_section`. A macro expands from the full key. Unmeasured cells print an em dash with reason. An observed point, a simulation median, a simulation band, an empirical confidence interval and a paired upper bound require distinct keys.

| Panel key | Printed label and recorded unit | Weeks | \(K\) | Endpoint horizons, weeks |
|---|---|---:|---:|---|
| `facebook_a` | Facebook Pages · Era A interactions · Spec-B | 86 | 3,500 | 1, 4, 13, 26 |
| `instagram_hm` | Instagram accounts · query-matching interactions · §2z-c apparatus | 52 | 10,000 | 1, 4, 13 |
| `reddit_comments_ext` | Reddit communities · comment karma | 213 | 12,500 | 1, 4, 13, 26, 52 |
| `reddit_submissions_long` | Reddit communities · submission karma | 212 | 5,000 | 1, 4, 13, 26, 52 |

**Macro examples.** `\PanelWeeks{facebook_a}` → 86. `\PanelK{reddit_comments_ext}` → 12,500. `\MeanDelta{P4}` → −0.01%. `\MaxRankUB{P4}` → +2.13%. `\GateError{M0}{reddit_submissions_long}` → 0.178. `\GateError{P4}{reddit_submissions_long}` → unmeasured. `\AsymD{instagram_hm}` → −0.087. `\ShareSeries{reddit_submissions_long}{reselected}` → 50.2%, 49.8%, 41.8%, 34.0%. The production macro layer should accept literal panel keys safely outside math mode.

**Future insertion.** YouTube, Wikipedia, or Reddit 2023–24 would add a panel or era record, its instrument and eligible horizons, its evidence tier, and rows in the same displays. Item attribution requires a genuine count/per-item decomposition. A panel lacking that measurement contributes to the other panels of the figure. The architecture needs no platform-specific equation, empty results section, or speculative numeric placeholder.

## 4. Main-text display-item plan

| Item | Panel-by-panel design | Structural caption |
|---|---|---|
| **Fig. 1. Rank, share, and crossing** | **A** Two aligned annual share traces for `r/AskReddit` and `r/memes`, endpoint labels and a separate rank-one occupancy strip. **B** Four panel facets, blockwise sorted log activity relative to rank \(K\), against fractional rank. **C** Deterministic three-outlet schematic, with a labeled cutoff, one visible crossing, and one absent observation. **D** Four empirical departure-composition bars: visible below cutoff next week, absent then returning within 13 weeks, remaining unresolved. Print the weekly exit rate separately beside each bar. | **Leadership, recorded share, and routes out of the top group.** A, named communities. B, observed rank–size curves. C, schematic. D, outcomes conditional on departure. |
| **Fig. 2. Which variation moves the ranking?** | **A** Gaussian-normalized variance/IQR-implied variance by lag, available platform points and matched smooth simulations. No Instagram 52-week point. **B** Turnover by fractional depth, labeled block lengths. Inset: paired Submissions head-minus-body geometry effect and 90% interval. **C** Within-permanent-rank volatile/quiet next-half variance ratios, four panel rows, count-noise placebo alongside split-half correlations. **D** Selected ablation contrasts with paired upper bounds: quiet Submissions at one week, Comments head at 52 weeks, Comments outer/high-volatility at 52 weeks. Table 1 supplies pooled scores. | **Lasting tails, rank spacing, and repeatable outlet volatility.** A–C, measured contrasts and controlled geometry comparison. D, endpoint forecast costs of removing specific components. |
| **Fig. 3. Which changes persist?** | **A** Next change against prior-change decile, empirical, Common-S2 and Common-S3, same axes within panel. **B** Signed \(D_N,D_E\) contributions with total-\(D\) dot and labeled empirical interval, four rows. **C** Four-week partial retention correlation, observed dot and within-calendar shuffle 95th-percentile tick. **D** Lasting-variance attribution to count, per-item activity and covariance, with a separate column for the per-item contribution to \(m_{12}\). Allow signed offsets and contributions above 100%. | **Persistence by size and sign of the prior change.** Decile response, additive attribution, incremental volume signal, and variance decomposition. All per-item quantities refer to recorded activity. |
| **Fig. 4. Where forecasting stops** | **A** Round 6 endpoint 90% coverage by horizon and panel, 0.90 reference. **B** Horizon-specific head share-shift correlation, Common-S2 versus Common-S3, shared zero line. **C** Annual re-selected Reddit head share versus the fixed 2019 cohort, with the source-matched stationary band at 2022. **D** Submissions head share of posts and relative karma per post on separate aligned axes. Label the product at both endpoints. | **Forecast calibration, directional skill, and a changing head share.** A–B, rolling-origin development evaluations. C, re-selected and fixed cohorts. D, arithmetic components of the Submissions share change. |
| **Table 1. Nine scalars under two tests** | Main rows below. Rank and volatility maxima use the full panel × eligible-horizon grid. Pair each forecast summary with a distinct collective or stratum consequence. Expanded 14-arm table in SI. | **Constrained refits against the 12-scalar parent.** Percent change in level CRPS, lower is better. Structural entries are 20-seed medians. Point-rule decisions and paired upper bounds reported separately. |

**Table 1 shell with verified cells.** Worst-stratum column is the maximum across rank and volatility strata. Coverage deltas are absolute fractions. Figures should carry 5th–95th simulation quantiles for head comparisons from at least 20 seeds and separately identified empirical intervals where available. The report’s medians below do not supply missing interval endpoints. [P §§3–4](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-11-25_common_model/round10_council/PARSIMONY_ABLATION_REPORT.md)

| Arm | Scalars | Mean ΔCRPS | Worst stratum | Max \(\lvert\Delta\mathrm{cov90}\rvert\) | G2 point rule | Diagnostic consequence |
|---|---:|---:|---:|---:|---|---|
| M0 · parent | 12 | 0.00% | 0.00% | 0.000 | Reference | IG rank-one churn 0.618, observed 0.392 |
| **P4 · reduced** | **9** | **−0.01%** | **+0.89%** | **0.014** | **Pass** | Comments departures 0.0127, observed 0.0159. IG rank-one churn 0.775 |
| C2 · analytic drift, Gaussian innovations | 9 | −0.19% | +1.54% | 0.019 | Pass | Comments departures 0.0074. Submissions 0.0099, observed 0.0123 |
| P5 · rank-homogeneous short-run noise | 8 | −0.03% | +3.21% | 0.041 | Fail | Comments departures 0.0069, Submissions 0.0050 |
| P6 · P5 without absence | 6 | −0.01% | +3.23% | 0.038 | Fail | IG returning share of departures 0%, total departure rate 0.0594 |
| A2 · no outlet volatility spread | 11 | +3.26% | +19.43% | 0.075 | Fail | Quiet Submissions, one week, paired 90% upper bound +22.62% |
| A3 · smooth lasting variance | 11 | +0.20% | +6.81% | 0.068 | Fail | Comments head, 52 weeks, paired 90% upper bound +11.71%, coverage 0.854 |

**Portability and rendering.** Figures 1B/D, 2A–C, 3A–D and 4A/B iterate over eligible panel records. Named cases and geometry interventions retain their original panel keys. Table 1 retains model rows and derives maxima from an explicit, versioned set of panel records. A later confirmation gets a separate column group so it cannot silently change a development maximum. Use matplotlib for all panels, including the schematic. Encode observation/model status by symbol or line pattern as well as color.

## 5. Main-text equations plan

**Main Eq. 1 · One weekly step of P4.** \(L\): lasting log level. \(\xi\): passing deviation. \(X\): observed log activity. \(z_t\): latent-level log-rank coordinate. Subscripts \(i\) retained on states and shocks. Update lasting level first, recompute latent rank, then generate passing and observed activity. Estimation and auditing use training permanent ranks.

```latex
\begin{equation}
\begin{aligned}
 L_{i,t+1} &= L_{it}+g(z_{it})+\sigma_L\eta^L_{it}
        +B_{it}\sqrt{c_J}\,q(z_{it})Z^J_{it},\\
 \xi_{i,t+1} &= \phi\xi_{it}
        +\sqrt{(1-\phi^2)V_\xi(z_{i,t+1})v_i}\,\eta^\xi_{i,t+1},\\
 X_{i,t+1}\mid O_{i,t+1}=1
        &= L_{i,t+1}+\xi_{i,t+1}
          +\sigma_{\rm obs}(z_{i,t+1})\sqrt{v_i}\,\eta^\epsilon_{i,t+1},\\
 B_{it}&\sim{\rm Bernoulli}(0.02),\qquad Z^J_{it}\sim{\cal N}(0,1).
\end{aligned}
\label{eq:weekly}
\end{equation}
```

Interpretive scaffold in R1b: durable standing → passing departures from standing → one-week recorded variation. \(v_i\) rescales the passing and one-week variances. The smooth lasting term has \(\beta=\gamma_L=0\). The rare mark has its own capped rank scaling. \(O=0\) masks a week and preserves identity. [S §§2.1–2.3](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md) · [Weekly simulation order](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/common_rankdiff.py:1486)

**Main Eq. 2 · A measured spacing and a predicted rate of crossings.** \(S_k\) is the positive local slope of the starting log-activity curve against log rank. \(s_k\) is the predicted crossing contribution in the balance relation. Evaluate the derivative by rank differences. C2 uses the analytic drift directly. P4 takes it as the starting value for refinement.

```latex
\begin{equation}
 \sigma_{\rm lasting}^2(k)=\sigma_L^2+0.02\,c_Jq(z_k)^2,\qquad
 s_k=\frac{\sigma_{\rm lasting}^2(k)}{2S_k},\qquad
 g_{\rm Atlas}(k)=-\frac{d}{dk}\!\left(k s_k\right).
 \label{eq:balance}
\end{equation}
```

Interpretive scaffold in R2b: the same-sized change can cross more neighbors where levels lie closer together. Crossing balance alone has little power against fixed-ladder diffusion. [S §2.1](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md) · [Drift implementation](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/common_rankdiff.py:328)

**Main Eq. 3 · An additive test of what persists.** \(x,y\): earlier and later stratum-demeaned changes. \(N,E\) subscripts: log item count and log activity per item. Within each window, use the **same** bottom and top deciles of total \(x\) and the **same** initial total-change denominators. Average the resulting contrasts over windows.

```latex
\begin{equation}
\begin{aligned}
 y&=y_N+y_E,\qquad
 {\cal D}(u)=
   \frac{\overline{u}_{\,x\le Q_{.1}(x)}}{\overline{x}_{\,x\le Q_{.1}(x)}}
  -\frac{\overline{u}_{\,x\ge Q_{.9}(x)}}{\overline{x}_{\,x\ge Q_{.9}(x)}},\\
 D&=p_{\rm fall}-p_{\rm rise}={\cal D}(y)
   =\underbrace{{\cal D}(y_N)}_{D_N}+\underbrace{{\cal D}(y_E)}_{D_E}.
\end{aligned}
\label{eq:attribution}
\end{equation}
```

Interpretive scaffold in R4a–b: rank outlets once by earlier total change, then inspect which part carries the later movement. \(p_{\rm fall}\) and \(p_{\rm rise}\) are follow-up ratios, not event probabilities. [A §2, Screen S3](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-11-25_common_model/round10_council/ROUND10A_REPORT.md) · [Exact window contrasts](/Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-11-25_common_model/round10_council/screen3_ne_attribution_and_volume.py:108)

**SI equations.** Use \(n=4K\), \(C_{a,b}(u)=\min(b,\max(a,u))\), and \(f_B(z)\) for the independently supplied daily floor, zero where absent. The following displays belong with SI §§1–6, not between the empirical Results paragraphs.

```latex
% S1: permanent rank for measurement; latent-level rank for simulation
\[
 \bar r_i(T_0)=T_0^{-1}\sum_{t<T_0}
 [O_{it}R_{it}+(1-O_{it})(N_t+1)],\qquad
 z(k)=\log C_{10^{-6},1}((k-\tfrac12)/n),\quad z_K=z(K).
\]
% First expression interpreted piecewise for missing R; N_t = recorded depth.
% S2: functional profiles
\[
 d=C_{-8,2}(z-z_K),\quad b_+=\max(0,b_T),\quad
 q(z)=\sqrt{1+2b_+}\exp\{b_+C_{-8,0}(z-z_K)\},
\]
\[
 V_\xi(z)=\exp\{2C_{-6,3}(a_\xi+b_Td)\},\quad
 \sigma_{\rm obs}^2(z)=f_B(z)^2+\exp\{2C_{-8,3}(a_{\rm obs}+b_Td)\}.
\]
\[
 u_i=\exp\{s_{\rm vol}C_{-2.5,2.5}(Z_i)\},\quad Z_i\sim{\cal N}(0,1),
 \quad v_i=u_i/\bar u,\qquad
 {\rm logit}\,p_{\rm abs}(z)=C_{-25,25}(a_{\rm abs}+b_{\rm abs}d).
\]
% S2: band variogram and jump-gap estimate, active branch
\[
 D_b(h)=2\sigma_{{\rm obs},b}^2+2V_{\xi,b}(1-\phi^h)+h s_{L,b}^2,
 \qquad
 c_J=\frac{\sum_b w_b[s_{L,{\rm var},b}^2-s_{L,{\rm rob},b}^2]_+}
 {0.02\sum_b w_b q(z_b)^2}.
\]
% S3: S2/P4 two-state Gaussian filter approximation and point forecast
\[
 Q_{L,i}=\sigma_L^2+0.02c_Jq(z_i)^2,\quad
 Q_{\xi,i}=(1-\phi^2)V_\xi(z_i)\widehat v_i,\quad
 R_i=\sigma_{\rm obs}^2(z_i)\widehat v_i,\qquad
 \widehat X_{i,T+h}=\widehat L_{i,T}+\phi^h\widehat\xi_{i,T}.
\]
% S4: finite-ensemble interval; order statistics of M=39 draws
\[
 I_{.90}=[X_{(2)},X_{(38)}],\qquad (38-2)/(39+1)=0.90 .
\]
% S5: S3 comparator only; replace symmetric jump branch with surge/drift branch
\[
 s_{t+1}=\rho_s s_t+B^s_t\mu_s\min(E_t,5),\quad
 E_t\sim{\rm Exp}(1),\quad B^s_t\sim{\rm Bernoulli}(\lambda_s),\quad
 \rho_s=2^{-1/{\rm hl}_s},
\]
\[
 d_{t+1}=\rho_d d_t+\sigma_d\sqrt{1-\rho_d^2}\,\zeta_t,\quad
 \rho_d=2^{-1/52},\quad \zeta_t\sim{\cal N}(0,1).
\]
% Add d_t to lasting increment, q(z)(s_t-mean(s)) to observation.
% S6: arithmetic activity share, re-select H in each reporting period
\[
 \frac{A_H}{A_{\rm topK}}
 =\frac{n_H}{n_{\rm topK}}\,
   \frac{A_H/n_H}{A_{\rm topK}/n_{\rm topK}} .
\]
```

## 6. Complete main-text paragraph blueprint

The paragraph IDs below are drafting handles. Each block is one planned paragraph. Citation keys in front matter are source notes for the author and need not print in the Abstract or Significance Statement.

**Significance Statement · 110 words · SS**

```latex
\begin{skel}
\item JOB: Public stakes of a durable-looking hierarchy.
\item CLAIMS: [Observed] Long occupancy of first place alongside a large loss of recorded share. [Development] Outlet histories informative about the size of future misses.
\item NUMBERS \& SOURCES: AskReddit, 209/213 weeks first, 11.3\% to 4.9\% of recorded comment karma, F4. Volatile/quiet next-half variance 2.85--3.85 times, F5. Use one example in final copy.
\item CITES: Author notes only, \cite{hindman2018,webster2012}.
\item CAVEATS / REFUSED CLAIMS: Pages, accounts, communities. Recorded activity. No inference about individual users or total audiences.
\item TRANSITION: From visible leadership to the two quantities a model must reproduce.
\end{skel}
```

**Abstract · 210 words · AB**

```latex
\begin{skel}
\item JOB: Question, measurements, common model, strongest test, substantive exception.
\item CLAIMS: [Observed] Moving outlets within persistent rank structure. [Model-based] Moment-estimated lasting and passing change. [Ablation] Joint structural and endpoint test. [Development] Reddit directional residual.
\item NUMBERS \& SOURCES: Four development panels, S §1.2. Nine scalars, P §5. Mean level CRPS difference $-0.01\%$, P §3. Volume share of Reddit asymmetry 64--72\%, A §2 S3. Four quantitative anchors maximum.
\item CITES: No printed references. Lineage in I2, \cite{hindman2018,fernholz2002}.
\item CAVEATS / REFUSED CLAIMS: Initial hierarchy supplied. Rolling-origin development evidence. Scoped minimum. One explicit failure of stationary forecasts.
\item TRANSITION: Named leader and changing share in Fig.~1A.
\end{skel}
```

**Unheaded Introduction · 420 words**

```latex
% I1 · 125 words
\begin{skel}
\item JOB: Separate rank, concentration and turnover with one identifiable community.
\item CLAIMS: [Observed] Stable ordinal leadership alongside a falling share. [Observed] Other communities crossing the membership cutoff.
\item NUMBERS \& SOURCES: AskReddit 209/213 weeks first, 11.3\% to 4.9\% within top 12,500, F4. Comments immediate crossings 98.9\%, S §4.2.
\item CITES: \cite{webster2012,hagar2022}.
\item CAVEATS / REFUSED CLAIMS: Comment karma as recorded activity. Platform-wide views and welfare outside scope.
\item TRANSITION: From one community's history to random-growth theory.
\end{skel}

% I2 · 150 words
\begin{skel}
\item JOB: Intellectual lineage and unresolved joint test.
\item CLAIMS: [Model-based] Rank crossings under random growth. [Observed] Item popularity, outlet mobility and inequality as distinct measurement targets.
\item NUMBERS \& SOURCES: Hindman 2018, ch.~5, Policy, self-citation recommendation. Four development panels, S §1.2.
\item CITES: \cite{hindman2018,gibrat1931,gabaix1999,fernholz2002,iniguez2022,gleeson2014}. [ADD BIB] Sun, Caccioli \& Livan (2023).
\item CAVEATS / REFUSED CLAIMS: Neutral numbered self-citation under single-anonymous review. Chapter page range to verify. No priority or item-level benchmark claim.
\item TRANSITION: Same dynamics required to generate both collective and individual outcomes.
\end{skel}

% I3 · 145 words
\begin{skel}
\item JOB: Author's ``Here we'' preview and evidence contract.
\item CLAIMS: [Development] Common architecture across four weekly panels. [Ablation] Matched refits and equal-count analytic rival. [Observed] Directional and concentration departures.
\item NUMBERS \& SOURCES: 14 arms, 20 structural seeds, 5 paired forecast origins, P §§2--4. Full-period $4K$ membership and Era A floor, S §1.2.
\item CITES: \cite{gllm2016,gomez2023,oreskes1994}.
\item CAVEATS / REFUSED CLAIMS: Reused development panels. Measured starting curve. No held-out transfer claim.
\item TRANSITION: What actually happens when an outlet leaves the recorded top group.
\end{skel}
```

**Results 1 · Most departures are crossings, and lasting changes have heavy tails · 325 words**

```latex
% R1a · 155 words
\begin{skel}
\item JOB: Establish the macro puzzle and classify observed exits.
\item CLAIMS: [Observed] Immediate overtaking predominant on Facebook and Reddit. [Observed] Additional intermittent absence on Instagram.
\item NUMBERS \& SOURCES: Immediate FB/IG/Comments/Submissions 95.7/76.2/98.9/99.2\%. IG returning within 13 weeks 21.8\%, F opening table, S §4.2. Crossing ratio 0.94 [0.86,1.04], F1.
\item CITES: \cite{fernholz2002,banner2005,iniguez2022}.
\item CAVEATS / REFUSED CLAIMS: Still visible below $K$ next week versus absent then returning. Remaining category unresolved. Fixed-ladder diffusion also passes, 1.05 [1.01,1.11], F1, MS §2z-dc.
\item TRANSITION: Magnitudes of the level changes behind the crossings, Fig.~2A.
\end{skel}

% R1b · 170 words
\begin{skel}
\item JOB: Read Eq.~1 from lasting standing to observed weekly activity.
\item CLAIMS: [Observed] Excess long-horizon dispersion relative to typical movement. [Model-based] Smooth lasting increment plus rare large mark. [Ablation] Head-specific cost of smoothing the lasting variance.
\item NUMBERS \& SOURCES: 52-week Gaussian-normalized ratios FB 1.58, Comments 1.98, Submissions 2.34. IG 1.71 at 26 weeks, F1, MS §2z-dz. Typical-movement fit exits 29--68\% low. A3 Comments 52-week head CRPS $+6.81\%$, upper bound $+11.71\%$, coverage down 6.7 pp, P §3.
\item CITES: \cite{ratkiewicz2010,gllm2016,guvenen2021}.
\item CAVEATS / REFUSED CLAIMS: Weekly jump probability 0.02 fixed. Strict permanence unresolved through 52 weeks. Typical-movement refit also altered short-run noise.
\item TRANSITION: Does a large outlet diversify away these fluctuations?
\end{skel}
```

**Results 2 · Size offers little diversification on Reddit, and spacing affects turnover · 315 words**

```latex
% R2a · 150 words
\begin{skel}
\item JOB: Test diversification against an interpretable independent-items benchmark.
\item CLAIMS: [Observed] Weak diversification in both counts and karma per item. [Ablation] Flat smooth lasting scale defensible as a forecasting restriction.
\item NUMBERS \& SOURCES: Comments/Submissions $\gamma_N=0.065/0.078$, $\gamma_E=0.042/0.120$, independent items 0.50, F2, MS §2z-dc. Firm benchmark 0.15--0.20 on its own size estimand. A1 alone $-0.10\%$ mean CRPS, P §3.
\item CITES: \cite{stanley1996,amaral1997,riccaboni2008}.
\item CAVEATS / REFUSED CLAIMS: Raw outlet and firm exponents incommensurate. Recovery-checked Comments lasting exponent about 0.13. IG unrestricted R6 estimate 0.386. Sparse FB count range.
\item TRANSITION: At given volatility, local spacing changes the number of neighbors crossed.
\end{skel}

% R2b · 165 words
\begin{skel}
\item JOB: Distinguish the observed depth gradient from its controlled geometry test, Eq.~2.
\item CLAIMS: [Observed] Higher turnover at $K/64$ than $K/2$ on FB and Comments. [Model-based] Ladder substitution increases relative turnover near the top.
\item NUMBERS \& SOURCES: FB 31.5\% versus 20.5\%, 26-week blocks. Comments 20.9\% versus 15.4\%, 52-week blocks, F2. Paired Submissions geometry effect $+0.061$ [0.031,0.091], MS §2z-dk, 20 seeds.
\item CITES: \cite{fernholz2002,bentley2007,acerbi2014}. [ADD BIB] Sun et al. (2023).
\item CAVEATS / REFUSED CLAIMS: Descriptive gradient limited to two panels. Noisy top-ten event counts. Neither size blindness alone nor a universal top-turnover gradient.
\item TRANSITION: Residual outlet-to-outlet differences within a permanent-rank tier.
\end{skel}
```

**Results 3 · Nine scalars preserve the joint fit on the tested simplification path · 500 words**

```latex
% R3a · 150 words
\begin{skel}
\item JOB: Give persistent outlet volatility an independent measurement and removal test.
\item CLAIMS: [Observed] First-half volatility predicts next-half variance within rank tiers. [Ablation] Quiet outlets incur the largest cost when the spread is removed.
\item NUMBERS \& SOURCES: Volatile/quiet ratios FB 3.32, IG 3.33, Comments 3.85, Submissions 2.85. Split-half $r=0.62$--0.68, count-noise placebo 0.00--0.04. Miss-size $r=0.24$--0.32, F5. A2 mean $+3.26\%$, quiet Submissions $+19.43\%$, quiet coverage 0.985, P §§1,3.
\item CITES: \cite{salganik2006,guvenen2009}. [ADD BIB] Gelastopoulos et al. (2025).
\item CAVEATS / REFUSED CLAIMS: Persistent predictive amplitude. Intrinsic ability and exact one-amplitude equality unestablished, MS §§1,6.
\item TRANSITION: Which other differences can the common equations absorb?
\end{skel}

% R3b · 175 words
\begin{skel}
\item JOB: Put the full simplification path and its uncertainty in Table~1.
\item CLAIMS: [Ablation] P4 joint restriction preserves forecast scores under the stated point rule. [Ablation] Rank homogeneity damages outer/high-volatility forecasts and departures. [Ablation] Absence removal erases observed returns.
\item NUMBERS \& SOURCES: $12\to9\to8\to6$. P4 mean $-0.01\%$, 119/119 point-rule cells, worst rank $+0.89\%$ (upper bound $+2.13\%$), max coverage shift 0.014. P5 Comments departures 0.0127 to 0.0069, rank-one churn 0 to 0.179. Submissions 0.100 to 0.254. P4/P6 IG returning share 26.5\%/0\%, P §§2--4.
\item CITES: Internal comparison, Table~1, SI Table~S3. No external citation.
\item CAVEATS / REFUSED CLAIMS: Five overlapping origins. Stricter $+1\%$ upper-bound rule missed. P5 mean $-0.03\%$ despite failures. No fold-change from a zero baseline.
\item TRANSITION: Nine scalars with and without empirical refinement.
\end{skel}

% R3c · 175 words
\begin{skel}
\item JOB: Show precisely what P4 buys over C2 and what it still misses.
\item CLAIMS: [Ablation] C2 retains endpoint performance with analytic drift and Gaussian innovations. [Model-based] Refinement chiefly improves long-run Reddit boundary departures.
\item NUMBERS \& SOURCES: C2 $-0.19\%$, 119/119 point-rule cells. Comments departures observed/P4/C1/C2 0.0159/0.0127/0.0071/0.0074. Submissions observed/P4/C2 0.0123/0.0126/0.0099. P4 boundary ratios 0.996--1.024. IG rank-one churn observed/M0/P4 0.392/0.618/0.775, P §§3--4.
\item CITES: \cite{banner2005,palpitman2008}. Internal C1 and A5/A6 controls, SI Table~S3.
\item CAVEATS / REFUSED CLAIMS: P4 uses 6 refinement steps, 7 knots, 4,096 empirical quantiles. C2 retains measured starting curve and applicable floor. Empirical minimum conditional on tested family.
\item TRANSITION: Directional observations left outside the stationary symmetric core.
\end{skel}
```

**Results 4 · Large declines persist on Reddit, principally through item volume · 435 words**

```latex
% R4a · 145 words
\begin{skel}
\item JOB: Establish sign, uncertainty and scope of the faller-minus-riser difference.
\item CLAIMS: [Observed] Positive Reddit asymmetry across origins. [Observed] Opposite Instagram sign. [Model-based] Decline persistence about three times gain persistence in excess of the matched homogeneous null.
\item NUMBERS \& SOURCES: Comments $D=+0.132$ [+0.08,+0.19], Submissions $+0.222$ [+0.15,+0.28], cluster robustness intervals, six origins positive, F3, S §5. FB $+0.031$, IG $-0.087$, F3.
\item CITES: \cite{gllm2016,kairam2012,teblunthuis2018}.
\item CAVEATS / REFUSED CLAIMS: Ratio applies to excess over null. Collapse exclusion and separate calendar exclusions. Joint exclusion unavailable. Eq.~3 denominators fixed by total change.
\item TRANSITION: Decompose the later change without redefining the groups.
\end{skel}

% R4b · 155 words
\begin{skel}
\item JOB: Connect accounting attribution to an independent conditional retention check.
\item CLAIMS: [Observed] Item volume carries most Reddit $D$. [Development] More volume-driven four-week gains retain better over the next four weeks on Reddit. [Observed] Meta positive mixed third moment concentrated in per-item activity.
\item NUMBERS \& SOURCES: $D_N/D=72\%/64\%$, Comments/Submissions. Partial $r=0.0795/0.0733$, matched shuffle 95th percentile 0.0231 each. FB 0.0075 versus 0.0314, IG 0.0214 versus 0.0325. FB $m_{12,E}=0.131$ of 0.108, IG 0.091 of 0.099, A §2 S3.
\item CITES: \cite{crowdtangle,baumgartner2020}. [ADD BIB] Peng et al. (2022).
\item CAVEATS / REFUSED CLAIMS: Control total gain, prior level, volatility, permanent rank. Meta below shuffle cutoffs. Submissions interval on $D_N-0.6D$ crosses zero. Accounting and temporal association only.
\item TRANSITION: Which directional features can a separately calibrated model reproduce?
\end{skel}

% R4c · 135 words
\begin{skel}
\item JOB: Introduce Common-S3 at its strongest diagnostic and carry its errors alongside.
\item CLAIMS: [Model-based] Fading positive surges plus persistent drift recover much of the Reddit decile hook. [Observed] Matched-window Facebook excess reversion. [Development] Permutations account for decline runs.
\item NUMBERS \& SOURCES: S3 Comments/Submissions $\rho=0.104/0.088$, empirical 0.145/0.155. $D=0.149/0.163$. Leverage 0.89 versus 1.11--1.13. FB matched 86 weeks, $z\approx-5$. IG 52 weeks, S3 $D=+0.082$ versus $-0.087$, S §§2.4,4.2,5.
\item CITES: \cite{guvenen2014,gourieroux1993}.
\item CAVEATS / REFUSED CLAIMS: 14--15 scalars, comparator only. Drift unidentified on IG. Sign-preserving null explains runs without a hidden decline state. Production regime causal interpretation open.
\item TRANSITION: What endpoint forecasts recover about uncertainty and direction.
\end{skel}
```

**Results 5 · Forecast intervals travel further than forecasts of leaders’ shares · 325 words**

```latex
% R5a · 165 words
\begin{skel}
\item JOB: Attribute external benchmark wins and losses to the arm actually scored.
\item CLAIMS: [Development] R6 probabilistic rank and retention gains over rank-bin history. [Development] Stronger calibration than long-run directional accuracy. [Ablation] Closer aggregate variogram can worsen endpoint forecasts.
\item NUMBERS \& SOURCES: R6 comparisons, 17/17 log-rank CRPS and fair head Brier, analytical MAE versus EWMA 15--16/17 across S2/S3. S2 coverage about 0.88--0.91 FB/IG/Comments, 0.92--0.94 Submissions, S §4.3. R9-E level CRPS losses 14/17, MS §2z-eb.
\item CITES: \cite{dietze2018,oreskes1994}.
\item CAVEATS / REFUSED CLAIMS: Direct baseline results belong to R6. P4/C2 constrained G2 audit only. Aggregate curve compatible with heterogeneous single relaxation times.
\item TRANSITION: A share trajectory the stationary forecast missed despite reasonable interval calibration.
\end{skel}

% R5b · 160 words
\begin{skel}
\item JOB: Close the opening case with a re-selected cohort and an exact accounting identity.
\item CLAIMS: [Observed] Shrinking re-selected Submissions head and incomplete replacement. [Model-based] Share outside stationary band. [Development] S3 improves long-horizon head share-shift ordering.
\item NUMBERS \& SOURCES: Memes first 196/212 weeks, 7.0\% to 1.8\%. Top 78 share 50.2\% to 34.0\%, stationary band [49.0\%,64.2\%]. Newcomers replace 36\% of losses versus roughly 100\% stationary. Post share 22.4\% to 8.7\%, relative karma/post 2.25 to 3.92. F4, MS §§2z-dj--dk. S2/S3 52-week head share-shift $r=-0.44/+0.81$, S §4.3.
\item CITES: \cite{gomez2023,hagar2022,hindman2018}.
\item CAVEATS / REFUSED CLAIMS: Re-selected versus fixed head. Within recorded top 5,000. Stationary band from its own comparator. Aggregate correlation distinct from predicting the secular loss.
\item TRANSITION: What a common stationary benchmark contributes to explaining concentration.
\end{skel}
```

**Discussion · 650 words**

```latex
% D1 · 170 words
\begin{skel}
\item JOB: Answer the opening question across the collective and individual scales.
\item CLAIMS: [Model-based] Conditional maintenance of the hierarchy with substantial overtaking. [Ablation] Typical outlets and rare movements impose different demands on the same model.
\item NUMBERS \& SOURCES: Crossing balance 0.94 [0.86,1.04], F1. Typical-movement calibration shortfalls 29--68\%, MS §2z-dz. Five modules, nine scalars, P §5.
\item CITES: \cite{hindman2018,fernholz2002,gllm2016,gleeson2014}.
\item CAVEATS / REFUSED CLAIMS: Initial spacing supplied. Building blocks with precedents. Fixed-ladder rival also passes crossing test.
\item TRANSITION: Which measurements distinguish models sharing that collective success?
\end{skel}

% D2 · 165 words
\begin{skel}
\item JOB: Interpret ablation as evidence about prediction and identification.
\item CLAIMS: [Ablation] Individual volatility and rank-scaled short-run noise earn different predictive roles. [Development] Two equal-count models expose the price of matching collective departures.
\item NUMBERS \& SOURCES: A2 quiet-endpoint maximum $+19.43\%$, P5 mean $-0.03\%$ with worst volatility cell $+3.21\%$. P4/C2 Comments departures 0.0127/0.0074, P §§3--4.
\item CITES: \cite{gibrat1931,stanley1996,oreskes1994}. [ADD BIB] Gelastopoulos et al. (2025).
\item CAVEATS / REFUSED CLAIMS: No exhaustive lower bound on dimension. Frequency, duration and identity of individual shocks incompletely identified. Strict promotion rule unmet.
\item TRANSITION: Which differences remain informative after allowing ordinary random growth?
\end{skel}

% D3 · 165 words
\begin{skel}
\item JOB: Translate cross-panel contrasts into a testable production hypothesis.
\item CLAIMS: [Observed] Lasting variance concentrated in per-item engagement on measured Meta accounts and in item volume on measured Reddit communities. [Development] Conditional retention supplies a discriminating observable.
\item NUMBERS \& SOURCES: Per-item component 73.7\% FB, 62.6\% IG. Volume component 76.6\% Comments, 64.6\% Submissions, F3. Matched shuffle and $m_{12}$ contrasts, A §2 S3.
\item CITES: \cite{webster2012,kairam2012,teblunthuis2022}. [ADD BIB] Peng et al. (2022).
\item CAVEATS / REFUSED CLAIMS: Covariance retained in variance accounting. Interactions per item proxy for reach. No universal feed/community law, user migration, moderation or redesign attribution.
\item TRANSITION: Prospective test using an independently measured stream and the same questions.
\end{skel}

% D4 · 150 words
\begin{skel}
\item JOB: End on a falsifiable outlook for mobility and concentration.
\item CLAIMS: [Development] Transport question open. [Model-based] Distinct predictions for width of future moves, direction of large changes, and replacement of incumbent share.
\item NUMBERS \& SOURCES: P4 and C2 direct gate pending, F refused claim 7, P §6. Three transport targets: uncertainty by tier, decline asymmetry, re-selected share.
\item CITES: \cite{dietze2018,gllm2016}.
\item CAVEATS / REFUSED CLAIMS: Future platform or era conditional on authorized, frozen evaluation. No future-platform result or promised sign.
\item TRANSITION: Closing image for human author: a future leader's rank, range of movement, and share as three separately checkable predictions.
\end{skel}
```

**Materials and Methods · 710 words**

```latex
% M1 · Platforms, instruments, and denominators · 150 words
\begin{skel}
\item JOB: Define units, recorded activity, observation masks and exposure tier.
\item CLAIMS: [Development] Four weekly panels and panel-specific instruments. [Observed] Coverage-limited measurements of recorded activity.
\item NUMBERS \& SOURCES: $(T,K)$ FB (86,3500), IG (52,10000), Comments (213,12500), Submissions (212,5000), S §§1.2,2.4. Candidate universe $4K$. Instagram apparatus, MS §2z-c.
\item CITES: \cite{crowdtangle,baumgartner2020,gaffney2018}.
\item CAVEATS / REFUSED CLAIMS: IG activity matching the query. FB Era A daily floor. Absence-penalized rank. Full-period candidate selection disclosed. Three services, four panels.
\item TRANSITION: Prefix estimation conditional on those instrument and universe choices.
\end{skel}

% M2 · Moment estimation and forward simulation · 160 words
\begin{skel}
\item JOB: Map each retained quantity to its data moment or independent input.
\item CLAIMS: [Model-based] Band variograms, variance--IQR gap, shared-slope constrained fits, split-half log-variance covariance, active-span absence logits. Common simulation and filtering inputs.
\item NUMBERS \& SOURCES: Seven inside-$K$ octaves, fixed 0.02 weekly jump probability, $>0.20$ gap trigger, 41-point volatility posterior, S §§2.1--2.3. P4 restrictions and recalculated jump denominator/drift, P §§2,5.
\item CITES: \cite{working1960,banner2005,gourieroux1993}.
\item CAVEATS / REFUSED CLAIMS: Estimate on permanent rank. Dynamic simulation ranks latent levels. Fixed conventions distinct from fitted moments. Empirical objects counted separately.
\item TRANSITION: Three evaluations with distinct targets and uncertainty measures.
\end{skel}

% M3 · Structural, endpoint, and pooled movement evaluations · 190 words
\begin{skel}
\item JOB: Define comparisons, uncertainty, and decision rules before interpreting scores.
\item CLAIMS: [Development] Common truth-defined endpoint cohort and aligned horizons. [Ablation] Paired constrained refits. [Development] Distinct survivor-conditional pooled movement gate.
\item NUMBERS \& SOURCES: G1 20 paired seeds. G2 five origins, 39 members, $[X_{(2)},X_{(38)}]$, 17 horizons-by-panel times seven strata. Point limits $+2\%$ CRPS and 2 pp coverage. Strict one-sided UB $+1\%$, R6-in-band coverage 0.86--0.94. Gate five origins, 20 reps, 2,000 bootstrap draws, moment floor 0.02, P §§2--3, S §3.
\item CITES: Internal protocol and evaluation definitions, S §3, MS §§1,2z-ea. No external citation.
\item CAVEATS / REFUSED CLAIMS: Gate median-consistency distinct from endpoint predictive coverage. Historical mobility baseline. Overlapping origins and full-period inputs. No new gate measurement.
\item TRANSITION: Traceability from model and score to deposited output.
\end{skel}

% M4 · Computational assistance and author accountability · 110 words
\begin{skel}
\item JOB: Tool-by-role disclosure and human authorship record.
\item CLAIMS: [Development] AI assistance in coding, analysis, review and outline design. Human-authored final body prose. Author verification and accountability.
\item NUMBERS \& SOURCES: Existing draft: Claude Opus 5.5, Codex gpt-6-astra, Claude Fable 5.1, GPT-6 Pro. Later research: Astra 6.2, Fable 5.2, S introduction. Policy §3. Reconcile exact versions and roles against execution records before submission.
\item CITES: Policy §3, PNAS editorial policy. No fabricated BibTeX key.
\item CAVEATS / REFUSED CLAIMS: Distinguish earlier AI-assisted drafts from final human text. Include actual tools used for this outline. Verify any unresolved model ID. Deterministic matplotlib figures and schematic, zero generative imagery. Pangram screening.
\item TRANSITION: Reproducible artifacts and access terms.
\end{skel}

% M5 · Data, materials, and software availability · 100 words
\begin{skel}
\item JOB: Specify exactly what a reader can retrieve or regenerate.
\item CLAIMS: [Development] Code, permitted aggregates, score outputs, parameter provenance and figure scripts as deposit units.
\item NUMBERS \& SOURCES: R6 reference revision \texttt{fdaf0be}, S introduction. Four panel access records, MS §2z-di, existing draft availability section.
\item CITES: \cite{crowdtangle,baumgartner2020}.
\item CAVEATS / REFUSED CLAIMS: No CrowdTangle exports or page series, no redistributed Reddit panels. Page-ID permissions subject to owner verification. Verify archive source/date, snapshot DOI and public URL before printing.
\item TRANSITION: SI Appendix provenance and reproduction manifest.
\end{skel}
```

## 7. Companion SI Appendix blueprint · `pnas_si_template_9sc.tex`

Use the PNAS SI Appendix template, independent figure/table counters and the same `skel` switch, source keys and numeric registry. The main text carries every conclusion needed to evaluate the claim. The SI supplies definitions, full matrices, alternate intervals, failed checks and reproduction details. [PNAS SI template guidance](https://www.pnas.org/author-center/submitting-your-manuscript)

| Topic | Main text | SI destination and display manifest |
|---|---|---|
| Instruments, eligibility, exposure | M1, Fig. 1 | **SI1** · Table S1 panel/era/instrument/denominator/access matrix · Fig. S1 observation windows and eligible forecast horizons |
| Nine scalars and empirical complexity | Eq. 1–2, R1b, R3 | **SI2** · Table S2 parameter-to-moment, convention and empirical-object inventory · Fig. S2 fitted rank profiles, variance/IQR split, recovery controls |
| Complete 14-arm audit | Table 1, Fig. 2D | **SI3** · Table S3 all arms, restrictions, pooled and worst-stratum estimates, upper bounds and both verdicts · Table S4 full 119-cell grid per arm · Fig. S3 rank/volatility heat maps and coverage shifts |
| Three evaluation targets and external baselines | M3, R5a, Fig. 4A/B | **SI4** · Table S5 all Goal 1 metrics, medians and bands · Table S6 all 17 Goal 2 cells · Table S7 Gate v1 and historical mobility · Fig. S4 paired-origin and forecast calibration diagnostics |
| Directional rivals and item attribution | Eq. 3, Fig. 3 | **SI5** · Table S8 \(D,\rho,m_{21},m_{12}\), additive components, leverage and robustness · Fig. S5 matched-date, permutation, decile and shuffle comparisons |
| Rank, shape and concentration | Figs. 1, 2B, 4C/D | **SI6** · Table S9 re-selected/fixed head, newcomer replacement and share identity · Fig. S6 annual trajectories and paired ladder substitution |
| Literature rivals and failed extensions | R1–R5, D1–D3 | **SI7** · Table S10 classic Submissions-only matched rivals · Table S11 rounds 7–9 and screens S1–S5B outcomes · Fig. S7 two-timescale variogram improvement against endpoint losses |
| Provenance and portability | M4–M5, D4 | **SI8** · Table S12 source-to-cell, script, revision, access and AI-role manifest |

**SI1 · Panel construction and evidence status**

```latex
\begin{skel}
\item JOB: Reconstruct panel eligibility, permanent rank, observed denominators and calendar windows.
\item CLAIMS: [Development] Prefix-trained parameters inside pre-existing full-period candidate universes.
\item NUMBERS \& SOURCES: Four panels, $N=4K$, S §1.2. FB 86-week Era A floor. IG 52-week query apparatus, MS §2z-c. Horizons 4/3/5/5 by panel, P §3.
\item CITES: \cite{crowdtangle,baumgartner2020,gaffney2018}.
\item CAVEATS / REFUSED CLAIMS: Shared Reddit service and related communities. No independent four-platform replication. Source-specific masks and missing-horizon reasons.
\item TRANSITION: Identifying moments on eligible training observations.
\end{skel}
```

**SI2 · Moments, conventions, and parameter recovery**

```latex
\begin{skel}
\item JOB: Audit the five-module count and every input outside it.
\item CLAIMS: [Model-based] $\sigma_L$ from restricted lasting scale, $c_J$ from variance gap, $\phi,a_\xi,a_{\rm obs},b_T$ from variogram and rank profiles, $s_{\rm vol}$ from split halves, $a_{\rm abs},b_{\rm abs}$ from active-span absence.
\item NUMBERS \& SOURCES: $1+1+4+1+2=9$. Fixed weekly jump rate 0.02, inherited slope capped at $K$, 15\% core floor, 4,096-point innovation pool, 6 refinements/7 knots, S §§2.1--2.3, P §§2,5. Joint estimator zero-core recovery failure, A §2 S2.
\item CITES: \cite{fernholz2002,banner2005,working1960,abowd1989}.
\item CAVEATS / REFUSED CLAIMS: C2 removes both fitted empirical objects while retaining initial curve and applicable instrument floor. Weak identification of permanent versus slowly fading shocks.
\item TRANSITION: Apply each exact constrained refit to the same origin and cohort.
\end{skel}
```

**SI3 · Complete parsimony and mechanism audit**

```latex
\begin{skel}
\item JOB: Make every arm and both decision rules inspectable.
\item CLAIMS: [Ablation] P1 no exit, P2 tied slopes, P3 both, P4 plus flat lasting scale, P5 zero shared slope, P6 no absence. A1 flat lasting scale, A2 no volatility spread, A3 smooth variance, A5 Gaussian innovations, A6 analytic drift. C1 P4 plus analytic drift, C2 additionally Gaussian.
\item NUMBERS \& SOURCES: Parent plus 13 alternatives. Five paired origins, 39 members. Mean CRPS deltas in table order M0/P1/P2/P3/P4/P5/P6/A1/A2/A3/A5/A6/C1/C2: 0.00, $-0.08$, $+0.19$, $+0.12$, $-0.01$, $-0.03$, $-0.01$, $-0.10$, $+3.26$, $+0.20$, $+0.04$, $-0.26$, $-0.18$, $-0.19$ percent, P §3.
\item CITES: P §§2--4, internal comparisons only.
\item CAVEATS / REFUSED CLAIMS: P2 stand-alone branch. A arms relative to M0. Seven overlapping strata: all, head/mid/outer, three training-volatility terciles. Worst cell labeled with identity and horizon. Strict promotion also requires complexity saving and in-band coverage.
\item TRANSITION: Place the ablation losses against absolute structural and external benchmarks.
\end{skel}
```

**SI4 · Goal 1, Goal 2, and Gate v1**

```latex
\begin{skel}
\item JOB: Preserve absolute scores, bands, baselines, arm attribution and calendar alignment.
\item CLAIMS: [Development] Structure from full-length simulations. Individual scores on a common truth-defined cohort. Pooled survivor-conditional gate against train-window historical mobility.
\item NUMBERS \& SOURCES: Gate R6 0.089/0.306/0.113/0.178, Model A 0.103/0.257/0.123/0.188, historical mobility 0.147/0.869/0.158/0.165, FB/IG/Comments/Submissions, S §4.1, MS §2z-ea. G1 20 seeds, G2 17 cells, S §§4.2--4.3.
\item CITES: \cite{dietze2018,oreskes1994}.
\item CAVEATS / REFUSED CLAIMS: Model A stronger on IG gate error. Historical mobility stronger on Submissions. P4/C2 gate cells unmeasured. Include each origin, empirical interval, simulation quantiles and interval construction separately.
\item TRANSITION: Same-arm comparisons for persistence and asymmetric changes.
\end{skel}
```

**SI5 · Direction, calendar controls, and exact attribution**

```latex
\begin{skel}
\item JOB: Reproduce tail ratios, matched-window comparisons, variance and third-moment decompositions.
\item CLAIMS: [Observed] Additive count/per-item split conditional on the total-change tails. [Model-based] S3 fitted to marginal cumulants and gapped covariance. [Development] Run-length statistic reproduced by sign-preserving permutation.
\item NUMBERS \& SOURCES: Additivity residual $<10^{-10}$. $D_N-0.6D$ Comments $+0.015$ [+0.008,+0.022], Submissions $+0.009$ [$-0.007$,+0.025], A §2 S3. S3 uses $\kappa_3,\kappa_5$, fixed 52-week drift half-life, S §2.2. Run statistics Comments 1.328 versus permutation 1.360, Submissions 1.258 versus 1.299, S §5.
\item CITES: \cite{gllm2016,guvenen2014}.
\item CAVEATS / REFUSED CLAIMS: Preserve original total-change denominators. Distinguish entity-bootstrap from cluster-robust intervals. Separate exclusion of 2020 and July 2021. Three-parameter volume observation model fails residual-variance screen.
\item TRANSITION: From individual changes to arithmetic shares of a changing group.
\end{skel}
```

**SI6 · Geometry, replacement, and share accounting**

```latex
\begin{skel}
\item JOB: Reconstruct head selection, common denominators, stationary comparator and shares.
\item CLAIMS: [Observed] Share compression after annual re-selection. [Model-based] Observed spacing raises relative head turnover under matched dynamics.
\item NUMBERS \& SOURCES: Submissions top 78, annual shares 50.2/49.8/41.8/34.0\%. Comments re-selected shares 61.0/56.6/52.6/49.7\%, F4. Geometry $+0.061$ [0.031,0.091], MS §2z-dk.
\item CITES: \cite{gomez2023,fernholzfernholz2020,hagar2022}.
\item CAVEATS / REFUSED CLAIMS: Fixed-cohort decline expected under stationarity. $K/64$ arithmetic share distinct from $K/16$ forecast head. Source-specific blocks. No inference about user movement or redesign causation.
\item TRANSITION: Rivals assessed on the statistic and population each actually modeled.
\end{skel}
```

**SI7 · Classic rivals and negative results**

```latex
\begin{skel}
\item JOB: Preserve fair comparison sets and reveal attractive failed alternatives.
\item CLAIMS: [Model-based] Neutral copying freezes the Submissions head. Random rank jumps overshoot crossing balance. Fixed-ladder diffusion passes that diagnostic. [Development] Better aggregate lag fits can lose endpoint skill.
\item NUMBERS \& SOURCES: Classic Submissions suite $K=5000$, 212 weeks, 20 runs per rival. Neutral-copying top-ten turnover 0.04 [0.00,0.10]. Random jumps crossing 1.56 [1.47,1.62], F Suite B. R9-E 14/17 CRPS losses, MS §2z-eb. Five diagnostic screens plus S5B, A §§1--2.
\item CITES: \cite{bentley2007,acerbi2014,iniguez2022,stanley1996,gleeson2014,wu2007,ratkiewicz2010}.
\item CAVEATS / REFUSED CLAIMS: October classic suite has its own cohort and estimators. Preferential attachment, item novelty decay, Gleeson copying and popularity bursts as conceptual precedents only. Screen S3 distinct from model Common-S3.
\item TRANSITION: Link each result, including failures, to its reproduction record.
\end{skel}
```

**SI8 · Provenance, release, and future-panel interface**

```latex
\begin{skel}
\item JOB: Provide one source-to-display manifest and an explicit extension interface.
\item CLAIMS: [Development] Recorded result, evidence tier, interval, revision, restricted-input status, deterministic figure recipe and AI role traceable per display.
\item NUMBERS \& SOURCES: Four current panel keys. R6 \texttt{fdaf0be}, S introduction. Round 10A and 10B reports dated 2026-11-27. Model/version disclosure, Policy §3.
\item CITES: \cite{crowdtangle,baumgartner2020,hindman2018}.
\item CAVEATS / REFUSED CLAIMS: Round 10 report provenance pending canonical entry. Deposit identifiers and permissions pending author verification. Future records require their own authorized evidence tier.
\item TRANSITION: End matter, software identifiers, source index and references.
\end{skel}
```

## 8. Top five PNAS Board or referee objections & architectural pre-emptions

| Objection | Exact location | What the reader can inspect |
|---|---|---|
| **1. “The starting hierarchy is supplied. What has the model explained?”** | **I1, R1a, R2b, Fig. 1B–D, Fig. 2B, SI Table S5** | The starting curve is labeled as an input. Visible crossings, returning absences, turnover by depth and re-selected shares remain empirical targets. Fixed-ladder diffusion also passes crossing balance. The paired geometry intervention supplies a more discriminating comparison. |
| **2. “Nine hides tables and fixed choices. An eight-scalar rival has a better mean score.”** | **R3b–c, Table 1 rows P4/C2/P5, SI Tables S2–S4** | The reader can count the nine scalars, two empirical objects and fixed conventions, then compare two nine-scalar models and inspect P5’s −0.03% mean alongside its +3.21% worst volatility cell. P4’s +2.13% paired rank upper bound makes the strict-rule outcome visible. |
| **3. “The forecast evidence is recycled, or a parent result has been attributed to its child.”** | **I3, R5a, M1, M3, Fig. 4A, SI Tables S6–S7** | Prefix estimation, full-period candidate membership, full-era Facebook floor, five overlapping origins, the 39-member interval, direct R6 scores and empty P4/C2 gate cells. The Submissions historical-mobility win stays in the same table as the favorable R6 results. |
| **4. “A flexible asymmetry model has turned a platform difference into a causal story.”** | **R4a–c, D3, Fig. 3B–D, SI Table S8** | Common total-change denominators, four observed signs, matched shuffles, cluster intervals, matched-date Facebook, unidentified Instagram drift, permutation null and S3’s wrong Instagram sign. The weaker Submissions lower bound on the 60% volume attribution remains visible beside the positive conditional retention result. |
| **5. “A famous community or a declining fixed cohort cannot establish falling concentration.”** | **I1, R5b, Fig. 4B–D, SI Table S9** | Annual re-selection, newcomer replacement, the recorded top-\(K\) denominator, the source-matched stationary band, and a product identity linking post share to karma share. The reader can see a secular aggregate miss alongside a favorable S3 ordering of individual share shifts. |
