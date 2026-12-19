I've finished reading the core sources. The helper agent is still pulling the rival-model results from the SI model atlas and the four October literature reports. I'll write the memo once that comes back.

# How the nine-parameter model differs from earlier growth models, and what earlier models do on our data

*Read-only memo, 2026-11-28. I opened no data files. Every number below comes from the repository file named next to it. Citations outside the repository are standard references that I have not checked against the texts in this session.*

## 1. What earlier work already did

**Firms and cities.**
- **Gibrat** proposed proportional random growth. On its own it has no stationary distribution.
- **Gabaix (1999)** gets Zipf's law by adding a lower reflecting barrier.
- **Stanley, Amaral and colleagues (1996–97)** found two facts about firms. Growth-rate volatility falls with size, as size^−β with β ≈ 0.15–0.20. And growth rates follow a tent-shaped (Laplace) distribution, heavier-tailed than Gaussian.
- So two of our "new" ingredients, size-dependent volatility and heavy-tailed growth, already have a 30-year record in economics.

**Rank-based models (Fernholz and the Atlas tradition).**
- These models make an entity's drift and volatility depend on its rank.
- Fernholz & Fernholz (2020, eq. 2.17) gives the stationary slope as S* = σ²/(2g).
- Fernholz (2017) shows that the stationary shape depends only on the rank-specific parameters.
- Fernholz, Ichiba & Karatzas (2013) extend this to persistent differences between named entities.
- **GLLM (2016)** shows that homogeneous random growth produces transitions about an order of magnitude too slow. The 2026-10-19 SYNTHESIS (C2) applies their formula to our measured parameters. It predicts that the hierarchy outlasts its members by a factor of about eight. Comments behave that way; the submissions head does not.
- **Gomez (2023)** separates variance that grows with h from variance that grows with h².
- **Baker & Smyth (2026)** pose the same puzzle in equities. They predict the curve without fitting it, and conclude that turnover, not drift, keeps it stable (T2 Opus).

**Popularity on digital platforms.**
- **Huberman & Adamic (1999)**: web-site sizes from multiplicative growth with rates that differ between sites, plus sites being born.
- **Wu & Huberman (2007)**: novelty decay of Digg items.
- **Ratkiewicz et al. (2010)**: bursty popularity, modelled as preferential attachment plus random bursts of attention. This is a direct precedent for our rare jumps.
- **Gleeson et al. (2014)**: Facebook-app adoption needs a strong weight on recent popularity.
- **Blumm et al. (2012)** and **Iñiguez et al. (2022)**: ranking stability set by noise against fitness, and by how fast new entities flow in.
- **Bentley, Acerbi and colleagues**: neutral copying and the shape of turnover profiles.

Almost all of this work models items or popularity counts. It explains a distribution or a turnover profile. It rarely tests probabilistic forecasts for individual entities that persist over years.

**Online communities.** Halfaker et al. (2013), Ribeiro (2014) and TeBlunthuis, Shaw & Hill (2018) document rise-and-decline life cycles, including self-reinforcing decline. T1 Opus warns that we cannot treat decline as unrecognised.

**Hindman (2018), *The Internet Trap*, ch. 5.** It already poses our paradox: a stable structure despite enormous instability for individual sites. It already answers it qualitatively, saying churn "produces and maintains the power law" (p. 93), using Fernholz-type models. Two of its findings differ from ours:
- Small sites were far more volatile.
- The top ten rarely changed. On Reddit, a quarter to a third of the top ten is replaced each year.

These page references rest on Google Books snippets (SYNTHESIS §2) and need the author's check.

**Income dynamics and state-space models.**
- Income models (MaCurdy; Abowd & Card; Guvenen; Hryshko) split earnings into permanent, transitory and measurement parts. They compare fixed heterogeneous profiles (HIP) with restricted profiles (RIP).
- Guvenen et al. (2021) show that earnings changes are strongly heavy-tailed.
- In ecology, Knape (2008) and Dennis et al. (2006) warn that reversion, process noise and observation noise are only weakly identified jointly.

**Bottom line for positioning.** Each ingredient of our model has a precedent. The question also has a precedent (Hindman 2018; Boik, Greenstein & Prince 2019). The October synthesis says it plainly: the contribution is to measure the answer, separate what is automatic from what is not, and find what moves the hierarchy.

## 2. What `P4_m3_9sc` is, and where it departs

**The model.** Each entity's weekly log activity is X = L + ξ + ε (`common_rankdiff.py`):
- L is a lasting level. It moves by a rank-based balancing drift g(r), a scale-invariant diffusion σ_L (β = 0), and rare Gaussian jumps.
- ξ is a passing swing that decays by a factor φ each week (AR(1)).
- ε is white noise.

The nine fitted scalars (PARSIMONY_ABLATION_REPORT §5):
- σ_L, the lasting volatility;
- c_J, the jump variance;
- φ, a_ξ, a_obs and one shared slope b_T, which makes short-run noise larger lower down the ladder;
- s_vol, a persistent volatility multiplier for each entity;
- a_abs and b_abs, intermittent absence as a function of rank.

Forecasts come from a calendar-aligned Kalman filter.

**What is new is the combination and the test, not any one mechanism.** No prior model I know of puts all of these in one estimated system:
- Atlas rank-based drift, which keeps the ladder stationary;
- an income-style split into lasting, passing and measurement parts;
- compound-Poisson jumps on the lasting level;
- a persistent volatility temperament for each entity;
- censoring (absence) kept separate from death;
- every parameter tied to a declared moment;
- the same equations on four panels with no platform switches;
- scoring on prefix-trained, rolling-origin probabilistic forecasts of individual endpoints, stratified by permanent rank.

The Atlas and GLLM literature explains stationary shape and speed but does not forecast individuals. The platform-popularity literature fits items, not ladders of containers that persist for years.

**Five substantive departures, each tied to an ablation (Nov 27 suite, 5 origins × M = 39, 119 stratum-by-horizon cells; structure statistics over 20 seeds):**

1. **Lasting volatility does not depend on size; short-run noise does.**
   - Setting β = 0 costs nothing (mean X-CRPS change −0.01%).
   - Removing the single short-run rank slope (P5, 8 scalars) breaks both goals at once:
     - Reddit Comments rank-1 churn goes from 0.000 to 0.179 (data 0.028).
     - Submissions departures fall from 0.0126 to 0.0050 (data 0.0123).
     - RC h = 52 X-CRPS rises by 1.97%.
   - This departs from the firm-growth law (β ≈ 0.15–0.20). It may also explain Hindman (2018)'s finding that small sites are more volatile: in our data the size effect sits in passing noise, not in lasting change. Whether the 2018 model measured lasting or total variance is open (SYNTHESIS §2, owner item 1).
2. **Rare large lasting jumps.**
   - Without c_J (A3), Comments head X-CRPS at h = 52 rises by 6.81%, and head cov90 falls 6.7 points to 0.854.
   - Calibrating only to typical movement leaves weekly exits 29–68% too low (SUBSTANTIVE_INSIGHTS, Finding 1).
   - The new point is that rank turnover is a collective statistic driven by tail events. Heavy tails themselves are not new (Stanley; Guvenen; Ratkiewicz).
3. **A persistent volatility temperament for each entity.**
   - This is the most load-bearing scalar. Removing it (A2) raises mean X-CRPS by 3.26%, and by 19.43% for quiet entities on Submissions at h = 1.
   - Split-half correlation is 0.62–0.68 on all four panels.
4. **Absence is separate from death.** Without the two absence parameters (P6), Instagram's returning departures fall from 26.5% to 0%.
5. **C2 shows the fit is not carried by lookup tables.** `C2_9sc_pure_param` drops the 7-knot drift refinement and the empirical innovation pool. It keeps the forecasting result: mean X-CRPS −0.19% against Round 6, passing the noninferiority rule in all 119 cells.

## 3. What happens when the basic models are run on our data

These numbers come from two different suites. Do not combine them into one table.

**A. October 2026 null-world suite** (SI "Model atlas", RESULTS R7/R9/R12–R17; Reddit Submissions, K = 5,000, 212 weeks, 20 runs, plus comments for the heterogeneous worlds). None of these worlds is the nine-scalar model. The "calibrated model" column is the earlier generative model.

| model (prior tradition) | what goes wrong on Submissions |
|---|---|
| Size-blind random growth, Zipf ladder (Gibrat) | Persistence −0.02 vs data +0.17. Rank-1 weekly change 0.27 vs 0.07. Every rank turns over at one rate. |
| Firm-like volatility with reflecting floor (firm-growth / Gabaix-style) | Protects the top too much: top-10 turnover 0.13 vs 0.30. Crossing gain 0.51 vs 0.55. Persistence −0.07. |
| Neutral copying (Bentley/Acerbi) | Top-10 turnover 0.04. Rank-1 change 0. Boundary ratio 0.69, from an edge effect. Persistence −0.10. |
| Jumps to random ranks (close to Iñiguez-type replacement) | Boundary ratio 1.56; the only mechanism the ratio clearly excludes. |
| Fixed-ladder log-rank diffusion | Passes the boundary test (1.05), so that test cannot separate level growth from rank diffusion. |
| Same dynamics, data's ladder vs constant slope | The ladder alone raises K/64-vs-K/2 turnover by 0.061 (0.031–0.091). Top-ten turnover never exceeds top-25 turnover in any calibrated world. |
| Heterogeneous growth: fixed, decaying, common factor (HIP; FIK 2013; GLLM types) | Fixed form rejected on both ladders: objective 351 vs reference 95th percentile 15; 1,013 vs 29. All three give the wrong-sign faller-minus-riser gap (−0.04 to −0.10 vs +0.07). |
| Joint re-estimation (R16-B/R17-D) | Persistence recovered (+0.15 vs +0.17), but asymmetry still −0.07, boundary ratio 1.22, 2022 head share 0.50 vs 0.36. Rejected: mildly on Submissions, decisively on Comments. |
| Decline state (mirror of GLLM type switching) | The only form with the right-sign asymmetry on both ladders. But persistence only +0.075/+0.05 vs +0.17/+0.15, and head share 0.49–0.55 vs 0.36/0.51. |
| Out of period, every form | 2022 Submissions head share 0.488–0.512 vs observed 0.356. |

Not run on our data: Yule/Simon preferential attachment, Wu–Huberman decay, Gleeson-style recency weighting, and Ratkiewicz's bursts model. We should say so, not imply they were tested.

**B. November 2026 suite** (Round 6 scorecards and the Round 10 ablation, four panels).
- **Simpler versions of our own model fail in specific places:** homogeneous noise (P5), no volatility temperament (A2), smooth diffusion without jumps (A3), no absence (P6), and typical-movement calibration (Track A).
- **External baselines were scored against the 12-scalar Round 6 model, not the nine-scalar one:**
  - Rank-bin climatology: Round 6 wins 17 of 17 cells.
  - EWMA: Round 6 wins 15–16 of 17.
  - Gate v1 against historical persistence (GATE_LEDGER):

| panel | Round 6 | persistence |
|---|---|---|
| Facebook | 0.089 ± 0.037 | 0.147 |
| Instagram | 0.306 | 0.869 |
| Reddit Comments | 0.113 | 0.158 |
| Reddit Submissions | 0.178 | 0.165 (Round 6 loses) |

  - The ~500-parameter Model A scores 0.103 / 0.257 / 0.123 / 0.188. Given the error bars, "matches" is defensible and "beats" is not.

## 4. Caveats a referee will raise

1. **The rank-size shape is an input, not a prediction.** The drift is solved from the observed ladder's slope (`_closed_form_atlas_drift`), and the starting ladder is deconvolved from the data. By Fernholz's result, holding the stationary shape is then close to automatic. The real structure tests are turnover by depth, rank-1 churn, departure composition and head share. Even C2's "zero tables" uses the observed ladder, the deconvolved start and Facebook's daily noise floor.
2. **The nine-scalar model has none of the persistence the heterogeneous-growth rivals were built to capture.** It belongs to the homogeneous S2 family. On Reddit, the S2 scorecard gives gapped ρ −0.047 / −0.041 vs +0.145 / +0.155, and D −0.021 / −0.041 vs +0.132 / +0.222. In GLLM's terms it is a "too slow" model. It reproduces neither Reddit's asymmetric persistent decline nor the secular head compression:
   - Submissions head share 0.499 vs 0.356.
   - 52-week head share-shift correlation −0.44 for S2.
3. **It misses some structural statistics** (ablation report §4):
   - Instagram rank-1 churn 0.775 vs 0.392, worse than Round 6's 0.618.
   - Facebook departures 0.0444 vs 0.0331.
   - Instagram departures 0.1025 vs 0.1382.
   - Comments rank-1 churn 0.000 vs 0.028.
   - Submissions boundary ratio 1.004 vs 1.116.
   - C2 halves Comments departures (0.0074 vs 0.0159). C2 is a forecasting result, not a structural one.
4. **Fixed conventions are not counted as parameters:**
   - λ_J = 0.02/wk is fixed, not measured.
   - The jumps' rank scaling is inherited from b_T. This puts jump variance on Facebook's jump-free head and too little on the Submissions head.
   - Horizons of 52 weeks or less cannot tell permanent jumps from surges that fade over about a year.
   - A more honest count is "nine estimated scalars plus declared conventions and empirical inputs". The R6 docstring already says this.
5. **The "virtually 100%" result is relative and not yet on record.**
   - It is measured against Round 6 only, over 5 origins, with 90% upper bounds at t(0.90, 4).
   - Gate v1 has not been run on P4 or C2.
   - The ablation does not appear in MODEL_STATUS or GATE_LEDGER, and the round10_council folder is untracked.
   - Claims that the nine-scalar model beats EWMA or rank-bin are inferred from its small gap to Round 6; they were never measured.
   - The β = 0 restriction overrides a fitted β of 0.386 on Instagram.
6. **The two suites use different estimators for the same name.** For Submissions:
   - persistence is +0.17 (October, 13-week gapped) vs ρ +0.155 (November);
   - faller-minus-riser is +0.07 vs D = +0.222;
   - the boundary ratio is 1.04 (worlds' code) or 0.80 (registered estimator) vs 1.116 (November Goal 1).
   - The nine-scalar model has never been run as a column of the SI atlas under the same statistics. The 2026-10-19 SYNTHESIS (C6) recommended presenting the main model as one column among the others.
7. **Generality is limited.**
   - The panels come from two platform families.
   - Everything is DEVELOPMENT data. Rolling-origin wins are not out-of-sample confirmation.
   - Twitch has a stable top (Houssard et al. 2023), so fast incumbent turnover is not universal online.

**Defensible claim.** A nine-parameter model of homogeneous random growth, built from long-standing ingredients, matches the forecasting accuracy of the ~500-parameter Model A on four DEVELOPMENT panels. The ablation shows where each part matters: rank-dependence sits in passing noise, rare jumps drive turnover, and volatility temperament drives individual uncertainty. That turns the earlier qualitative answer into a measured one. The same model, like every homogeneous and heterogeneous rival we ran, cannot reproduce Reddit's asymmetric persistence or the 2019–22 decline in the submissions head's share. That is the departure the paper should name as unexplained.

**Before the paper quotes any nine-scalar number**, the Round 10 ablation needs a MODEL_STATUS entry and a Gate v1 run on P4 and C2. Both are your call, as is promoting P4 to the main model. Plan mode limited me to read-only work, so I wrote nothing to the repository; the outline is in the plan file. The working copy also has uncommitted changes from another session, including to `common_rankdiff.py`. I read that working-copy version, which may differ from the `fdaf0be` code the reports cite.
