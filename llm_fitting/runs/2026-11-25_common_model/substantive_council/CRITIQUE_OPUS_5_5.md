# Stylized-fact critique: `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`

This was a read-only review. I read only DEVELOPMENT records and archived outputs: MODEL_STATUS §2z-cm…§2z-eb, `REPORT.md`, the Fable/Astra/Opus round reports, `diag_variogram_shape.py` with its log, `diag_two_timescale.py`, the Round 6 `final_bench` gold JSON and `out_head_named.txt`. I opened no panel or sealed file and modified nothing. To keep the read independent, I did not open the earlier critiques in `substantive_council/`. Two calculations are my own arithmetic on archived outputs and are not recorded results; they are marked **[my arithmetic]**. Line references below are to the target document (`SI:n`).

---

## 1. Verdict table

| # | Verdict | Core stylized fact tested | Does the outsider's mental model match the evidence? |
|---|---|---|---|
| **1** | **OVERSTATED / FRAGILE** as written. The crossing-flow half is SOLID WITH SHARPER FRAMING. | A stable ladder is kept up by rank crossings. Lasting change is lumpy. Rare breakout jumpers cause most of the churn. | **Partly.** The flow half is true, but it is the textbook random-growth answer and close to an identity. "Rare *permanent* jumps at 1–2%/week cause 30–68% of churn" is not identified. The plateau test and the Track A ablation do not show it. |
| **2** | **SOLID WITH SHARPER FRAMING** | Volatility does not diversify with size. The head turns over fastest. | **Mostly.** That attention does not diversify (γ ≪ 0.5) is robust on Reddit. "Unlike firms" is fragile. "Top turns over fastest" holds on Facebook and Comments, but not on Submissions apart from one 10-slot data point. |
| **3** | **SOLID WITH SHARPER FRAMING** | Lasting variance runs through reach per item (E) on the Meta panels and through item counts (N) on Reddit. Reddit has about 1-year drift and an asymmetry in which declines persist more than gains. | **The facts yes; the typology and mechanism no.** "Two platform architectures" is really a contrast between two platform families, confounded with who produces the items. The hook mechanism is a candidate, not an established cause. Read against its own null, Instagram's sign is the reverse of how the document describes it. |
| **4** | **SOLID WITH SHARPER FRAMING** | Holding rank #1 and holding share can come apart. | **Yes for the existence claim, which is rock-solid.** But "74% of 2019 leaders fell" is what a stationary world produces. The participation result is an accounting identity, and "contributors migrated" is an interpretation of it. |
| **5** | **SOLID WITH SHARPER FRAMING** (5.2 solid, 5.1 overstated, 5.3 is methods) | Two transient clocks, a persistent volatility temperament, and a predictability ceiling. | **Temperament: yes.** "Two distinct clocks" reads a parametric convenience as a physical fact. The parsimony frontier is a statement about models fitted on development data, not about attention. |

---

## 2. Deep audit (load-bearing issues only)

### Finding 1

**1a. The "paradox" is the textbook answer, and the boundary test excludes less than claimed.**
- `SI:18` says "Standard intuitions fail here." The record says otherwise:
  - The owner adopted the GLLM frame, with durability presented "as a property of homogeneous random growth" (§2z-dm).
  - Gomez (2023) "already contains the displacement law", and novelty claim (a) was withdrawn (§2z-db).
  - *The Internet Trap* ch. 5 already "proposes that churn produces and maintains the power law" (§2z-dl).
  - The referees' wording was "The answer is largely automatic in random-growth theory" (§2z-dk).
- `SI:70` claims the boundary test establishes motion in log-level space. But fixed-ladder log-rank diffusion passes the test at 1.05 (1.01–1.11). The record already narrowed the claim: "excludes jumps to random ranks and local swaps… What separates it from level growth is that the ladder moves" (§2z-dc §4). The evidence for level dynamics is therefore the moving ladder, which is Finding 4, not the boundary ratio.
- The 95–99% crossing share of exits is reproduced by every fitted model: Round 6 S2 gives 95.3% on Facebook and 97.7% on Submissions (`final_bench` gold JSON). It describes mature platforms with few deaths. It is not evidence for a mechanism.
- At the Submissions head, the crossing gradient net of c_K is negative (−0.0009 to −0.0019, §2z-dk G5). Crossings there *added to* the decline. "Offsetting the downward slide" (`SI:38`) is therefore not universal.
- **Revision:** "Rank by rank, the hierarchy behaves as homogeneous random growth predicts (Gabaix, Fernholz, Gomez, Hindman 2018). What is new is the measurement at the boundary and the departures from it."

**1b. The flat Var/IQR² plateau is not "the exact fingerprint of permanent jumps" (`SI:47`).**
- **It is not model-free.** The dashed "null" is a simulated S2 world fitted by `estimate_common` (`diag_variogram_shape.py`).
- **The excess appears at h = 1, where permanent jumps cannot produce it.** On Submissions, σ_L0 = 0.091 gives about 0.004–0.008/week of lasting variance. Even a 55% jump share is ≤ 0.0045/week. The pooled 1-week variance is 0.135, with an IQR-variance of 0.032. Jumps can therefore lift the ratio by at most about 0.14 of the observed 2.6 excess (4.28 against a null of 1.68), and by at most about a third of the band-0 excess. **[my arithmetic]**
  - The h = 1 excess kurtosis is 178 pooled and 1,132 in band 1. That is a handful of one-off transient spikes; r/place held #1 for two weeks.
- **Pooled ratios are inflated by mixing bands.** Within-band values on Submissions are 2.0–3.0, not 4.3.
- **The ratio is not flat on Facebook.** It falls from 2.46 to 1.90 (pooled) and from 1.83 to 1.49 (band 0) over h = 1→13, roughly parallel to the null.
- **At long lags the excess is real evidence of heavy-tailed lasting moves.** But h ≤ 52 cannot separate *permanent* jumps from surges that fade over about a year. The program's own two models disagree on this:
  - S2 books the variance as permanent jumps.
  - S3 sets `jump_lam = 0` and books it as fading surges at the 52-week grid ceiling plus drift (§2z-ea, §2z-dy).
  - The examples in Nugget 1C (r/place, Eldenring, ukraine, Superstonk) are event-driven surges, not demonstrated permanent shifts.
- **Revision:** "Long-run change is heavy-tailed. A minority of large moves carries a third to a half of lasting variance in the body of the ladder (about zero at the Facebook head). The typical entity moves 15–40% less than a Gaussian with the same variance would. Whether those large moves are permanent or fade within about a year is not identified."

**1c. The "Collective Churn Paradox" ablation is confounded, and its comparison constant was chosen on scores.**
- **Track A is not a jump ablation.** It re-estimates (σ_L, V_ξ, **σ_obs**) to match IQR (FABLE_REPORT §2.2), so it also shrinks the transient noise that drives much of weekly exiting.
- **The clean comparison points the other way.** Delivering the same lasting variance smoothly (Round 4, variance mode) *over*-predicts departures on Facebook (0.044 against 0.033).
- **Departures depend on the jump rate convention.** At a fixed jump budget, Comments departures are 0.027, 0.017 and 0.013 for λ_J = 0.005, 0.01 and 0.02 (FABLE_REPORT §5.5). The share "caused by jumps" is set by that convention.
- **λ_J = 0.02 was selected on Goal 1 scores.** Fable declined to switch to it because doing so "would select the constant on Goal 1 scores" (FABLE_REPORT §1, §5.5). Round 6 adopted it anyway (§2z-ea).
  - So the bold "Boundary Ratio (Target 1.000) 0.993–1.015" in Nugget 1B is partly selected, on top of being a near-identity.
  - The same Round 6 model over-predicts exits by about 32–34% on Facebook (4.38% against 3.31%) and Submissions (1.70% against 1.20%).
- **Revision:** "Collective statistics (crossings, exits, turnover) are governed by the full mean-square lasting variance, tails included. Typical-entity forecasts are governed by the robust core. A model calibrated to the typical entity under-predicts churn; one calibrated to the mean square over-moves the typical entity." Drop "a rare breakout competitor jumped past them."

### Finding 2

**2a. The firm contrast is the fragile part.**
- Raw β is badly attenuated: a planted 0 is recovered as 0.062, and a planted 0.2 as 0.094 (§2z-dj R7).
- Lasting β by ladder:
  - Comments: 0.047 (0.025–0.078) in §2z-dc, and 0.13 recovery-checked in §2z-dq.
  - Submissions: undetectable (§2z-dq).
  - Facebook: spans only a 3× size range.
- §2z-dk's own wording is "below firms on submissions and Facebook, **possibly overlapping on comments**."
- `SI:84` contrasts "falls only 1.6×" with 3.7×, but 1.6× implies β ≈ 0.07. With the document's own 0.13 it is 2.3×.
- γ ≪ 0.5 does not separate attention from firms either: firms' β of 0.15–0.20 is also far below the independent-portfolio 0.5.
- **The robust core is under-used.** The document cites only γ for engagement per item (E). On Comments, E carries 5% of lasting variance. The channel that carries the variance is item counts, and γ for items is 0.065 (Comments) and 0.078 (Submissions), with items' share of variance 0.86 and 1.05 (§2z-dc §6). That is the load-bearing evidence.
- On Facebook, γ over 800→2,401 posts per quarter (CI −0.035 to 0.25) is uninformative. "Independent posts" is also a straw-man null for one producer posting to one follower base.
- **Revision:** "Neither attention nor firms diversify like a portfolio of independent parts. On Reddit, both the number of contributions and the engagement per contribution fail to diversify (γ 0.04–0.12 against 0.5). Attention is at most as diversified as firms, and probably less."

**2b. "Top turns over fastest" rests on 7–9 replacement events and has no bands.**
- Facebook uses 26-week blocks over T = 86, giving 2 transitions × 10 slots: 7 of 20 replaced. Reddit gives 8 of 30 and 9 of 30. The empirical values carry no bootstrap bands, although AGENTS.md says head claims need bands.
- Submissions is flat below the top 10: K/64 is 17.9%, *below* K/16 at 18.9%.
- The R9 geometry isolation was run on Submissions. It predicts a K/64 − K/2 gap of +0.061, but the data show +0.026.
- Round 6 S2 gives a Submissions top-10 turnover of 0.165 [0.10, 0.235] against an empirical 0.30 (`final_bench` gold JSON).
- The gradient holds clearly only on Facebook (31.5% → 20.5%, n = 54 at K/64) and Comments (20.9% → 15.4%, n = 195).
- R9 also shows that size dependence moves top-10 turnover by only 0.01–0.03. Declined claim #1's replacement ("geometry plus weak size protection *together*") therefore still over-credits size.

### Finding 3

**3a. The "architecture" typology is really about who produces the items.**
- On Facebook, N is one producer's posting schedule: a policy variable over a 3× range. On Reddit, N is how many members contribute. The inversion follows from that difference by construction, as much as from "feed vs community."
- The four panels are also two families: Meta via CrowdTangle with interactions, against Reddit via Pushshift with karma.
- `SI:129` uses Instagram's σ_obs of 0.84 as evidence that algorithmic distribution is noisy. Yet `SI:115` concedes that Instagram's noise cannot be separated from query censoring.
- To the document's credit, the R19 matched-dates-and-length comparison (§2z-dv) and D3 (§2z-dy) remove the era and panel-length confounds for the drift divide. That part is strong.
- **Revision:** "Where one account produces all of a unit's items, lasting change runs through reach per item. Where many members produce them, it runs through how many contribute."
  - The test that separates the two readings is Facebook Groups against Pages: same platform, many producers against one.
  - YouTube (one producer, feed distribution) should be E-dominant.

**3b. The hook mechanism is stated as established. The record says it is not.**
- §2z-dv: "'surges sufficient' NOT met". Surges end the largest gains' persistence but push year-apart persistence below the floor.
- §2z-dx: S3 misses decline runs (1.06–1.09 against 1.24–1.28) and leverage (0.89–0.90 against 1.11–1.13), "confirming a residual negatively skewed decline tail."
- §2z-dy: S3's ρ is 0.104/0.088 against 0.145/0.155, and its Submissions D is 0.163 against 0.222.
- D11 (§2z-ea): S3's lasting law is collinear on Reddit, with 5–6 of 7 bands at zero.
- **Revision:** keep the fact at full strength. D = +0.13 / +0.22, about 3× the homogeneous null (§2z-ds). It is robust to:
  - cluster bootstraps, at every origin;
  - excluding terminal collapses (§2z-dq E);
  - excluding 2020, and separately excluding July 2021.

  Then name drift plus fading surges as the leading candidate: it reproduces the sign and 70–110% of D, but not persistence or leverage. The plain-English model should be: "A big rise is part lasting drift and part a spike that fades. A big fall is mostly lasting drift, so a big fall is the more reliable signal." "Declines persist" suggests a behavioural decline state, which the sign-preserving permutation null rejected (§2z-dy D2).

**3c. Instagram's asymmetry is misread.** Excess persistence relative to each panel's own Round 6 S2 null (20 seeds, `final_bench` gold JSON) **[my arithmetic]**:

| Panel | Falls (excess over null) | Rises (excess over null) | Reading |
|---|---:|---:|---|
| Comments | +0.222 | +0.068 | declines persist more |
| Instagram | +0.031 | +0.113 | **gains** persist more |
| Facebook | −0.024 | −0.076 | gains revert extra |

- On Instagram, falls revert *less* than the null predicts. So the "dips snapping back" reading (`SI:158`) does not fit; Instagram mirrors Reddit, with big gains sticking.
- The two "feeds" then sit on opposite sides of the asymmetry, which does not line up with the feed/community split.
- Report it as an unexplained sign reversal, with T = 52 and censoring as caveats.

**3d. Facebook's σ̂_d = 0 is a clamp, not a measured zero.** The underlying net gapped covariance is significantly negative (z ≈ −5): Facebook's year-apart changes revert *more* than the transient model allows. Say "no drift, and excess reversion." It is a stronger contrast, stated accurately.

### Finding 4

**4a. A fixed cohort of leaders loses share in a stationary world.**
- In a neutral world, the lagged within-term for the top 100 is −0.082 per year. The record's verdict: "leaders lose ground is neither cleanly measurable here nor a finding" (§2z-dc Test A).
- So "74% fell" and "50.2% → 25.0%" are not the evidence.
- The evidence is that the re-selected head share fell (50.2% → 34.0% on Submissions; 61.0% → 49.7% on Comments), far outside the stationary band (S2: 56.6% [49.0, 64.2]).
- Equivalently: **newcomers replaced 36% and 46% of incumbents' loss, against about 100% in a stationary world.** Lead with that.

**4b. The "smoking gun" is an identity.**
- Head share = item share × relative karma per item (0.224 × 2.25 = 0.504; 0.087 × 3.92 = 0.341). The fall runs entirely through items, and that is accounting, not a mechanism.
- Karma per post rising while post counts halve is also the signature of selection: fewer, more filtered posts.
- The loss is concentrated. The top-10 losers carry 66% of it: meme communities (memes, dankmemes, PewdiepieSubmissions, Animemes) plus closures, with The_Donald and PewdiepieSubmissions going to 0.0 (`out_head_named.txt`).
- **Revision:** "The head's fall ran through how much was posted there (33M → 17M posts while the top 5,000 grew 149M → 197M), not through engagement per post, which rose. Migration, moderation and closure are not distinguished without user-level data."
- Also, `SI:189` says "accounts for… slope 0.88." With same-year slides plugged in, that is mostly accounting; the only non-accounting part is the crossing term (§2z-cm).

### Finding 5

**5a. "Two distinct clocks" is a convenience fit.**
- φ_fast = 0.35 is fixed, not estimated.
- The fit is to *band-pooled* structure functions. Entities each with one clock but different clocks produce the same two-exponential variogram, and Finding 5.2 itself establishes persistent entity heterogeneity in short-run variance.
- The null plant is a homogeneous Gaussian single-AR(1) world, with no jumps and no heterogeneity (`diag_two_timescale.py`). It cannot test either alternative.
- The lag-1 residual depends on lag weighting (§2z-eb).
- The model lost 14/17 CRPS cells.
- Spec-B rules out sampling noise, not mixing across entities.
- **Revision:** "Transient relaxation is not single-exponential: either several timescales or a mixture of entities with different timescales." Drop "news clock" and "cultural wave."

**5b. Temperament is solid.** The evidence: split-half correlation 0.62–0.68, the Poisson placebo, a within-tier variance ratio of 2.85–3.85×, a correlation with forecast-miss size of 0.24–0.32 out to 52 weeks, and the lasting ratio is weakly identified (0.58–1.20×). Present it as the attention analogue of volatility heterogeneity, which is well known in finance. What is new is that it persists at fixed permanent rank and lives in short-run swings.

**5c. The parsimony frontier is a methods point.** It comes from about 30 candidates scored on the same gate+gold triad, using rolling origins inside the panels the model was designed on. The substantive claim to promote instead is buried at `SI:231`: beyond a month, individual direction is forecastable mainly through mean reversion of spikes, plus about 1-year drift on Reddit.

---

## 3. Claim-boundary audit

**Overclaims that leaked into the main prose despite the caveats:**
- `SI:18` "Standard intuitions fail" (see 1a).
- `SI:18` "matches or outperforms… out of sample." These are development rolling-origin results after nine rounds of selection. The differences are within one split SD (Submissions 0.178 ± 0.066 against 0.188), and the model trails persistence on Submissions (0.165). Say "matches, on development data."
- `SI:14` "a quarter to half of *all recorded* attention." The denominator is the top-K total, not the platform.
- `SI:16`:
  - The 27–35% top-10 turnover compares 13-, 26- and 52-week blocks.
  - Facebook's #1 flipping in 51.8% of weeks is mostly transient noise between near-ties; S2 with σ_obs = 0.49 reproduces 0.46–0.48. Use block-level lasting statistics in the opening.
- `SI:39` "1–2% of outlets per week… leap… and stay there." This is a convention, and the document itself disowns it at `SI:72`.
- `SI:46–47` "Model-Free" and "exact fingerprint"; `SI:58–63` the bold "Target 1.000"; `SI:253` "leaps drive 30–68% of churn."
- `SI:83` "break that rule completely"; `SI:255` "contrasting sharply with *The Internet Trap*."
  - The contrast rests on checks of Google Books snippets (§2z-dl), across a different era, metric and method.
  - As the book's author, the owner can verify it directly.
- `SI:127` "platform architectures"; `SI:131` "produces the hook"; `SI:158` the Instagram reading.
- `SI:171` "decentralized *because* contributors migrated."
- `SI:200` and `SI:227` "two distinct clocks… genuine 1–2 week wave."

**Declines to add to the list:**
- that jumps are permanent, or that their rate is measured;
- that the boundary test distinguishes level dynamics from rank dynamics;
- that feed vs community is an architecture effect;
- that the two clocks are distinct physical processes;
- that a fixed cohort of leaders losing share is evidence of anything.

**Where the document is too cautious about something rock-solid:**
- **Reddit asymmetry.** Add collapses-excluded (§2z-dq) and the matched-date Facebook control (R19). It is the paper's best claim and should be stated without hedging.
- **Reddit no-diversification.** Lead with γ for items, which the document does not cite.
- **The matched-length, matched-date drift divide between Facebook and Reddit** (D3 and R19). This is clean and could be promoted.
- **Rank ≠ concentration as an existence proof.** No hedge is needed.

---

## 4. Top five revisions, in priority order

1. **Rebuild Finding 1** around what the record proves:
   - Random growth confirmed rank by rank, with the precedents cited.
   - Heavy-tailed lasting change, with permanence unidentified.
   - Collective statistics need the full variance, typical-entity statistics the robust core.
   - Remove "permanent", "1–2%/week", "the breakout jumper pushes everyone down", "Model-Free", "fingerprint", and the Round 6 boundary column.
   - If the churn attribution is wanted, run the clean ablation on development data, which needs no permission: Round 6 meta with `jump_lam = 0` and (φ, V_ξ, σ_obs) held at their mean-square values, plus a λ_J sweep at a fixed jump budget.
2. **Recast Finding 3's typology as production structure** (one producer against many), with a pre-registrable discriminating test (Facebook Groups against Pages; YouTube). Demote the hook mechanism to leading candidate. Correct Instagram using the null-relative reading. Drop Instagram's σ_obs as evidence about architecture.
3. **Anchor Finding 4 on the stationary benchmark:** newcomers replace about 100% in a stationary world against 36%/46% observed, and the head share falls outside the model's band. Present the N×E split as an identity whose cause is unidentified.
4. **Fix Finding 2:**
   - Lead with γ for items on Reddit.
   - Demote the firm comparison to "at most comparable."
   - Fix the 1.6× / 3.7× inconsistency.
   - Put bands on the empirical turnover-by-depth values and limit "top fastest" to Facebook and Comments.
5. **Finding 5:** demote two clocks to "not single-exponential." Promote temperament and the ceiling on forecasting direction. Move the parsimony frontier to Methods.
