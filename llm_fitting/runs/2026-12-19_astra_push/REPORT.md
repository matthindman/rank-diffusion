# Which declines last?

**Technical handoff · 19 December 2026 · exploratory DEVELOPMENT**

[Morning report](MORNING_REPORT_ASTRA_6_3.md) · [Original plan](DESIGN.md) · [Commands, checks and failed runs](REPRODUCE.md) · [Status entry](STATUS_ENTRY.md)

The paper and the Dec 17–18 diagnostic seem to disagree about the direction of persistence. They ask different questions of different people. The cleanest way to separate them is to select communities using their past, wait until both measurements of the first change are over, and measure *different activity* during a later year. Then strip away the activity magnitudes and ask whether the same orderings would look plausible in reverse.

## 1. Tests fixed before new measurements

The hypotheses and thresholds in [DESIGN.md](DESIGN.md) were frozen locally at `de32e3f`. The planning evidence included the draft and earlier diagnostics. These tests reuse exposed data. All intervals in this report are central 90% bands. The conventional data order in a pair of numbers is comments, then posts. “Posts” means Reddit submissions.

| Prediction | Verdict | Result |
|---|---|---|
| I1. A low starting observation explains at least half of the positive retention gap on both Reddit streams and ≥1 Meta panel | **Fail** | The reference contribution was 2%, 17%, 2% on Facebook and 47% on the censored Instagram comparison. |
| I2. Moving the reference cuts both Reddit gaps below 0.20 | **Fail** | +0.624 [0.575, 0.680] and +0.671 [0.598, 0.750]. |
| I3. Smoothed annual decline continuation exceeds 0.08 and the single-week quarterly version in both | **Pass** | +0.132 vs −0.138 and +0.221 vs −0.053 using the same eligible rows for both outcomes within each design. |
| I4. Transients, permanent steps and sustained decline give the specified distinct signatures | **Pass** | All median predictions met over 40 paired seeds, including the sign reversal for positive spikes. See §3. |
| II1. Own-stream continuation D exceeds 0.08 with past membership and unconditional follow-up | **Pass** | +0.267 [0.209, 0.327] and +0.250 [0.174, 0.336], co-movement cluster bands. |
| II2. D across streams exceeds 0.05 both ways, ≥4 positive dates, entity bands above zero, later losses and shuffled medians within ±0.02 | **Pass** | +0.266 and +0.299. All five dates positive in each direction. Identity shuffle medians +0.002 and +0.001. |
| II3. More than half the cross-stream gap comes through the other stream's volume in both directions | **Fail** | 42% for comments → posts and 74% for posts → comments. |
| II4. Corroborated falls predict ≥0.10 more own log decline and ≥5 points more losses of standing in both directions | **Fail** | Additional declines 0.080 and 0.140. Extra losses of standing +5.5 and −1.6 points. |

## 2. New evidence from the same communities

**Membership.** The two raw DEVELOPMENT weekly censuses contain 26,458,264 and 53,723,472 records. Exclude 38,347 comments rows on the initial partial Monday. Use the same 212 Mondays, 2018-12-03 through 2022-12-19. For every weekly ranking, sort by the reported metric descending with the exact source key breaking ties. At each start, sum all earlier credits \(N_t+1-r_{it}\) when present, zero otherwise. This is the absence-penalized mean-rank ordering. Select 4K then recompute permanent order inside that buffer and take K (12,500 and 5,000). Join exact keys and dates. The intersection is 4,832–4,855 before the presence screen. Five cohorts contain 5,241 distinct communities in total. [Census manifest](intake.json) · [Independent SQL reconstruction](audit_final.log)

**Timing.** Let A, B, C and F denote 13-week blocks starting at offsets 0, 52, 78 and 130. Between the end of B and the beginning of C, 13 weeks go unused. Require ≥12 observations in A and B in both streams. Average log(1 + weekly metric) over the observed weeks there. For C and F use the complete calendar with zero recorded activity for missing rows. No outcome screen. Center the initial change \(x=B-A\) and later change \(y=F-C\) by start and permanent tier of the source (cuts K/16 and K/4). In each bottom or top tenth of x, the continuation slope is mean y divided by mean x. D is the falling slope minus the rising slope. A positive D can also arise when gains reverse, so both slopes matter. No prospective gate was evaluated.

| Start | Eligible | Comments → posts D | Posts → comments D | Later post change after a fall | Later comment change after a fall |
|---|---:|---:|---:|---:|---:|
| 2019-03-04 | 4,727 | .058 | .152 | −.268 | −.397 |
| 2019-06-03 | 4,742 | .206 | .151 | −.463 | −.512 |
| 2019-09-02 | 4,725 | .294 | .206 | −.548 | −.530 |
| 2019-12-02 | 4,729 | .378 | .448 | −.512 | −.527 |
| 2020-03-02 | 4,736 | .396 | .537 | −.465 | −.497 |
| **Equal date weights** | | **.266** | **.299** | **−.451** | **−.493** |

The source-fall and source-rise slopes are .337 and .070 toward posts, .344 and .045 toward comments. Later gains cool most in the last placements. In the earliest placements winners also continue to grow. The stronger late asymmetry partly reflects their change of sign. Leaving out one start gives D ranges [.234, .319] and [.239, .335]. Removing any one of the four consecutive follow-up quarterly changes leaves about .183 and .204 or more. These are overlapping observations from a single period. [Every date](paired_origins.csv) · [Quarter contributions](quarters.csv)

**Uncertainty.** Across 1,000 resamples the same multiplicity follows each identity across dates. Recompute the tier means and decile thresholds conditional on rosters and tier labels. Entity bands [.202, .336] and [.230, .357]. Resampling 50 groups of communities that move together gives [.205, .336] and [.236, .361]. For that sensitivity the groups use 15 leading components of scaled weekly differences, clipped at ±5, and k-means with a fixed start. The whole-history groups enter uncertainty only. Clusters can miss dependencies, and neither calculation resamples calendar history. Reassigning the future within tier and date gives [−.047, .049] and [−.036, .038]. Shuffling breaks longitudinal dependence and is a diagnostic control.

**Other checks.** Cross-stream D is .246/.282 requiring future presence, .227/.297 selecting on the source alone, .263/.298 excluding the two flagged score weeks, .190/.232 clipping future changes to ±log(10), and .325/.413 under overlap weights by tier and change size. Counting items in both trigger and outcome gives .126/.298. With the original karma triggers, substituting future log item volume gives .112/.219. Its difference from half the karma response is −.021 [−.040, −.004] and +.070 [.048, .094]. The residual is a log-score-per-item proxy. The decomposition is arithmetic and cannot isolate audience demand. [All results](paired_summary.csv)

**Corroboration failed.** Within the falling tenth, split the other stream's contemporaneous move into halves by source-loss quintile, tier and date. Loss severity still differs by .20/.10 log units. Controlling linearly for initial loss and B level leaves additional later changes of −.142 [−.260, −.028] and −.149 [−.284, −.006]. The adjusted differences in probability of being outside the final quarter's source top K are +5.0 [2.2, 7.8] and −0.5 [−3.0, 1.9] percentage points. These conditional bands use identity-level regression contributions. The outcome is standing in the last block, without modeling an exit hazard. [Balance and estimates](corroboration.csv)

### A concrete risk comparison chosen after seeing D

[Challenge plan](CHALLENGE.md) · [Figure](other_activity.png) · [Estimates by date and specification](match.csv) · [Re-estimated weights](rebalance.csv)

Compare the same outcome in the other stream after a fall versus a comparable rise. The outcome is a decline by at least half from a **positive raw 13-week total** in C to the total in F. A zero base counts as no event. For each stream, impose the larger absolute decile threshold symmetrically. Match initial moves by 0.2-log size bins, tier and prior volatility thirds in both series. Prior volatility is the median absolute weekly change before A. A middle group has |x| ≤ .10. Drop unsupported cells. Exponentially tilt the weights to equal means of prior log ranks, levels and volatilities, opposite mean x of equal size in the tails and mean x zero in the center. This balances first moments. Exact bin masses can change after tilting. The mean maximum gap between weighted empirical magnitude distributions is about .05.

| Source → later measure | After fall | Middle | After rise | Difference in points [cluster band] | Range over five starts |
|---|---:|---:|---:|---:|---:|
| Comment → post karma | 38.5% | 15.3% | 18.0% | **20.4 [16.7, 23.9]** | 12.8–26.9 |
| Post → comment karma | 36.5% | 12.5% | 14.0% | **22.5 [18.4, 25.8]** | 14.8–28.0 |
| Comment → post count | 26.3% | 11.2% | 13.5% | **12.8 [9.7, 15.4]** | 8.5–15.5 |
| Post → comment count | 28.0% | 10.7% | 13.1% | **14.9 [12.1, 18.2]** | 12.1–18.4 |

Differences use unrounded rates. The overlap mass before tilting is 56–57% of a nominal karma tenth and 60–63% for counts. Mean minimum effective group sizes range from 276 to 308. No individual weight exceeds 1.9% in the primary comparisons. Bands above repeat selection of tails, matching and tilting conditional on the eligible cohorts, 500 identity and 500 cluster draws per comparison, no fitting failures. Fixed-weight bands in [match.csv](match.csv) are similar. Restricting to positive bases changes the four gaps to 20.9, 22.5, 13.0 and 15.1 points. Requiring ≥12 observations in both later blocks and rematching leaves 17.2, 18.5, 10.2 and 14.1 points.

**What follows from the comparison?** An odd conditional growth response to x, even nonlinear momentum, has the same midpoint at ±x as its value at zero under perfect balance. Here the mean of the two later log changes minus the matched middle is −.250 [−.360, −.128] and −.277 [−.336, −.226] for karma, with fixed-weight cluster bands. Clipping changes to ±log(2) leaves −.080 and −.121. The [40 controlled simulations](symmetry_plants.csv) yield median −.004 [−.038, .035] under odd momentum with heterogeneous heavy tails and −.222 [−.259, −.185] with an extra decline response. This challenges a simple symmetric account. Partial balance, latent differences and common shocks can also move the midpoint.

**Limits of the interpretation.** Initial changes correlate about .81. After adjusting for the target's own history, only 0.5–4% of the karma fall-versus-rise comparison has estimated group probabilities in [.1, .9] using linear or flexible cross-fitting. Even the sign of one incremental growth estimate changes. The second series validates where the signal appears. Evidence for incremental forecasting value beyond its own history is weak. [Residual comparisons](increment.csv)

The [equal-weight decomposition](modes.csv) also failed a strong prediction in [FOLLOWUP.md](FOLLOWUP.md). The common half-sum of changes has D .273 in karma and .225 in counts, with rank correlations .201 and .175. The half-difference has low correlations −.027 and .049, yet its D is .076 [.031, .151] and .201 [.135, .264]. Both exceed the proposed .05 cutoff. The simple equal-weight reduction misses asymmetry in the mix. [Unmatched risk and doubling checks](risk.csv) use log(1 + total) or mean weekly log(1 + activity), unlike the integer comparison above.

## 3. Why the apparent reversal is real in the old sample

[Figure](two_tests.png) · [Reference decomposition](anchor.csv) · [Annual reconstruction](annual.csv) · [Full factorial](factorial.csv) · [All 192 design × start cells](factorial_origin.csv)

A permanent step with no later movement has retention one and continuation zero. A statistic using the same starting observation twice can also report high retention after a temporary trough. For the Fork B calculation, A and B are single weeks 13 weeks apart. Identify a large change x if it exceeds three own scales in absolute value, using the leave-event-out median absolute centered change divided by .6745. Within each sign the through-origin slope is Σx(F−A)/Σx². F is 52 weeks after B, 13 on the censored Instagram comparison. Here the gap is **rise minus fall**, the opposite sign convention to D.

| Panel | Replicated D | Rise / fall retention | Retention gap [identity band] | Comparable gap with prior data | Part from P−A | Remaining F−P |
|---|---:|---:|---:|---:|---:|---:|
| Comments | .132 | .984 / .359 | .625 [.582, .673] | .635 | .012 | .624 |
| Posts | .222 | 1.035 / .181 | .855 [.791, .912] | .804 | .133 | .671 |
| Facebook | .031 | .842 / .397 | .445 [.215, .620] | .386 | .006 | .380 |
| Instagram §2z-c | −.087 | .880 / .262 | .618 [.511, .701] | .611 | .285 | .327 |

The original results agree within the .005 tolerance. For the last three columns require a reference P with ≥3 of the four preceding weeks. The same x, event sample and reference centering give F−A = (P−A) + (F−P) exactly before rounding. The rise advantage persists when P ends four weeks earlier (.640/.617 on Reddit) or the final four weeks are averaged (.637/.664). Low observations deviate more from adjacent weeks than high ones in both Reddit directions, yet a low starting observation alone fails the quantitative test. [Endpoint diagnostics](diagnostics.csv)

The factorial analysis holds observations fixed across retention and continuation for each initial window and span. For equal-weight decile slopes, quarterly single-week retention *fall minus rise* is −.329/−.287. Disjoint continuation is −.138/−.053. Annual changes of 13-week averages give +.026/+.116 and +.132/+.221. The event definition matters as well as the outcome. Smoothing, date span, standardization, weighting and availability change together between published endpoints. No single switch explains these designs.

**Recovery.** Forty paired seeds, 2,400 identities × 212 weeks each. The base is a Gaussian walk plus measurement error. Add transient spikes of one sign, symmetric permanent steps, or dips plus persistent negative growth for a minority. Values below are medians [5th, 95th percentiles]. [Seed results](plants.csv)

| Plant | Rise advantage | After moving the reference | D |
|---|---:|---:|---:|
| Transient dips | .923 [.904, .942] | .003 [−.016, .026] | .004 [−.046, .042] |
| Transient peaks | −.914 [−.936, −.897] | .003 [−.020, .025] | .000 [−.031, .033] |
| Symmetric steps | .001 [−.042, .019] | −.001 [−.040, .016] | .002 [−.032, .037] |
| Dips and decline | 1.022 [.996, 1.046] | .138 [.107, .168] | .654 [.596, .701] |

Median rise/fall retention for symmetric steps was .996/.998. The simulations can distinguish the planted explanations. They do not identify the latent mechanism in real data.

### The decisive roster check

[Follow-up plan](FOLLOWUP.md) · [All cells](quarter.csv) · [By date](quarter_dates.csv) · [Fixed-event split](filter_only.csv) · [Fate of missing observations](fate.csv)

The overnight PRE diagnostic re-ranked members using earlier weeks inside an existing whole-era 4K buffer. Its scale also used subsequent changes. The new analysis builds membership from the full census over weeks 0–64. Use five common starts at 65, 78, 91, 104 and 117. Require P, A and B. A past-only scale uses ≥8 qualifying rolling changes ending before week 65. The full-era arm here uses the same starts as the other arms, so its numbers differ from the all-date replication. For weekly events none of A, B or F coincides with a flagged Reddit week.

| Change to the analysis, cumulative | Comments | Posts |
|---|---:|---:|
| Full membership, full scale, F observed | +.605 | +.778 |
| Use prior membership | +.355 | +.474 |
| Also use prior scale | +.220 | +.422 |
| Also retain missing F as zero recorded | **−.024 [−.132, .087]** | **+.048 [−.129, .289]** |

Final intervals resample co-movement clusters, conditional on events. Across the five dates the final gaps range from −.227 to +.085 and −.176 to +.400. At +13 and +26 weeks the gaps are .062 and .003 for comments and .004 and .111 for posts. Averaging edge differences over [all six switch orders](switches.csv) attributes .352/.511 of the reduction to the roster, .150/.030 to the scale and .127/.190 to follow-up. This allocation includes interactions and changes to the centering groups.

**Hold everything else fixed.** After identifying the exact same events and computing the unconditional outcomes, retain only identities also in the full-era top K. Membership is linked by unique exact equality of the 212-week activity and item series at cache precision, including absence patterns. Nothing is recentered or rescaled. For comments, the gap moves from −.024 to +.445 [.342, .535] among the retained and −.418 [−.571, −.283] among the excluded. For posts, it moves from +.048 to +.813 [.673, .921] and −.177 [−.403, .015]. These identity intervals condition on the split. Retained-group gaps are positive on all five dates in both streams. The retrospective filter removes **65.3% and 86.9% of the squared weight of falls**, versus 37.3% and 55.8% for rises. Within each sign the two weighted slopes recombine exactly to recover the original slope. A full-era roster alone can therefore generate a large apparent rise advantage in this population.

**Absence is consequential.** Among 707 and 318 large falls, 84 and 54 lack F. They carry 24.3% and 51.4% of the squared weight. Of those missing, 35 and 42 remain unobserved for 13 weeks, 34 and 42 in both streams. Only 21 and 33 remain unobserved in both through the panel end. Substituting P for an unobserved F instead of zero gives gaps +.323 and +.599. A missing row measures lack of recorded activity. It cannot establish permanent exit, true zero attention, or recovery. Near-zero estimates under the zero-recording convention do not demonstrate equality.

## 4. How much does the generator miss?

[Plan](MODEL_CHECK.md) · [All estimates](world_summary.csv) · [All 120 simulated panels](worlds.csv)

Neither generator produces paired streams. Use the original Gold **single-stream** roster and four-window presence rules for both data and simulations, and define halving by a later centered mean log change ≤ −log 2. This asks about a halving relative to the permanent tier. It differs from the absolute, matched, cross-stream raw totals in §2. Use the unchanged nine-scalar P4 parameters and the existing S3 asymmetric fit. Each arm uses seeds 1000–1019. Data bands resample identities 1,000 times, holding centering fixed and recomputing tails. Simulation bands describe the 20 model paths conditional on estimates.

| Difference in later halving risk, losers minus winners, points | Data [band] | P4 median [band] | S3 median [band] |
|---|---:|---:|---:|
| Comments | +9.2 [7.5, 10.8] | −4.6 [−6.2, −3.2] | +4.1 [2.3, 5.8] |
| Posts | +6.1 [3.9, 8.3] | −3.0 [−4.7, −0.4] | +1.3 [−1.0, 2.9] |
| Facebook, 26 weeks | −13.2 [−15.9, −10.9] | −6.2 [−7.9, −4.7] | −7.8 [−10.5, −3.8] |

**All directional predictions in MODEL_CHECK passed.** On Reddit P4's D is −.017/−.039 and its median halving contrast has the wrong sign. S3 moves D to .149/.171. The data's falling slope is .158/.240 and rising slope .026/.018. S3 yields .133/.128 and −.018/−.042. Some of its apparent success comes from making winners reverse. The half-sum of slopes is .092/.129 in data and .059/.045 in S3. For falling slope, half-sum and halving contrast both data points exceed S3's 95th simulation percentiles. This is a conditional diagnostic. An improved aggregate D alone does not justify a new mechanism or a default change.

## 5. What survives if all magnitudes are hidden?

[Time-direction design](TIME_DIRECTION.md) · [Figure](rank_direction.png) · [All results](arrow.csv) · [Every placement](arrow_dates.csv) · [Model seeds](arrow_worlds.csv)

This was the most useful **exploratory** extension. A slope depends on how far a few communities moved. A statistic of order alone asks whether the asymmetry is visible in *which identities* move. Use weekly positions in the 4K pool, smaller rank numbers denoting higher standing. Define a gain as a reduction in mean rank number from one window to the next. Construct two disjoint moves with the native Gold measurements (13-week windows, 52-week spans and 13-week gap on Reddit, 4/26/4 on Facebook). Require 90% presence in each window. Use full-era top K membership and permanent tiers so reversing the data leaves membership unchanged. Include the original starts and their time mirrors. There are 12 overlapping starts per panel.

**Exact symmetry argument.** For each move, rank its changes within each tier. Give exactly q of the mass to its losing tail and q to its winning tail, allocating fractional weights independently at ties. Let L₁, L₂, W₁ and W₂ be those four weights for an eligible entity. With n eligible, the loss repetition rate LL is ΣL₁L₂/(qn). WW uses the two W weights. Define A = LL − WW and average across starts. Under independent orderings each rate is q. On reversal the moves become (−y, −x). Losing weights become winning weights in the opposite order, the time mirrors are still present, and the denominators are unchanged. Hence **A(reverse) = −A(forward)** exactly. Any time-reversible distribution of such paths has expected A zero. This includes reversible mixtures of volatile and calm processes with persistent scales. A single realized A does not prove a stationary law of irreversible motion. Time-varying common shocks, platform changes or cohort aging can yield directionality over this calendar.

| Original settings, q = 10% | LL | WW | A in points [cluster band] | Positive starts | P4 A [5–95%] | S3 A [5–95%] |
|---|---:|---:|---:|---:|---:|---:|
| Comments | 18.06% | 12.62% | **5.44 [4.07, 6.83]** | 9/12 | 0.57 [0.04, 1.24] | 2.69 [1.57, 3.64] |
| Posts | 18.31% | 12.92% | **5.39 [3.14, 7.20]** | 9/12 | 0.19 [−0.42, 1.89] | 3.17 [1.55, 4.70] |
| Facebook | 9.85% | 9.83% | **0.01 [−1.55, 1.31]** | 7/12 | 0.74 [−0.74, 2.13] | 0.82 [−0.14, 2.24] |

**Predictions passed.** Both Reddit estimates exceed three points with at least three quarters of starts positive. Both P4 medians are low, S3 is closer in each, and the Facebook band spans zero. The point estimates are remarkably similar across Reddit streams but the communities overlap. Neither equality of the effects nor two independent replications follows. Cluster bands resample 50 groups of scaled rank co-movements, recalculating both marginal cutoffs in 1,000 draws conditional on tiers and the calendar. Point estimates also stay positive on Reddit at q = 5% and 20%, and after omitting the two flagged weeks. At 10%, using log items in place of ranks gives +3.95 points for comments and **−1.34 for posts**. A repeated tail classification differs from a fall predicting a higher absolute risk of halving.

**Exactly fixed ranks.** Keep only identities present every week, and rank only these among themselves. The weekly set of positions is now invariant by construction. Repeated losses exceed repeated gains on **all 12** placements in each Reddit stream. The 10,569 continuously observed comment communities give +3.36 points [2.24, 4.47] and the 4,643 post communities +4.78 [3.13, 6.21]. The 3,111 Facebook pages give −1.05 [−2.52, .37]. This is a selected, symmetric retrospective test. It is complementary to §2's past-only cohorts.

**Checks.** Reversing the arrays swapped both tail probabilities numerically. A separate order-statistic implementation matched 216 pairs of rates. [Ordinal audit](ordinal_audit.log) · [Replayed 120 panels](time_direction.log). The [40-seed experiment](arrow_plants.csv) generated the same weekly set of ranks under a reversible mixture of autocorrelated levels with slow volatility and after adding fast gains followed by slow declines at random phases. Median A was +0.35 [−1.18, 2.42] vs +5.98 [4.75, 7.23] points. The toy illustrates sufficiency. Its parameters were never estimated from the Reddit effect.

### The same 3,111 positions on the same 86 dates

[Final stress-test plan](EQUAL_CLOCK.md) · [Equal-size results](equal_clock.csv) · [All starts](equal_dates.csv) · [SQL audit](audit_final.log)

Return to the original three censuses. Use only the exact observed Mondays shared with Facebook Era A for **every** cohort decision. Use the smallest K = 3,500 in all panels, a 14,000 buffer and two permanent rankings. Among the top K, 3,464, 3,473 and 3,111 identities have complete histories. Keep the first 3,111 in each in permanent order. Rerank within those identities every week. This produces three sets of 86 permutations of the integers 1 through 3,111, with the same 4/26/4 measurement windows, tier sizes and 12 start positions. The reported metric determines the order. Neither the score magnitude nor changes in membership enter the test.

| Panel | Repeat loss | Repeat gain | A in points [cluster band] | A minus Facebook [band] | Positive starts |
|---|---:|---:|---:|---:|---:|
| Comments | 15.87% | 11.02% | **4.85 [2.52, 6.77]** | 5.68 [2.78, 7.92] | 11/12 |
| Posts | 15.06% | 11.73% | **3.32 [1.04, 5.15]** | 4.15 [1.33, 6.32] | 11/12 |
| Facebook | 8.08% | 8.91% | **−0.83 [−2.19, .67]** | — | 3/12 |

Both positive point contrasts passed. The cross-panel bands assume independent resampling of Facebook and Reddit clusters given these dates. Using the literal 87-week grid with the missing Monday omitted in each average gives +5.04, +3.39 and −.93 points. Dropping June 7, 2021 as well gives +4.84, +3.34 and −.93. At 5% and 20% both Reddit point contrasts stay positive. Ranking weekly item counts instead gives +4.42, +1.15 and −.26. Ranking the log score-per-item proxy gives +1.99, +.31 and −1.39. These nonlinear statistics need not add. The result is clearest for attention. Results by component are less uniform.

The independent SQL reconstruction starts with the censuses and shared date predicates, recomputes the two permanent rankings and weekly positions, and matches all 108 pairs of loss/gain probabilities. Identical dates and margins cannot make Facebook pages exchangeable with Reddit communities. A difference in responses to shared historical events remains possible.

## 6. An independent calendar correction for R19

[Calendar check design](CALENDAR.md) · [Tables and bands](calendar.csv) · [Starts](calendar_dates.csv) · [Seeds](calendar_worlds.csv) · [Replay log](calendar_replay.log)

**Correction to the date description in §2z-dv and the Dec 18 synthesis, lines 134 and 154.** [R19](../2026-10-18_pnas_push/r19_fbsettings.py#L34) starts the Reddit cuts on 2020-12-28 and ends on 2022-08-15. [Era A](../../instrument_eras.py#L80) covers 2020-11-02 through 2022-06-27, missing 2021-10-18. Both have 86 observations. The old dates differ. I reconstructed the data, then all 40 historical Reddit control worlds on the archived dates before changing the index. I reused the 20 archived Facebook controlb0.019 worlds giving the quoted reference. This is the legacy matched-control comparison, distinct from the current generator tests.

| Excess Spearman persistence, gaps 0 / 4 / 8 | Original window | Identical 86 stamps | Matched D, gap 4 [entity band] |
|---|---:|---:|---:|
| Comments | .061 / .104 / .150 | **.087 / .130 / .151** | .179 [.145, .212] |
| Posts | .078 / .101 / .121 | **.104 / .128 / .140** | .147 [.094, .198] |
| Facebook | .009 / .034 / .059 | **.009 / .034 / .059** | .052 [.002, .106] |

Excess is data minus mean simulated correlation, so positive excess can coexist with a negative correlation. The gap-0 observed comment correlation is −.011 against −.098 in the legacy control. Both Reddit panels exceed Facebook at every gap and in D as predicted. D now orders the two Reddit panels differently. R18/R19 use the initial 13-week cohort for correlation and cut-window permanent tiers for D, inside original full-era buffers. There are only 4/3/2 placements for the three gaps. Bands use 200 draws per legacy design with fresh randomization. The original R18 Facebook band included zero and the new lower edge is extremely close to zero. Do not infer a change in its significance. On the literal calendar grid, D is .165/.138/.061, and .164/.136/.061 also omitting the flagged week.

## 7. Decision boundary

Keep the current baseline. The new tests constrain any later mechanism to explain a directional imbalance in *ranks*, a cross-activity consequence in actual counts, and both signed slopes. They cannot decide between asymmetric lifecycle dynamics, persistent changing exposure, heterogeneous responses to dated shocks, or other forms of nonstationarity. Cross-stream decline on Reddit is the strongest inference here. Avoid generalizing it to every platform, interpreting an absence as death or treating retention among retrospective members as a structural recovery probability.

No sealed or new data, registered threshold change, gate, model adoption, package edits, paper edits, canonical appends or push. No repetition of the HN test, Fork C, volume-noise analysis or the broader Fork B program. I did not run C2, the pending P4 ablations or geometry counterfactuals. The experiment addresses a different risk to the paper. Execution problems and their disposition are in [REPRODUCE.md](REPRODUCE.md). All prior and negative findings remain visible.
