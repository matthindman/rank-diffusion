# Executive Morning Report
**19 December 2026 · Astra 6.3 · exploratory development evidence**

## Repeated losses reveal the direction of time in Reddit’s ranks

Give every panel the **same 3,111 positions on the same 86 Mondays**. Keep every identity present throughout. Throw away all the scores after ranking. The distribution of ranks is now identical every week, down to the last position.

Take two 26-week moves separated by four weeks. Within each permanent rank tier, ask how often the biggest losers land in the losing tenth again. Ask the same of winners. Playing the sequence backward swaps the two rates exactly.

| Fixed cohort | Losses repeat | Gains repeat | Difference in percentage points [90% band] |
|---|---:|---:|---:|
| Reddit comments | 15.87% | 11.02% | **+4.85 [2.52, 6.77]** |
| Reddit posts | 15.06% | 11.73% | **+3.32 [1.04, 5.15]** |
| Facebook pages | 8.08% | 8.91% | −0.83 [−2.19, 0.67] |

This is the result I would lead with. **Even a perfectly stable set of ranks can conceal a directional pattern in who moves.** Both Reddit gaps were positive at 11 of 12 overlapping starts. Facebook's interval includes zero. The contrast survives a literal calendar correction and excluding the flagged score week. [Figure](rank_direction.png) · [Exact comparison](equal_clock.csv) · [Proof and checks](REPORT.md#5-what-survives-if-all-magnitudes-are-hidden)

## A decline shows up in what people do next

I also chose communities using only their earlier histories. After a large drop in comment karma, **38.5%** saw their post karma at least halve during a later year, versus **18.0%** after a comparable gain. Going from posts to comments gave **36.5% versus 14.0%**. Using only numbers of comments and posts for the moves and outcomes still gave gaps of **12.8 and 14.9 points**. The two measurements use disjoint weeks and different actions in the same communities.

The halving comparison keeps about 56–57% of the nominal karma tails. Its 90% bands remain above zero when the matches are rebuilt. [Timing and rates](other_activity.png) · [Resampling](rebalance.csv) · [Original cross-stream test](paired_summary.csv)

## What changes for the paper

* **Keep the simple model and show its limit.** On the original annual Reddit panels the rank repetition gap is 5.4 points in both. Across 20 seeds, nine-scalar P4 produces medians of 0.6 and 0.2. S3 gets closer at 2.7 and 3.2. P4 also predicts the wrong sign for a later relative halving. [Model results](world_summary.csv) · [Rank simulations](arrow_worlds.csv)
* **Qualify “big falls recover.”** I reproduced Fork B. My first explanation, a misleading starting week, failed. Holding events and outcomes fixed, a full-era membership filter removes 65% and 87% of the statistical weight of large falls. The rise advantage depends heavily on that choice and how missing outcomes are treated. [Selection figure](two_tests.png) · [Exact split](filter_only.csv)
* **Correct the calendar.** R19 started Reddit eight weeks late. All 40 historical control simulations reproduced. The corrected comparison still favors greater Reddit persistence at every gap. [Corrected table](calendar.csv)

## What remains open

The locally predeclared test of subsequent movement in the other stream passed. Volume did not explain a majority in both directions, and corroboration did not reliably predict losing top-K standing. The rank reversal and matched halving tests came later. The two Reddit streams share communities. The dates overlap, and the bands condition on this era. Lifecycle changes and common shocks remain plausible. No causal mechanism, independent confirmation or model promotion follows.

[Original plan](DESIGN.md) · [Full report and prediction scorecard](REPORT.md) · [Reproduction and failures](REPRODUCE.md) · [Independent SQL checks](audit_final.log) · [Final health check](health_final.log)

All work is local to `codex/astra-push`. No sealed data, new dataset, gate run, paper or canonical edits, package changes or push. Automatic review excluded Instagram from generator simulations. Its only role was the existing censored empirical check.
