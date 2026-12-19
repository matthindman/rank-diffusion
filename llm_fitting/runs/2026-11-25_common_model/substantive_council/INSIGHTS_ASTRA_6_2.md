# Who holds first place, and how much attention is it worth?

In 209 of 213 weeks, r/AskReddit ranked first for comment karma. Yet its share of the karma earned by the leading 12,500 communities fell from 11.3% in 2019 to 4.9% in 2022. On the submissions ranking, r/memes held first place in 196 of 212 weeks while its share fell from 7.0% to 1.8%. Someone watching only the names at the top would have missed a substantial redistribution of attention. [Named Reddit diagnostic][named] · [MODEL_STATUS §2z-dj][dj]

Four DEVELOPMENT panels let us distinguish a community’s position, its share of activity, and the process that changes both. They cover Facebook pages in Era A, Instagram accounts through the §2z-c censoring apparatus, and two rankings of Reddit communities, by comment karma and submission karma. These are four measurements across three platforms. “Attention” means recorded engagement. Facebook estimates concern tracked activity, Instagram estimates concern activity on posts matching the collection query, and Reddit shares use the stated group of communities as their denominator. Distinct visitors and time spent are outside these measurements. [Exposure ledger][ledger] · [Cross-platform atlas, §3][report]

## 1. Most departures from the rankings are demotions. Concentration depends on what the replacements recover.

Follow an established page, account, or community the week it drops out of the leading group. In all four panels, the most common outcome is that the same entity is immediately visible farther down. Instagram also shows why the distinction matters: more than one fifth of departures are followed by a week of absence and a subsequent reappearance.

| Recorded ranking | Cutoff \(K\) | Weekly departure rate | Of departures, visible below \(K\) next week | Of departures, absent next week and seen again within 13 weeks |
|---|---:|---:|---:|---:|
| Facebook pages | 3,500 | 3.3% | 95.7% | 3.7% |
| Instagram accounts | 10,000 | 13.8% | 76.2% | 21.8% |
| Reddit comments | 12,500 | 1.6% | 98.9% | 0.6% |
| Reddit submissions | 5,000 | 1.2% | 99.2% | 0.6% |

The cohort comprises entities in the top half of \(K\) by average rank in the first half of each panel, with a penalty for absent weeks. The departure rate uses second-half weeks when a cohort member was still inside \(K\). The final two columns describe what observers could see after a departure. A longer absence leaves the entity’s fate unresolved. [Round 6 benchmark, empirical departure rows][gold] · [MODEL_STATUS §2z-dy, corrected departure definition][dy]

Reordering also helps explain how a hierarchy survives its incumbents’ losses. If yesterday’s leaders lose ground, selecting today’s leaders brings the strongest challengers into the group. On Reddit’s comments ranking, the gain from reselecting the leaders stayed near **0.19–0.21 log units per year** across the measured windows, while the incumbents’ relative decline ranged from **0.12 to 0.47**. The changing decline did more to distinguish periods when the hierarchy flattened from periods when it held. Replacement was substantial but incomplete. The 78 leading submissions communities of 2019 went from 50.2% to 25.0% of recorded top-5,000 karma by 2022. Selecting the leading 78 afresh recovered the share to 34.0%. [Historical diagnostics, R5 and R15-D1][history] · [MODEL_STATUS §2z-dp][dp] · [Named Reddit diagnostic][named]

**What survives a skeptical reading.** Reselecting the leaders mechanically raises their measured activity. The testable part concerns *how much* it raises it. A calculation using the variance of lasting changes and the local slope of the ranking gave a pooled observed-to-predicted crossing gain of **0.94**, with a joint 90% bootstrap interval of **0.86–1.04**, across Facebook and the two Reddit rankings. The relationship is approximate, depends on the population followed, and can arise under several models of random growth. It explains how reordering maintains part of the hierarchy. Forecasting a change in concentration also requires anticipating when the incumbents’ decline will change. [Historical diagnostics, A9][history] · [MODEL_STATUS §§2z-co, 2z-ds][ds]

**Figure.** Plot year on the horizontal axis and share of recorded top-\(K\) karma on the vertical axis, with separate panels for comments and submissions. Draw one line for each year’s leaders and another for the fixed 2019 leaders. Both lines start at the same point. Their separation shows exactly how much successors recover. The fall of the upper line shows how much concentration the leading positions themselves lose. [Historical diagnostics, R8][history]

## 2. On Reddit, changes in participation carry much of the lasting movement. On the two feeds, engagement per post carries more.

A community can lose share because people contribute fewer items, because each item draws less engagement, or because other communities grow faster. The submissions leaders provide a particularly clear case. From 2019 to 2022, the leading 78 communities’ share of posts fell from **22.4% to 8.7%**, even as their karma per post rose from **2.25 to 3.92 times** the top-5,000 average. Their post count fell from roughly **33 million to 17 million** while the top 5,000 grew from **149 million to 197 million**. The leaders’ remaining posts earned a growing premium. The redistribution took place through where people posted. [Historical diagnostics, R8][history] · [MODEL_STATUS §2z-dk][dk]

The comparison extends beyond the leaders. Splitting weekly log engagement into an item-count component and an engagement-per-item component reveals a reversal across the panels.

| Recorded ranking | Item-count variation relative to total | Per-item variation relative to total |
|---|---:|---:|
| Facebook pages | 27% | **74%** |
| Instagram accounts, matching posts | 22% | **63%** |
| Reddit comments | **77%** | 5% |
| Reddit submissions | **65%** | 27% |

Each entry divides the component’s estimated longer-horizon variance growth by that of total log engagement. The calculation uses \(\log(1+\text{items})\) for supply and the remainder of log engagement for the per-item component. The two components can move together, so their separate ratios can sum to more or less than 100%. On Reddit submissions, changes in post count also carried forward more strongly: their correlation across separated periods was **0.171**, against **0.027** for engagement per post. [Stage 1 two-channel diagnostics and calculation][channels] · [MODEL_STATUS §2z-dx, P1.4][dx]

**What survives a skeptical reading.** Counting posts answers a different question from counting contributors. These records cannot distinguish fewer people posting from the same people posting less. Likewise, engagement per post combines audience response, distribution, and the mix of posts being published. The exact arithmetic for the Reddit leaders supports a participation interpretation there. The broader contrast between communities and feeds remains a hypothesis about platform organization: the two Reddit rankings share users and infrastructure, and Instagram counts only matching posts. [Historical diagnostics, R8][history] · [MODEL_STATUS §2z-c][ig]

**Figure.** Give each panel a row and place two dots on a common horizontal scale showing the percentages in the table. Beside the Reddit submissions row, show the leaders’ post share and relative karma per post on a second graph indexed to 2019. The first graph shows the cross-platform reversal. The second shows why a falling share of attention can coexist with increasingly successful individual posts.

## 3. On Reddit, a large loss says more about the next year than a large gain does.

Compare communities with similar long-run rank. Sort them by an earlier change in activity, then measure their change over a later, separated period. On both Reddit rankings, the largest losers continued to lose ground on average. The largest gainers showed little additional gain. The distinction concerns **subsequent movement**: a community can retain the benefit of an earlier surge even if it stops growing.

| Recorded ranking | Change horizon | Follow-through after a large fall | Follow-through after a large rise | Fall minus rise, 90% cluster interval |
|---|---:|---:|---:|---:|
| Facebook pages | 26 weeks | −0.111 | −0.142 | +0.031 [−0.009, +0.071] |
| Instagram accounts | 16 weeks | −0.081 | +0.006 | −0.087 [−0.127, −0.035] |
| Reddit comments | 52 weeks | +0.158 | +0.026 | **+0.132 [+0.077, +0.188]** |
| Reddit submissions | 52 weeks | +0.240 | +0.018 | **+0.222 [+0.146, +0.283]** |

Follow-through is the later mean change divided by the earlier mean change in the bottom or top tenth, after removing the average change in each rank group. A positive value means continuation and a negative value means reversal. Thus, among the largest submissions declines, the later mean loss was about a quarter as large as the earlier one. The Reddit comparison uses changes in 13-week means a year apart, with a 13-week gap between the two change windows. The intervals use 200 bootstrap draws over 50 groups of entities that move together. [Stage 1 asymmetry diagnostics][channels] · [MODEL_STATUS §2z-ds, R17-A][ds] · [MODEL_STATUS §2z-dx, P1.3][dx]

**What survives a skeptical reading.** The Reddit difference stayed positive at every examined origin and after excluding terminal collapses. Its location matters: on submissions the difference was essentially zero in the leading rank stratum and strongest farther down. Its mechanism remains open. Shuffling the timing of changes within each community while preserving its mix of gains and losses reproduced the apparent excess of consecutive declines. A model combining fading positive surges with persistent differences in growth can produce much of the observed pattern without assuming that communities enter a distinct state of decline. In the exact-calendar forward test, that model reproduced the submissions difference within its 20-seed band but underestimated the comments difference. Facebook’s interval includes zero, and Instagram’s shorter window gives the opposite sign. Its 52-week record is also too short for the model’s long-drift estimate. [MODEL_STATUS §2z-ds][ds] · [Round 2 permutation and matched-length diagnostics][permutation] · [Exact-calendar transfer][calendar]

**Figure.** Put decile of earlier change on the horizontal axis and mean later change, in log-activity units, on the vertical axis. Use one panel per ranking, with a common zero line. Overlay observations, the symmetric model, and the surge-and-drift model with 5th–95th percentile bands across 20 seeds. The decisive feature on Reddit is the combination of continued decline on the far left and a downturn from the next-highest to the highest gain decile on the right. Showing all ten deciles makes the shape open to inspection. [Development report, §10][report]

## 4. The size of an account’s next surprise is partly predictable.

A page or community has a history of volatility as well as a history of popularity. Two entities at similar ranks can differ substantially in how far their activity usually moves. That difference persists long enough to help forecast the size of a future miss from an entity’s recent activity level.

| Recorded ranking | Correlation of volatility across panel halves | Next-half weekly variance, historically volatile third ÷ quiet third, within rank strata | Historical volatility vs. size of 13-week forecast miss |
|---|---:|---:|---:|
| Facebook pages | 0.648 | 3.32× | 0.269 |
| Instagram accounts | 0.648 | 3.33× | 0.254 |
| Reddit comments | 0.682 | 3.85× | 0.319 |
| Reddit submissions | 0.621 | 2.85× | 0.290 |

The outside columns are rank correlations. The middle comparison sorts entities by volatility in one half and measures their variance in the other, pairing the halves in both directions within three long-run rank strata. For Reddit comments, the historically volatile third had nearly four times the weekly variance of the quiet third. Past volatility still correlated **0.264** with the absolute one-year forecast miss on comments and **0.243** on submissions. These are forecasts of the magnitude of a surprise to an entity’s smoothed activity level. [Stage 1 predictability diagnostics][risk] · [Forecast-miss definition][riskcode] · [Independent Round 4 diagnostic, §2][astra4]

Rare changes matter alongside these repeatable differences. In the leading submissions rank band, the variance of activity changes was about **twice** the variance implied by the middle half of observations, at both one and thirteen weeks. Giving every community a larger routine step to accommodate those extremes makes the typical community move too far. Giving every community only the typical step misses the occasions when one large mover overtakes many neighbors. The Round 6 model handles this by allocating part of lasting variation to occasional jumps. Its jump frequency is a modeling convention. The observations identify the discrepancy between ordinary and extreme movement more securely than they identify the frequency or cause of real-world shocks. [Round 5 scale diagnostic, §2.1–2.2][fable] · [MODEL_STATUS §§2z-dz, 2z-ea][ea]

**What survives a skeptical reading.** Simple counting noise generates little of the observed difference. With equal underlying volatility, two count-noise simulations gave estimated log-variance spreads of **0.037 and 0.000**, compared with **0.69–0.76** in the panels after adjusting for rank. Evidence is strongest for differences in weekly volatility. The corresponding comparison for *lasting* variance was weak. And success at predicting aggregate motion can hide worse forecasts for individual entities: a Round 9 variant improved pooled movement error on all four panels while worsening the score for individual activity distributions in **12 of 17** panel–horizon comparisons. Those comparisons share data and forecast origins. [Round 2 placebo][permutation] · [Independent Round 4 diagnostic, §2][astra4] · [MODEL_STATUS §2z-eb][eb]

**Figure.** Plot forecast horizon in weeks on a logarithmic horizontal axis and the correlation between historical volatility and absolute forecast miss on the vertical axis. Draw one line per panel, ending each at its last supported horizon, and show the five forecast origins as faint points. The declining lines convey both findings: past volatility carries information forward, and its practical value diminishes with distance into the future. [Stage 1 predictability diagnostics][risk]

## Paper spine and claim boundary

The paper can open with a leader who keeps first place while losing half its share. Following the entities that leave a ranking shows how often they remain active just below the cutoff. Following the activity itself reveals whether people moved their contributions elsewhere or whether each contribution earned less engagement. Following the same entities forward then identifies two kinds of memory: **volatility persists across all four panels, while the stronger continuation of large losses is clearest on the two Reddit rankings.** A common model earns its place by making those distinctions testable and by showing where they matter for a forecast.

**Established on DEVELOPMENT.** Immediate demotion accounts for most observed departures in every panel. The measured balance between incumbent decline and replacement helps explain changes in concentration, and the fall of Reddit’s leaders can be traced to the geography of posting across communities. The cross-platform contrast in item supply versus per-item engagement, the Reddit loss–gain asymmetry, and persistent differences in volatility are descriptive findings for these panels and periods. Nine rounds reused these records. The rolling forecasts used overlapping origins, and the candidate pool was constructed with full-period information. Exact-calendar forward checks strengthen the evidence about what the models miss, while remaining within DEVELOPMENT. [Development report, §§7–14][report] · [Independent Round 7 audit][astra7]

**Awaiting pre-registered confirmation.** The Reddit 2023–24 bridge can test whether participation still carries the movement and whether large losses still have greater follow-through. YouTube can test the feed comparison where channel uploads and engagement per upload can be measured on compatible terms. Wikipedia can test turnover, volatility, and gain–loss asymmetry using pageviews, with any untouched-data claim contingent on the exposure audit. The recorded comparison for a future protocol is the Round 6 `Common-S2` primary model, with 12 fitted scalars when jumps activate, the 14–15-scalar `Common-S3` asymmetry comparator, and the 11-scalar diffusion-only reference. Fixing those arms, the observation rules, and the success criteria before inspection would distinguish three genuinely different outcomes: a recurring empirical pattern, a shared model that works after local estimation, and parameters that travel unchanged. Each remains an open question. [MODEL_STATUS §§2z-ea–eb][ea] · [Common model implementation][model] · [Exposure ledger][ledger]

[named]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-10-18_pnas_push/out_head_named.txt
[history]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-10-18_pnas_push/RESULTS.md
[ledger]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/EXPOSURE_LEDGER.md
[report]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/REPORT.md
[gold]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/round6_meta/final_bench/candidate_gold_benchmark_results.json
[channels]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/stage1_asymmetry_results.json
[permutation]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/round2a_diagnostics.json
[calendar]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/astra_v3/calendar_transfer.json
[risk]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/stage1_parsimony_predict_results.json
[riskcode]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/stage1_parsimony_predict.py#L392-L394
[astra4]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/astra_v2/ASTRA_REPORT.md
[astra7]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/astra_v3/ASTRA_R7_REPORT.md
[fable]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/runs/2026-11-25_common_model/fable_v2/FABLE_REPORT.md
[model]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/common_rankdiff.py#L901-L936
[ig]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L1902
[dj]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L12820
[dk]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L12962
[dp]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L13594
[ds]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L13898
[dx]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L14278
[dy]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L14327
[ea]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L14439
[eb]: https://github.com/matthindman/rank-diffusion/blob/fdaf0bef6820253ba94981dd64de4c53077c1373/llm_fitting/MODEL_STATUS.md#L14486