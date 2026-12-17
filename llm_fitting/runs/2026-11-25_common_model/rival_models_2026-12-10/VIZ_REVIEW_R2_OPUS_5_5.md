# Round 2 critique

I looked at all four PNGs and checked parts of `make_substantive_figures.py`. Nothing was edited. **All four figures still need fixes.** Fig 4 has a real data mismatch.

## Fig 1: [MUST FIX]
- **1D, marker clash:** Instagram's 9-parameter point (0.74×) is an open orange diamond. The legend uses an open diamond for the "Typical-movement fit". A reader will take the Instagram result as the wrong model. Give the typical-movement fit a different marker (for example an open circle or a grey bar).
- **1D, unlabeled whiskers:** The diamonds have whiskers, but the legend only says "(6 seeds)". It doesn't say what kind of interval they are, and 6 seeds is below the program's 20-seed rule. Either label them as a 6-seed range or drop them.
- **1C:** "Smooth diffusion (1 sim./panel)" is a single unbanded run, and its label is printed over the dashed lines. The x-axis also runs well past 52 with nothing there.
- **Polish:** "Returns  ≤ 13 wk" has a double space. Instagram's "22%" should be "22.x%" to match the other bars.

## Fig 2: [MUST FIX]
- **2A:** "Facebook\*" uses the asterisk, which marks Instagram (negative control) in every other panel. Use †. Facebook is also drawn as a hollow square here but filled everywhere else.
- **2B lower:** It doesn't say which platform it is (orange suggests Submissions). "[3.1, 9.1]" has no interval type. "+1–3 pp" is a range but is drawn like a confidence interval. The axis runs to 16 when the data stop at about 9.
- **2B upper:** There are two grey bands per row but only one legend entry. Some value labels are bold and some regular, with no explanation.
- **2C:** Neither half shows any uncertainty or n.
- **Rule check:** Figs 1D, 2B and 2C show 9-parameter results on Instagram. AGENTS.md allows Instagram only as a negative control. The caption needs to say so explicitly, or those results should come out.

## Fig 3: [MUST FIX]
- **Transformed axes are unlabeled:** 3A and 3B use a symlog scale (linthresh 10, from the script). 3D's y-axis is also non-linear (it looks like logit). All three need a note on the axis.
- **3C reference model:** It measures against a "12-param" model while the rest of the paper uses the 9-parameter model. The parameter counts in the row labels (12→11, 9→8, 8→6) come from different starting models.
- **Cell counts don't match:** 3B uses 14 cells, 3D 98 and 3C 119. The caption must explain why.
- **3D:** It doesn't say whether Neutral copying and Fixed-home AR(1) are the native versions or the "+ layer" versions. The 1-state (weekly σ) model is left out, which looks selective.
- **3C typography:** "−0.2%" and "+0.9%" are printed over the +2% line, and "-0.2%" uses a hyphen instead of a minus sign. The title "breaks performance" overstates a +3.2% upper bound.

## Fig 4: [MUST FIX, includes a data error]
- **4D, data error:** The arrow is hard-coded to end at 34.0, but the plotted 2022 Submissions point is about 35.5. That 35.5 is the measured series. The 34.0 comes from the right-hand decomposition ("50.2→34.0"), whose start also differs from the plotted '19 value (about 51). So two estimators are mixed in one panel, and "+9 pp (36%)" doesn't match what the reader sees. The hollow 2022 markers have no legend entry.
- **4D right:** The tick labels run together into "Post Karma Total / share / post share" and can't be read.
- **4C:** The Facebook line is a top-54 aggregate share, while the Reddit lines are the share held by the #1 community. They are different quantities on one axis, under the title "Holding #1". There is also a hard-coded Facebook point (22.2) that sits off its own line, and the right half of the panel is empty.
- **4A:** There is no x-axis label (deciles of what?). The bracketed intervals don't say what type they are and use hyphens. Instagram is a 16w window here but 13w elsewhere.
- **4B right:** The label "partial r (| 95%)" is cryptic. Facebook's missing Cov bar could mean zero or not computed.
- **Polish:** In 4D, the "Comments" and "Submissions" labels are drawn over the lines.

## Across all four
- **Colours carry different meanings in different figures.** Indigo means "Per-item E" in 4B, "Lasting L_t" in 2D and the "9-param core" row in 3C. Magenta means the off-the-shelf rivals in 3B but the severity of ablations in 3C. Fix this once, globally.
- **After these fixes,** Figs 2 and 3 should reach DONE in one more pass. Fig 4C/D needs its numbers re-sourced from the stored results rather than hard-coded, so the plotted points and annotations come from the same place.
