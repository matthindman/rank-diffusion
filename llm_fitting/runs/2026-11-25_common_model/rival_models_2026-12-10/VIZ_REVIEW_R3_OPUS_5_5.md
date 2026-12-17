**Verdict: [ONE MORE FIX NEEDED]**: two one-line edits. Everything else holds up.

**[MUST FIX]**
1. **Fig 3C, axis label vs. what's plotted.** The x-label says "(%, 90% UB)", but the dots and the printed numbers are point estimates. The upper-bound tick is drawn (`make_substantive_figures.py:694`), but where the UB is close to the point it sits hidden under the dot. That matters most for the analytical twin: its UB of +2.11% is past the +2% line, and no reader can see it. A reader will take "+1.5%" as the upper bound, under the rule. Relabel the axis to "dot = point; tick = 90% UB". Either print "UB 2.11%" in the twin's note or make the tick visible.
2. **Fig 1C, label collision.** The end of "Smooth diffusion (1 sim./panel)" ("panel)") still runs over the dashed simulation lines at about h = 13–26. Move it down about 0.1 or left-align it at h ≈ 1.

Not blocking: in 4B, the "−1%" label touches the y-axis line; in 4D (left), the "Shaded = …" key sits on the green band.

**Caption check:** The captions for Figs 1, 2 and 4 must say that Instagram* is a query-censored panel. It is a negative control, and its only modeled use is the §2z-c censoring apparatus. Also state that 4A uses a 16-week Instagram window, against 13 weeks elsewhere.
