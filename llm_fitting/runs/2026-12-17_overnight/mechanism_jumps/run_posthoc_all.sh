#!/bin/zsh
# POST HOC Goal 2 runs (exploratory), one heavy-lock slot per panel; needs results_<panel>.json first.
cd /Users/hindman/Documents/GitHub/rank-diffusion
export OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 RANKDIFF_HEAVY_SLOTS=4
PY=/Library/Frameworks/Python.framework/Versions/3.11/bin/python3
D=llm_fitting/runs/2026-12-17_overnight/mechanism_jumps
for pn in "$@"; do
  ( cd $D && caffeinate -dims $PY /Users/hindman/Documents/GitHub/rank-diffusion/scripts/heavy_lock.py -- $PY -W ignore -u run_posthoc.py $pn > log_posthoc_$pn.txt 2>&1 ) &
done
wait
