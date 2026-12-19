#!/bin/zsh
# Pre-registered Goal 2 runs (PREDICTIONS.md), one heavy-lock slot per panel.
cd /Users/hindman/Documents/GitHub/rank-diffusion
export OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 RANKDIFF_HEAVY_SLOTS=4
PY=/Library/Frameworks/Python.framework/Versions/3.11/bin/python3
D=llm_fitting/runs/2026-12-17_overnight/mechanism_jumps
for pn in "$@"; do
  caffeinate -dims $PY scripts/heavy_lock.py -- $PY -W ignore -u $D/run_panel.py $pn > $D/log_$pn.txt 2>&1 &
done
wait
