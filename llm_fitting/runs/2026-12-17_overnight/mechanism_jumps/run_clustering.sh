#!/bin/zsh
# POST HOC: movement-size clustering (clustering.py) on data and 7 worlds x 3 seeds, one heavy-lock slot at a time.
cd /Users/hindman/Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-12-17_overnight/mechanism_jumps
PY=/Library/Frameworks/Python.framework/Versions/3.11/bin/python3
export OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 RANKDIFF_HEAVY_SLOTS=4
for pn in "$@"; do
  caffeinate -dims $PY ../../../../scripts/heavy_lock.py -- $PY -W ignore -u clustering.py $pn --n 3 > log_clustering_$pn.txt 2>&1
done
