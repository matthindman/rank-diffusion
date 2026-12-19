"""Development censuses. Build anonymous aligned arrays. Never serialize an endpoint key."""
import gc
import hashlib
import json
import platform
import resource
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
CACHE = Path.home()/'.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache'
LABELS = dict(RC='reddit_comments_ext', RS='reddit_submissions_long', FB='facebook_a', IG='instagram_hm')
K = dict(RC=12500, RS=5000, FB=3500, IG=10000)
SOURCES = dict(RC=('reddit_comments_2018-12_2022-12_weekly_REGISTERED.parquet', 'comment_count'),
               RS=('reddit_weekly_long.parquet', 'submission_count'))
T = 212
ORIG = np.arange(13,66,13)
DATES = pd.date_range('2018-12-03', periods=T, freq='W-MON')
SCRATCH = HERE/'.scratch'
ALIGNED = SCRATCH/'paired.npz'


def filehash(f):
    with f.open('rb') as inp:
        return hashlib.file_digest(inp,'sha256').hexdigest()


def read(p):
    path = ROOT/'data'/'ssd'/'derived'/SOURCES[p][0]
    f = pq.ParquetFile(path)
    key = 'endpoint_id'
    # An Arrow value set sorted once gives a reproducible lexicographic tie-break.
    vocab = pc.unique(pa.concat_arrays([pc.unique(f.read_row_group(i, columns=[key]).column(0))
                                       for i in range(f.num_row_groups)]))
    assert vocab.null_count == 0
    vocab = pc.take(vocab, pc.sort_indices(vocab))
    n = f.metadata.num_rows
    j = np.empty(n,np.int32)
    t = np.empty(n,np.int16)
    m = np.empty(n,np.int64)
    c = np.empty(n,np.int32)
    lo = 0
    stats = dict(dataset=LABELS[p], rows=n, ids=len(vocab), sha256=filehash(path))
    for a in f.iter_batches(batch_size=2**21, columns=[key,'date','metric_value',SOURCES[p][1]], use_threads=False):
        assert all(not b.null_count for b in a.columns)
        dt = a.column(1).to_numpy()
        days = (dt - DATES[0].to_datetime64()) / np.timedelta64(1,'D')
        assert np.all(days%7==0) and min(days)>=(-7 if p=='RC' else 0) and max(days)<=7*(T-1)
        ix = slice(lo,lo+a.num_rows)
        j[ix] = pc.index_in(a.column(0),value_set=vocab).to_numpy()
        t[ix] = days//7
        m[ix] = a.column(2).to_numpy()
        cnt = a.column(3).to_numpy()
        assert np.all((cnt>=0)&(cnt<2**31))
        c[ix] = cnt
        lo += a.num_rows
    assert lo == n and np.min(j)>=0 and np.max(j)<len(vocab)
    stats['excluded_negative'] = int((m<0).sum())
    stats['excluded_partial'] = int((t<0).sum())
    assert stats['excluded_negative']==0
    order = np.argsort(t,kind='stable').astype(np.int32)
    edges = np.searchsorted(t[order],np.arange(T+1))
    weeks = []
    for i in range(T):
        r = order[edges[i]:edges[i+1]]
        ids = j[r]
        assert ids.size and len(np.unique(ids))==ids.size
        idx = r[np.lexsort((ids,-m[r]))]
        weeks.append((j[idx],m[idx],c[idx]))
    stats['weekly_rows_minmax'] = [int(z) for z in (min(np.diff(edges)), max(np.diff(edges)))]
    print(p, stats, flush=True)
    return vocab, weeks, stats


def rank_windows(weeks, size, k):
    # Each present week earns (N_t+1)-r_it, each absent week earns zero.
    # Order by descending total credits = order by ascending penalized mean rank.
    scores = np.zeros(size,np.int64)
    for ids,_,_ in weeks:
        scores[ids] += np.arange(len(ids),0,-1)
    assert np.count_nonzero(scores) >= 4*k
    buf = np.argsort(-scores,kind='stable')[:4*k]
    # Re-rank weekly in buffer. Tie-breaking for equal means by key, not buffer order.
    scores.fill(0)
    inside = np.zeros(size,bool)
    inside[buf] = True
    for ids,_,_ in weeks:
        keep = ids[inside[ids]]
        scores[keep] += np.arange(len(keep),0,-1)
    return buf[np.lexsort((buf,-scores[buf]))][:k]


def select(p):
    vocab, weeks, stats = read(p)
    pre = np.stack([rank_windows(weeks[:a],len(vocab),K[p]) for a in ORIG])
    last = np.stack([rank_windows(weeks[a+130:a+143],len(vocab),K[p]) for a in ORIG])
    # Check against anonymous cache for all common full-panel weeks on RS.
    if p=='RS':
        ids = rank_windows(weeks,len(vocab),K[p])
        baseline = np.load(CACHE/(LABELS[p]+'.npz'))['X'][:,:K[p]]
        xx = values(weeks,len(vocab),ids)[0]
        np.testing.assert_allclose(xx,baseline,atol=1e-6,equal_nan=True)
        stats['full_RS_crosscheck']='all 212x5000 vs anonymous cache within 1e-6'
    pre_keys = pc.take(vocab,pa.array(np.unique(pre)))
    print(p, 'rankings ready', len(pre_keys), flush=True)
    return vocab, weeks, pre, last, pre_keys, stats


def values(weeks,size,ids):
    x,n = np.full((2,len(weeks),len(ids)),np.nan)
    loc = np.full(size,-1,np.int32)
    sel = ids>=0
    loc[ids[sel]] = np.flatnonzero(sel)
    for t,(j,m,c) in enumerate(weeks):
        p = loc[j]
        ok = p>=0
        x[t,p[ok]] = np.log1p(m[ok])
        n[t,p[ok]] = np.log1p(c[ok])
    return x,n


def build():
    assert DATES[-1] == pd.Timestamp('2022-12-19')
    census = {p:select(p) for p in SOURCES}
    roster = pc.unique(pa.concat_arrays([a[4] for a in census.values()]))
    # Local random column permutation prevents publishing sorted-vocabulary positions.
    roster = pc.take(roster,pa.array(np.random.default_rng(401).permutation(len(roster))))
    z = {}
    meta = dict(weeks=T,start=str(DATES[0].date()),end=str(DATES[-1].date()),prefixes=ORIG.tolist(),
                union=len(roster),versions=[platform.python_version(),np.__version__,pd.__version__,pa.__version__])
    for p,(v,w,pre,last,_,s) in census.items():
        pos = pc.fill_null(pc.index_in(roster,value_set=v),-1).to_numpy()
        assert len(np.unique(pos[pos>=0]))==np.sum(pos>=0)
        assert pc.all(pc.equal(pc.take(v,pos[pos>=0]),pc.filter(roster,pos>=0))).as_py()
        s['common_key_missing_from_full_source']=int((pos<0).sum())
        meta[p] = s
        z[p+'X'],z[p+'N'] = values(w,len(v),pos)
        r = np.full((len(ORIG),len(roster)),K[p]+1,dtype=int)
        outside = np.ones(r.shape,bool)
        for i in range(len(ORIG)):
            mapped = pc.index_in(pc.take(v,pre[i]),value_set=roster).to_numpy()
            np.testing.assert_array_equal(pos[mapped],pre[i])
            r[i,mapped] = np.arange(1,K[p]+1)
            outside[i] = ~np.isin(pos,last[i])
            assert (r[i]<=K[p]).sum()==K[p]
        z[p+'rank'],z[p+'out'] = r,outside
    meta['overlap'] = ((z['RCrank']<=K['RC']) & (z['RSrank']<=K['RS'])).sum(axis=1).tolist()
    assert min(meta['overlap'])>=100
    meta['peak_rss_native'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print('overlap',meta['overlap'],'max RSS',meta['peak_rss_native'])
    SCRATCH.mkdir(exist_ok=True)
    np.savez(ALIGNED,**z)
    (HERE/'intake.json').write_text(json.dumps(meta,indent=2)+'\n')


if __name__ == '__main__':
    build()
