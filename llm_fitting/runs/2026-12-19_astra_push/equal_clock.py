"""Same calendar, capacities, lifetime presence and weekly margins. See EQUAL_CLOCK.md."""
import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq
from panel import ROOT,HERE,SOURCES,K,rank_windows,values
from time_direction import evaluate,groups,windows,count,cluster_ids

CAL=pd.date_range('2020-11-02','2022-06-27',freq='W-MON')
STAMP=CAL[CAL!='2021-10-18']
SAMPLE=dict(FB=('fb_weekly_rebuilt.parquet','post_count'),**SOURCES)
CAP=min(K[p] for p in SAMPLE)


def select(p):
    fname,c=SAMPLE[p]
    df=pq.read_table(ROOT/'data/ssd/derived'/fname,columns=['date','endpoint_id','metric_value',c],
                     filters=[('date','>=',CAL[0]),('date','<=',CAL[-1])],use_threads=False)
    assert all(z.null_count==0 for z in df.columns)
    vocab=pc.unique(df.column(1))
    vocab=pc.take(vocab,pc.sort_indices(vocab))
    keys=pc.index_in(df.column(1),value_set=vocab).to_numpy()
    met=df.column(2).to_numpy().astype(float)
    items=df.column(3).to_numpy().astype(float)
    dates,ix=np.unique(df.column(0).to_numpy(),return_inverse=True)
    del df
    assert pd.DatetimeIndex(dates).equals(STAMP if p=='FB' else CAL)
    assert np.all(met>=0)&np.all(items>=0)
    weeks=[]
    order=np.argsort(ix,kind='stable')
    edges=np.searchsorted(ix[order],np.arange(len(dates)+1))
    for t in pd.DatetimeIndex(dates).get_indexer(STAMP):
        block=order[edges[t]:edges[t+1]]
        assert len(np.unique(keys[block]))==len(block)
        o=block[np.lexsort((keys[block],-met[block]))]
        weeks.append((keys[o],met[o],items[o]))
    assert len(weeks)==86
    members=rank_windows(weeks,len(vocab),CAP)
    np.testing.assert_array_equal(rank_windows(weeks[::-1],len(vocab),CAP),members)
    x,n=values(weeks,len(vocab),members)
    ok=np.isfinite(x+n).all(0)
    if p=='FB':
        from panel import CACHE,LABELS
        with np.load(CACHE/(LABELS[p]+'.npz')) as z:
            # Boundary ties of permanent rank can induce a column permutation.
            np.testing.assert_allclose(np.sort(z['X'][:,:CAP],axis=1),np.sort(x,axis=1),atol=1.e-6)
    print(p,'complete',ok.sum(),'out of',CAP,flush=True)
    return x[:,ok],n[:,ok],members[ok]


def ranks(x,ids):
    order=np.lexsort((np.broadcast_to(ids,x.shape),-x))
    r=np.argsort(order,axis=1)+1
    np.testing.assert_equal(np.sort(r,axis=1),np.tile(np.arange(1,len(ids)+1),(len(x),1)))
    return -r.astype(float)


def cluster_band(v,p,g):
    spans=windows(v,g,'FB')
    lab=cluster_ids({'RCX':v,'RSX':v},np.arange(len(g)))
    k=lab.max()+1
    rng=np.random.default_rng(921+list(SAMPLE).index(p))
    out=[]
    for j in range(1000):
        weights=np.bincount(rng.integers(k,size=k),minlength=k)[lab]
        out.append(count(spans,.1,weights)[:,-1].mean())
    return np.array(out)


def run():
    table={p:select(p) for p in SAMPLE}
    m=min(len(a[2]) for a in table.values())
    g=groups(m)
    data,detail=[],[]
    bands,point={},{}
    for p,(x,n,keys) in table.items():
        for arm,v in [('attention',x),('items',n),('per_item',x-n),('calendar',x),('unflagged',x)]:
            r=ranks(v[:,:m],keys[:m])
            mask=None
            if arm in ['calendar','unflagged']:
                tmp=np.full((len(CAL),m),np.nan)
                tmp[CAL.get_indexer(STAMP)]=r
                r=tmp
                mask=~CAL.isin(STAMP)
                if arm=='unflagged':
                    mask|=CAL=='2021-06-07'
            rows,dates=evaluate(r,g,'FB',omitted=mask)
            print(p,arm,m,'A',rows[1]['A'],flush=True)
            if arm=='attention':
                reps=cluster_band(r,p,g)
                bands[p]=reps
                point[p]=rows[1]['A']
                rows[1]['cluster_lo'],rows[1]['cluster_hi']=np.quantile(reps,[.05,.95])
                if p!='FB':
                    diff=reps-bands['FB']
                    rows[1]['minus_FB']=point[p]-point['FB']
                    rows[1]['diff_lo'],rows[1]['diff_hi']=np.quantile(diff,[.05,.95])
            data.extend(dict(panel=p,arm=arm,complete=len(keys),**v) for v in rows)
            detail.extend(dict(panel=p,arm=arm,**v) for v in dates)
    for file,rows in [('equal_clock',data),('equal_dates',detail)]:
        pd.DataFrame(rows).to_csv(HERE/(file+'.csv'),index=False,float_format='%.9g')


if __name__=='__main__':
    run()
