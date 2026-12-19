"""Generator check, no gate or overrides. See MODEL_CHECK.md for estimands."""
from pathlib import Path
import json
import sys
import time
import numpy as np
import pandas as pd
from anchors import B
from panel import HERE, ROOT, K, LABELS, filehash, SCRATCH

sys.path.insert(0,str(ROOT/'llm_fitting'/'runs'/'2026-11-25_common_model'))
import round3_gold_benchmark as gold
cr=gold.cr
PARAM=ROOT/'llm_fitting/runs/2026-12-17_overnight/record_closure'
if not PARAM.exists():
    PARAM=Path.home()/'Documents/GitHub/rank-diffusion/llm_fitting/runs/2026-12-17_overnight/record_closure'
HASHES={
    'RC':'d39125579071ae92db55573c69c3a9de9dd34f0c2ff11a43ce44e4410936ecf4',
    'RS':'789f8bd735f3664bb71442757fe7fd9cbf87e6dd5acdf285a80119584a021bc9',
    'FB':'f24d4ca813d351c1d09e3fad9c5d8314603b0632dddcd0591e4ce7814e06097c',
}
SEEDS=range(1000,1020)


def restore(p):
    f=PARAM/('jumpdist_params_frozen_'+LABELS[p]+'.json')
    d=json.loads(f.read_text())['P4_m3_9sc']
    assert filehash(f)==HASHES[p]
    print(f.name,filehash(f))
    d['diag']=None   # serialized as a repr and not an input to the generative law
    for key in d:
        if isinstance(d[key],list):
            d[key]=np.asarray(d[key])
    d.update(K=int(d['K']),N=int(d['N']),spec_b_pinned=bool(d['spec_b_pinned']))
    assert d['K']==K[p] and d['N']==4*K[p] and d['beta']==0 and d['lam_exit']==0 and d['b_xi']==d['b_obs']
    return cr.CommonParams(**d)


def prepare(p,X,block):
    a=len(X)%block
    raw=gold.wmean(X,a,a+block,.75)
    overall=np.nanmean(X,axis=0)
    raw=np.where(np.isfinite(raw),raw,np.where(np.isfinite(overall),overall,np.nanmin(overall)))
    L=cr.deconvolve_starting_ladder(p,raw,block=block,iters=5)
    dz,dg,_=cr._refine_drift_smooth(p,L)
    assert np.isfinite(L).all() and np.isfinite(dg).all()
    return cr.replace(p,drift_z=dz,drift_g=dg),L


def metrics(x,y):
    lo,hi=np.quantile(x,[.1,.9])
    f,r=x<=lo,x>=hi
    mid=np.abs(x)<=.10
    pf=y[f].mean()/x[f].mean()
    pr=y[r].mean()/x[r].mean()
    # Relative to permanent tier within each origin, the same convention as D.
    h=y<=-np.log(2)
    u=y>=np.log(2)
    return dict(D=pf-pr,pf=pf,pr=pr,P=.5*(pf+pr),fall_halve=h[f].mean(),rise_halve=h[r].mean(),
                fall_median=np.median(y[f]),rise_median=np.median(y[r]),rise_double=u[r].mean(),
                excess_fall=h[f].mean()-h[mid].mean(),excess_rise=u[r].mean()-u[mid].mean(),
                halvingGap=h[f].mean()-h[r].mean(),
                net=(h[f].mean()-h[mid].mean())-(u[r].mean()-u[mid].mean()),
                x_fall=x[f].mean(),x_rise=x[r].mean())


def summarize(wins,weights=None):
    items=[]
    for ids,x,y in wins:
        if weights is not None:
            k=weights[ids]
            x,y=np.repeat(x,k),np.repeat(y,k)
        items.append(metrics(x,y))
    return {k:np.mean([v[k] for v in items]) for k in items[0]}


def experiment(p):
    start=time.time()
    assert p in ('RC','RS','FB')
    pn=LABELS[p]
    assert pn in ('reddit_comments_ext','reddit_submissions_long','facebook_a')
    cfg=gold.PANELS[pn]
    d,sb=gold.load_cached(pn)
    X,R,fl=[np.asarray(d[k],float) for k in ['X','R','floors']]
    wins,_=gold._gapped_windows_arrays(X,R,K[p],cfg)
    emp=summarize(wins)
    print(p,len(wins),emp)
    rng=np.random.default_rng(8834)
    group=np.unique(np.concatenate([w[0] for w in wins]))
    def sample():
        weights=np.zeros(X.shape[1],int)
        weights[group]=rng.multinomial(len(group),np.full(len(group),1./len(group)))
        return summarize(wins,weights)
    empboot=pd.DataFrame([sample() for _ in range(B)])
    res=[dict(panel=p,world='observed',seed=-1,**emp)]
    out=[]
    for arm in ['P4','S3']:
        if arm=='P4':
            par=restore(p)
        else:
            par=cr.estimate_common(X,R,K=K[p],floors=fl,spec_b=sb if cfg['spec_b'] else None,
                                   refine_drift=True,asymmetry=True)
        par,L=prepare(par,X,cfg['block'])
        print(p,arm,'ready',round(time.time()-start),'s',par.sigma_L0,par.surge_lam,par.decline_var)
        for seed in SEEDS:
            xs,rs,ids=cr.simulate_common_panel(par,L,len(X),seed=seed,apply_absence=True)
            w,_=gold._gapped_windows_arrays(xs,rs,K[p],cfg,ids=ids)
            assert len(w)==len(wins)
            res.append(dict(panel=p,world=arm,seed=seed,**summarize(w)))
            del xs,rs,ids
            if (seed+1)%5==0:
                print(p,arm,seed,round(time.time()-start),'s',flush=True)
        sims=pd.DataFrame(res[-len(SEEDS):])
        for key,v in emp.items():
            lo,hi=empboot[key].quantile([.05,.95])
            a,b,c=sims[key].quantile([.05,.50,.95])
            out.append(dict(panel=p,world=arm,metric=key,observed=v,lo=lo,hi=hi,q05=a,median=b,q95=c,
                            contains=int(a<=v<=c)))
    assert pd.DataFrame(res).notna().all().all()
    return res,out


if __name__=='__main__':
    print('module',cr.__file__,filehash(Path(cr.__file__)))
    results=[]
    summary=[]
    for name in ['RS','RC','FB']:
        rows,tab=experiment(name)
        results+=rows
        summary+=tab
        pd.DataFrame(results).to_csv(SCRATCH/'staged_worlds.csv',index=False)
    for fn,t in [('worlds',results),('world_summary',summary)]:
        pd.DataFrame(t).to_csv(HERE/(fn+'.csv'),index=False,float_format='%.9g')
    print('complete',len(results))
