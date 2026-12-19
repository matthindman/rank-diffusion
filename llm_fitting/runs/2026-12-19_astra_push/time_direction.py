"""A time reversal contrast that uses no activity magnitudes. See TIME_DIRECTION.md."""
import numpy as np
import pandas as pd
from panel import HERE,CACHE,K,LABELS
from paired import cluster_ids
from anchors import SEL,window
from model_check import gold,restore,prepare,cr,SEEDS,summarize

QS=(.05,.1,.2)


def roster(r,k):
    floor=np.isfinite(r).sum(1)+1
    pr=np.where(np.isfinite(r),r,floor[:,None]).sum(0)
    return np.argsort(pr,kind='stable')[:k]


def compact(x):
    # Explicit tie groups. Average across all ways of assigning tied participants
    # independently in each move, rather than breaking ties on the same key twice.
    bins,index=np.unique(x,return_inverse=True)
    return index,len(bins)


def windows(v,g,p,ids=None,omitted=None):
    w,h,gap,step,pres=SEL[p]
    last=len(v)-2*h-2*w-gap
    starts=np.arange(0,last+1,step)
    spans={}
    def block(t):
        z=v[t:t+w]
        if omitted is not None:
            z=z[~omitted[t:t+w]]
        return window(z,0,len(z),pres*len(z))
    for t in np.union1d(starts,last-starts):
        u=t+h+w+gap
        x,y=block(t+h)-block(t),block(u+h)-block(u)
        ok=np.isfinite(x+y)
        if ids is not None:
            ok&=ids[t]==ids[u+h+w-1]
        rows=[]
        for tier in range(3):
            ix=np.flatnonzero((g==tier)&ok)
            assert len(ix)>30
            rows.append((ix,compact(x[ix]),compact(y[ix])))
        spans[t]=rows
    return spans


def fractions(spec,w,den):
    group,n=spec
    count=np.bincount(group,weights=w,minlength=n)
    c=np.cumsum(count)
    fell=np.clip(den-(c-count),0,count)
    rose=np.clip(c-(c[-1]-den),0,count)
    return (np.array([fell,rose])/np.maximum(count,1))[:,group]


def count(spans,q,weights,details=False):
    stats=[]
    for t,rows in spans.items():
        n=ll=ww=0.
        for ix,x,y in rows:
            w=weights[ix]
            den=q*w.sum()
            f=fractions(x,w,den)
            r=fractions(y,w,den)
            if details:
                np.testing.assert_allclose((w*f).sum(1),den,atol=1e-8)
                np.testing.assert_allclose((w*r).sum(1),den,atol=1e-8)
            same=(w*f*r).sum(1)
            ll+=same[0]
            ww+=same[1]
            n+=den
        stats.append([t,n/q,ll/n,ww/n,(ll-ww)/n])
    return np.array(stats)


def evaluate(v,g,p,ids=None,omitted=None,clusters=None,check=True,qs=QS):
    spans=windows(v,g,p,ids,omitted)
    rev=lambda a:None if a is None else a[::-1]
    if check:
        back=windows(v[::-1],g,p,rev(ids),rev(omitted))
    result=[]
    bydate=[]
    for q in qs:
        w=np.ones(len(g))
        arr=count(spans,q,w,check)
        if check:
            other=count(back,q,w)
            np.testing.assert_allclose(arr[:,[2,3]],other[::-1,[3,2]],atol=1.e-10)
        for t,n,ll,ww,a in arr:
            bydate.append(dict(q=q,start=int(t),n=int(round(n)),LL=ll,WW=ww,A=a))
        _,n,ll,ww,a=arr.mean(0)
        out=dict(q=q,n=n,LL=ll,WW=ww,A=a,positive=int((arr[:,-1]>0).sum()),
                 origins=len(arr),low=arr[:,-1].min(),high=arr[:,-1].max())
        if clusters is not None and q==.1:
            rng=np.random.default_rng(319)
            for label,group in [('id',np.arange(len(g))),('cluster',clusters)]:
                size=group.max()+1
                draws=[]
                for _ in range(1000):
                    weights=np.bincount(rng.integers(size,size=size),minlength=size)[group]
                    draws.append(count(spans,q,weights).mean(0)[2:])
                for key,vals in zip(['LL','WW','A'],np.array(draws).T):
                    out[key+'_'+label+'_lo'],out[key+'_'+label+'_hi']=np.quantile(vals,[.05,.95])
        result.append(out)
    return result,bydate


def groups(n):
    return np.searchsorted([n//16,n//4],np.arange(1,n+1))


def observed(p,totals,origins):
    assert p in ('RC','RS','FB')
    with np.load(CACHE/(LABELS[p]+'.npz'),allow_pickle=True) as f:
        x,r,c=[np.asarray(f[k],float) for k in ['X','R','C']]
        dates=pd.DatetimeIndex(f['dates'])
    assert np.isfinite(x).sum()==np.isfinite(r).sum()
    k=K[p]
    full=roster(r,k)
    assert np.array_equal(full,np.arange(k))
    def add(v,g,arm,settings=p,band=False,flags=None):
        cov=None
        if band:
            cov=cluster_ids({'RCX':v,'RSX':v},np.arange(v.shape[1]))
        rows,detailed=evaluate(v,g,settings,omitted=flags,clusters=cov)
        totals.extend(dict(panel=p,arm=arm,**a) for a in rows)
        origins.extend(dict(panel=p,arm=arm,**a) for a in detailed)
        print(p,arm,'A',round(rows[1]['A'],4),'n',round(rows[1]['n']),flush=True)
    raw=-r[:,full]
    add(raw,groups(k),'ordinal',band=True)
    complete=raw[:,np.isfinite(raw).all(0)]
    m=complete.shape[1]
    # Retain the original permanent tiers, even in the smaller complete roster.
    fixed=-1.-np.argsort(np.argsort(-complete,axis=1),axis=1)
    np.testing.assert_array_equal(np.sort(-fixed,axis=1),np.tile(np.arange(1,m+1),(len(x),1)))
    add(fixed,groups(k)[np.isfinite(raw).all(0)],'fixed',band=True)
    add(x[:,full],groups(k),'activity')
    add(np.log1p(c[:,full]),groups(k),'items')
    if p!='FB':
        add(raw,groups(k),'omit_score_weeks',flags=dates.isin(pd.to_datetime(['2020-04-27','2021-06-07'])))
    stamps=pd.date_range('2020-11-02','2022-06-27',freq='W-MON')
    idx=dates.get_indexer(stamps[stamps!='2021-10-18'])
    assert min(idx)>=0
    sub=r[idx]
    add(-sub[:,roster(sub,k)],groups(k),'matched86',settings='FB',band=p!='FB')


def toys():
    results=[]
    t,n=212,2400
    for seed in range(1000,1040):
        rng=np.random.default_rng(seed)
        def ar(rho):
            z=rng.standard_normal((t,n))
            for i in range(1,t):
                z[i]=rho*z[i-1]+np.sqrt(1-rho**2)*z[i]
            return z
        x=rng.normal(0,1,n)+.4*ar(.95)*np.exp(.4*ar(.97)+rng.normal(0,.3,n))
        phase=(np.arange(t)[:,None]+rng.integers(208,size=n))%208
        shift=(rng.random(n)<.3)*3*(.5-phase/208.)
        for name,level in [('reversible',x),('sawtooth',x+shift)]:
            r=1.+np.argsort(np.argsort(-level,axis=1),axis=1)
            v=-r[:,roster(r,n)]
            tab,_=evaluate(v,groups(n),'RS',check=True,qs=[.1])
            results.append(dict(seed=seed,arm=name,**tab[0]))
    pd.DataFrame(results).to_csv(HERE/'arrow_plants.csv',index=False,float_format='%.9g')


def worlds(p):
    assert p in ('RC','RS','FB')
    pn,k=LABELS[p],K[p]
    cfg=gold.PANELS[pn]
    cache,sb=gold.load_cached(pn)
    x,r,f=[np.asarray(cache[k],float) for k in ['X','R','floors']]
    existing=pd.read_csv(HERE/'worlds.csv').set_index(['panel','world','seed'])
    rows=[]
    for arm in ['P4','S3']:
        par=restore(p) if arm=='P4' else cr.estimate_common(x,r,K=k,floors=f,
            spec_b=sb if cfg['spec_b'] else None,refine_drift=True,asymmetry=True)
        par,L=prepare(par,x,cfg['block'])
        for seed in SEEDS:
            xs,rs,ids=cr.simulate_common_panel(par,L,len(x),seed=seed,apply_absence=True)
            w,_=gold._gapped_windows_arrays(xs,rs,k,cfg,ids=ids)
            d=summarize(w)['D']
            np.testing.assert_allclose(d,existing.loc[(p,arm,seed),'D'],atol=1.e-8)
            ix=roster(rs,k)
            estimates,_=evaluate(-rs[:,ix],groups(k),p,ids=ids[:,ix],check=seed==1000,qs=[.1])
            rows.append(dict(panel=p,world=arm,seed=seed,**estimates[0]))
            del xs,rs,ids
        print(p,arm,'all 20 D reproductions passed')
    return rows


if __name__=='__main__':
    totals,origins,sim=[],[],[]
    toys()
    for p in ('RS','RC','FB'):
        observed(p,totals,origins)
        for label,rows in [('arrow',totals),('arrow_dates',origins)]:
            pd.DataFrame(rows).to_csv(HERE/(label+'.csv'),index=False,float_format='%.9g')
    for p in ('RS','RC','FB'):
        sim+=worlds(p)
        pd.DataFrame(sim).to_csv(HERE/'arrow_worlds.csv',index=False,float_format='%.9g')
