"""Calendar check against R18 and R19. Only three development inputs. See CALENDAR.md."""
import gc
import json
import sys
import numpy as np
import pandas as pd
from scipy.stats import rankdata
from panel import ROOT,HERE,LABELS,K,CACHE
from anchors import center,mean

RUN=ROOT/'llm_fitting/runs'
OLD=RUN/'2026-10-18_pnas_push'
sys.path[:0]=[str(OLD),str(RUN/'2026-11-25_common_model'),str(ROOT/'llm_fitting')]
import r12_hetgrowth as h
import build_lean_cache as builder
import rankdiff_kalman as rk
import rankdiff_rdm as rdm

NAMES=['rho0','rho4','rho8','fall','rise','D']
CAL=pd.date_range('2020-11-02','2022-06-27',freq='W-MON')
STAMP=CAL[CAL!='2021-10-18']
SEEDS=range(20)


def archive(p,seed=None):
    m=18 if p=='FB' else 19
    variant='controlb0.019' if p=='FB' else 'control_num'
    tag='data__'+LABELS[p] if seed is None else f'world__{LABELS[p]}__{variant}__s{seed}'
    d=json.loads((OLD/f'r{m}_{tag}.json').read_text())
    return np.array([d['gapped'][str(g)] for g in [0,4,8]]+
                    [d['D_FB'][z] for z in ['p_fall','p_rise','D']])


def matrix(x,ids,ix):
    # As in null_worlds.frame_from_matrix + m1.matrices. At most 4K slots observed,
    # but a rebirth gets a new identity. Match string sort for permanent ties.
    x=x[ix]
    T,n=x.shape
    ident,inv=np.unique(ids[ix].ravel(),return_inverse=True)
    inv=np.argsort(np.argsort(ident.astype(str)))[inv.reshape(x.shape)]
    a=np.arange(T)[:,None]
    y=np.full((T,len(ident)),np.nan)
    r=np.full_like(y,n+1,dtype=int)
    y[a,inv]=x
    r[a,inv]=np.argsort(np.argsort(-x,axis=1),axis=1)+1
    assert np.isfinite(y).sum()==x.size
    return y,r


def census_matrix(frame,k):
    x,r,f,*_=h.m1.matrices(frame,k)
    return x,np.where(r>0,r,f[:,None])


def metrics(pair,k,clock=None,unflag=False,boot=0):
    x,r=pair
    assert x.shape==r.shape and len(x)==86
    if clock is None:
        keep=np.arange(len(x))
    else:
        keep=CAL.get_indexer(STAMP)
        if unflag:
            keep[STAMP=='2021-06-07']=-1
    T=87 if clock else 86
    ix=np.full(T,-1)
    ix[keep[keep>=0]]=np.flatnonzero(keep>=0)
    def w(a,n=4):
        v=ix[a:a+n]
        z=x[v[v>=0]]
        return np.where(np.isfinite(z).mean(0)>=.9,mean(z),np.nan)
    sel=w(0,13)
    coh=np.argsort(-sel,kind='stable')[:k]
    assert np.isfinite(sel[coh]).all()
    ids=np.argsort(r[keep>=0].sum(0),kind='stable')[:k]
    g=np.searchsorted([k//16,k//4],np.arange(1,k+1))
    pairs=[]
    for gap in (0,4,8):
        for a in range(13,T-60-gap+1,4):
            b=a+30+gap
            pairs.append((gap,a,w(a+26)-w(a),w(b+26)-w(b)))
    def calc(coh,ids,detail=False):
        rho=[[],[],[]]
        tail=[]
        rows=[]
        for gap,a,x0,y0 in pairs:
            x1,y1=x0[coh],y0[coh]
            ok=np.isfinite(x1+y1)
            rx,ry=rankdata(x1[ok]),rankdata(y1[ok])
            val=np.mean((rx-rx.mean())*(ry-ry.mean()))/(rx.std()*ry.std())
            rho[gap//4].append(val)
            d=dict(gap=gap,a=a,corr=val,n=ok.sum())
            if gap==4:
                x1,y1=x0[ids],y0[ids]
                ok=np.isfinite(x1+y1)
                u,v=center(np.array([x1[ok],y1[ok]]),g[ok])
                lo,hi=np.quantile(u,[.1,.9])
                f,t=[v[s].sum()/u[s].sum() for s in [u<=lo,u>=hi]]
                d.update(fall=f,rise=t,D=f-t,nD=ok.sum())
                tail.append([f,t,f-t])
            if detail:
                rows.append(d)
        return np.r_[list(map(np.mean,rho)),np.mean(tail,0)],rows
    pts,rows=calc(coh,ids,True)
    if boot:
        rng=np.random.default_rng(1919)
        samples=[]
        for _ in range(boot):
            samples.append(calc(rng.choice(coh,k),np.concatenate(
                [rng.choice(ids[g==j],(g==j).sum()) for j in range(3)]))[0])
        return pts,rows,np.quantile(samples,[.05,.95],axis=0)
    return pts


def analyze(p,tables,origins,worlds):
    name,k=LABELS[p],K[p]
    if p=='FB':
        frame,k=h.load('facebook_a')
    else:
        frame,_=builder.build_stream(name,builder.SPECS[name])
        frame.attrs.update(score_k=k,universe_B=4*k)
    date=pd.DatetimeIndex(frame.groupby('period')['ts'].first())
    with np.load(CACHE/(name+'.npz'),allow_pickle=True) as z:
        assert date.equals(pd.DatetimeIndex(z['dates']))
    if p=='FB':
        assert date.equals(STAMP)
    old=STAMP if p=='FB' else pd.date_range('2020-12-28',periods=86,freq='W-MON')
    oldidx,newidx=[date.get_indexer(t) for t in (old,STAMP)]
    assert np.min([oldidx,newidx])>=0
    print(p,len(date),date[0],date[-1],'published',old[0],old[-1],'common',STAMP[0],STAMP[-1])
    pair=census_matrix(frame,k)
    take=lambda idx:tuple(v[idx] for v in pair)
    before=metrics(take(oldidx),k)
    print('Observed replication max error',np.abs(before-archive(p)).max())
    np.testing.assert_allclose(before,archive(p),atol=1e-9,rtol=0.)
    data={}
    for arm in ['published','matched','calendar','omit_score_week']:
        idx=oldidx if arm=='published' else newidx
        opts=dict(clock=True,unflag=arm=='omit_score_week') if arm in ('calendar','omit_score_week') else {}
        est,rows,band=metrics(take(idx),k,boot=200,**opts)
        data[arm]=est,band
        origins.extend(dict(panel=p,arm=arm,**r) for r in rows)
    del pair
    if p!='FB':
        pars,base,ladder=h.fit_model(frame,k,name)
        L0=rk._filtered_levels(frame[frame.period<30].copy(),base).to_numpy()
        q=h.het_params(pars,ladder,'control_num')
    del frame
    gc.collect()
    simulated={'published':[],'matched':[]}
    for seed in SEEDS:
        ref=archive(p,seed)
        if p=='FB':
            oldvalue=value=ref
        else:
            x,ids=rdm.simulate_panel(q,L0,len(date),seed=seed,lasting='movinghome_vp')
            assert k<=x.shape[1]<=4*k
            if seed==0:
                print(p,'historical filtered L0 slots',x.shape[1],'4K',4*k)
            oldvalue=metrics(matrix(x,ids,oldidx),k)
            print(p,seed,'replication max error',np.abs(ref-oldvalue).max())
            np.testing.assert_allclose(ref,oldvalue,atol=1e-8,rtol=0)
            value=metrics(matrix(x,ids,newidx),k)
            del x,ids
        for arm,v in [('published',oldvalue),('matched',value)]:
            simulated[arm].append(v)
            worlds.append(dict(panel=p,arm=arm,seed=seed,**dict(zip(NAMES,v))))
    for arm,(pts,bands) in data.items():
        for j,metric in enumerate(NAMES):
            d=dict(panel=p,arm=arm,metric=metric,value=pts[j],lo=bands[0,j],hi=bands[1,j])
            if arm in simulated:
                v=np.array(simulated[arm])[:,j]
                d.update(sim_mean=v.mean(),sim_lo=np.quantile(v,.05),sim_hi=np.quantile(v,.95),
                         excess=pts[j]-v.mean(),sim_se=v.std(ddof=1)/np.sqrt(len(v)))
            tables.append(d)
    print(p,'complete',flush=True)


if __name__=='__main__':
    tables,origins,worlds=[],[],[]
    for p in ['FB','RS','RC']:
        analyze(p,tables,origins,worlds)
        for label,rows in [('calendar',tables),('calendar_dates',origins),('calendar_worlds',worlds)]:
            pd.DataFrame(rows).to_csv(HERE/(label+'.csv'),index=False,float_format='%.10g')
