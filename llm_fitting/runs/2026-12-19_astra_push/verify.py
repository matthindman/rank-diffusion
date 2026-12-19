"""Small exact checks and independent algebra. No model-file writes."""
from pathlib import Path
from itertools import product
import sys
import numpy as np
import pandas as pd

from panel import HERE, ORIG, ALIGNED, K, rank_windows, SCRATCH
from paired import sample
from challenge import build,match
from quarter import exposures,event_table
from anchors import slope_summary
from model_check import cr, LABELS, gold, prepare, restore


def check_ranks():
    # Brute-force rank in tiny panels with ties, permanent-rank ties and absences.
    for seed in range(40):
        rng=np.random.default_rng(seed)
        m=rng.integers(0,5,size=(15,28)).astype(float)
        m[rng.random(m.shape)<.25]=np.nan
        weeks=[]
        for row in m:
            ix=np.flatnonzero(np.isfinite(row))
            ids=ix[np.argsort(-row[ix],kind='stable')]
            weeks.append((ids,row[ids],None))
        def perm(ids):
            v=pd.DataFrame(m[:,sorted(ids)],columns=sorted(ids))
            r=v.rank(axis=1,method='first',ascending=False)
            return r.T.fillna(r.count(axis=1)+1).mean(axis=1).sort_values(kind='stable')
        ref=perm(perm(range(28)).index[:16]).index[:4]
        np.testing.assert_array_equal(ref,rank_windows(weeks,28,4))
    print('40 tied/absent panels agree with brute-force permanent ranks')


def check_selection():
    z=dict(np.load(ALIGNED))
    qt=pd.read_csv(HERE/'quarter.csv')
    result=pd.read_csv(HERE/'match.csv')
    for p in ['RC','RS']:
        for i,a in enumerate(ORIG):
            # Replacing all post-trigger values must leave triggers and matching weights fixed.
            alt={k:v.copy() for k,v in z.items()}
            for key in ['RCX','RSX','RCN','RSN']:
                alt[key][a+65:]=np.nan
            for j in [0,1]:
                f=build(z,p,i,j)
                other=build(alt,p,i,j)
                for col in [0,1,3,4,5]:
                    np.testing.assert_array_equal(f[col],other[col])
                ids,x,y,cov,tier,_=f
                w,_=match(x,tier,cov,'balance')
                assert np.max(np.ptp(np.einsum('ti,ij->tj',w,cov),axis=0))<1e-6
                np.testing.assert_allclose(w.sum(1),1.,atol=1e-10)
                assert np.all(w>=0)
                balance=np.einsum('ij,j->i',w,x)
                assert abs(balance[1])+abs(balance.sum())<1.e-6
                q='RC' if p=='RS' else 'RS'
                target=z[q+('X' if j==0 else 'N')][:,ids]
                # Simple Python integer sums, independently of challenge.py aggregation.
                sums=[]
                for t in (a+78,a+130):
                    block=target[t:t+13]
                    sums.append(np.array([sum(round(np.expm1(v)) for v in c if np.isfinite(v)) for c in block.T]))
                hit=(sums[0]>0)&(sums[0]>=2*sums[1])
                np.testing.assert_equal(hit,y[:,1])
                gap=sum(float(ww) for ww in (w[0]-w[2])[hit])
                val=result.query("source==@p & j==@j & mode=='balance' & spec=='primary' & a==@a_str",
                                 local_dict={'p':p,'j':j,'a_str':str(a)}).iloc[0]
                assert abs(val.halvingGap-gap)<1e-8
                assert np.isclose(np.mean(sums[0]==0),np.mean(y[:,4]))
        # Independently project the two signed groups on the weekly event size.
        _,x,lab,ids=next(exposures(z,p))
        ev=event_table(x,lab,ids,1)
        ev=ev[ev.pre]
        for sign,key in [(1,'rise'),(-1,'fall')]:
            sub=ev[ev.x*sign>0]
            expected=qt.query("panel==@p & roster=='prefix' & w==1 & scale=='pre' & missing=='zero' & L==52").iloc[0]
            v=np.linalg.lstsq(sub.x.to_numpy()[:,None],sub.rzero52.to_numpy(),rcond=None)[0][0]
            assert abs(v-expected[key])<1e-8
        # No future movement changes prefix scale, event labels or signs.
        xx=x.copy()
        xx[131:]=0.
        again=event_table(xx,lab,ids,1)
        np.testing.assert_array_equal(ev[['id','a','x']].to_numpy(),again[again.pre][['id','a','x']].to_numpy())
    print('All 20 prefix x direction x outcome cases pass future replacement, balancing and integer risk checks')
    print('All 4 quarterly slopes verified by least squares. Future replacement leaves all event labels unchanged.')


def check_worlds():
    # Check the matrix operations at the exact call sites where Accelerate/NumPy
    # reported flags. Trace only those functions, change no locals.
    errors={}
    def local(frame,event,arg):
        if event!='line':
            return local
        k=frame.f_lineno
        v=frame.f_locals
        if k not in {307,308,395,474}:
            return local
        with np.errstate(all='ignore'):
            if k in [307,308]:
                a=v['A']
                b=np.linalg.lstsq(a,v['l1' if k==307 else 'l2'],rcond=None)[0]
                actual=a@b
                reference=(a*b).sum(1)
            elif k==395:
                a,b=v['tt'],v['lad']-v['lad'].mean(0)
                actual=a@b
                reference=(a[:,None]*b).sum(0)
            else:
                a,b,m=v['a'],v['b'],v['C']
                actual=a@m@b
                reference=(a[:,None]*m*b).sum()
        np.testing.assert_allclose(actual,reference,atol=1.e-10,rtol=1.e-10)
        n,err=errors.get(k,(0,0.))
        errors[k]=(n+1,max(err,float(np.max(np.abs(actual-reference)))))
        return local
    relevant={fn.__code__ for fn in [cr._split_half_vol_spread,cr._refine_drift_smooth,cr._G_ar1]}
    def trace(frame,event,arg):
        if event=='call' and frame.f_code in relevant:
            return local
    import warnings
    sys.settrace(trace)
    try:
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore',category=RuntimeWarning,message='.*(matmul|empty slice).*')
            for p in ('RS','RC','FB'):
                d,sb=gold.load_cached(LABELS[p])
                x,r,f=[np.asarray(d[k],float) for k in ('X','R','floors')]
                block=gold.PANELS[LABELS[p]]['block']
                s3=cr.estimate_common(x,r,K=K[p],floors=f,spec_b=sb if p=='FB' else None,
                                      refine_drift=True,asymmetry=True)
                for fit in (s3,restore(p)):
                    par,L=prepare(fit,x,block)
                    for key,val in vars(par).items():
                        if isinstance(val,(float,np.ndarray)):
                            assert np.isfinite(val).all(),key
    finally:
        sys.settrace(None)
    print('matmul vs explicit summation (line: calls, maximum absolute discrepancy)',errors)
    assert len(errors)==4



def audit_ordinal():
    """Independent weighted order statistics, including ties, in both empirical rosters."""
    from panel import CACHE
    table=pd.read_csv(HERE/'arrow_dates.csv')
    checked=0
    def tails(u,q):
        target=q*len(u)
        cutoff=np.sort(u)[int(np.ceil(target))-1]
        a=np.array(u<cutoff,float)
        tie=u==cutoff
        a[tie]=(target-a.sum())/tie.sum()
        return a
    for p in ['RC','RS','FB']:
        k=K[p]
        w,h,gap=(4,26,4) if p=='FB' else (13,52,13)
        r=np.load(CACHE/(LABELS[p]+'.npz'))['R'][:,:k].astype(float)
        for arm in ['ordinal','fixed']:
            z=r.copy()
            if arm=='fixed':
                z[:,~np.isfinite(r).all(0)]=np.nan
                z=pd.DataFrame(z).rank(axis=1).values
            for row in table.loc[(table.panel==p)&(table.arm==arm)].itertuples():
                a=row.start
                b=a+h+w+gap
                def block(t):
                    s=z[t:t+w]
                    cnt=np.isfinite(s).sum(0)
                    return np.nansum(s,0)/np.where(cnt>=.9*w,cnt,np.nan)
                x,y=block(a)-block(a+h),block(b)-block(b+h)
                n=f=rises=0.
                for ix in [slice(None,k//16),slice(k//16,k//4),slice(k//4,k)]:
                    ok=np.isfinite(x[ix]+y[ix])
                    u,v=x[ix][ok],y[ix][ok]
                    n+=len(u)
                    f+=(tails(u,row.q)*tails(v,row.q)).sum()
                    rises+=(tails(-u,row.q)*tails(-v,row.q)).sum()
                assert n==row.n
                np.testing.assert_allclose([f,rises],np.array([row.LL,row.WW])*n*row.q,rtol=1.e-7,atol=1.e-8)
                checked+=1
    print(checked,'ordinal pairs verified by direct order statistics')
    assert checked==216
    # Within a sign, the full-era split must exactly reassemble the original slope.
    t=pd.read_csv(HERE/'filter_only.csv').query("a=='all'")
    for p in ['RC','RS']:
        u=t.query("panel==@p").set_index('group')
        for sign in ['fall','rise']:
            sub=u.loc[['kept','excluded']]
            np.testing.assert_allclose((sub[sign]*sub[sign+'_share']).sum(),u.loc['all',sign],atol=1e-8)
    print('Retrospective splits recover all four original slopes')


if __name__=='__main__':
    audit_ordinal()
    check_ranks()
    check_selection()
    check_worlds()
    print('PASS')
