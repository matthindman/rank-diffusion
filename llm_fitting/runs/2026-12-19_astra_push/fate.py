"""Absence audit and a decomposition over all switch orders, after quarter.py."""
from itertools import permutations
import numpy as np
import pandas as pd
from panel import ORIG,K,ALIGNED,HERE
from quarter import exposures,event_table,estimate
from anchors import center


def allocate():
    d=pd.read_csv(HERE/'quarter.csv')
    d=d.query("w==1 & L==52 & roster in ['full','prefix'] & scale in ['pre','all']")
    results=[]
    for p,sub in d.groupby('panel'):
        y=sub.set_index(['roster','scale','missing']).gap
        for order in permutations(range(3)):
            design=['full','all','present']
            parts={'panel':p,'order':''.join(str(a) for a in order)}
            for k in order:
                before=y[tuple(design)]
                design[k]=('prefix','pre','zero')[k]
                parts[['roster','scale','outcome'][k]]=before-y[tuple(design)]
            results.append(parts)
    pd.DataFrame(results).to_csv(HERE/'switches.csv',index=False,float_format='%.9g')


def main():
    z=dict(np.load(ALIGNED))
    allocate()
    rows,filters=[],[]
    for p in ('RC','RS'):
        other='RC' if p=='RS' else 'RS'
        catalog={r[0]:r[1:] for r in exposures(z,p)}
        x,lab,ids=catalog['prefix']
        t=event_table(x,lab,ids,1)
        t=t[t.pre].copy()
        # Hold every prefix event, its size, its scale, centering and its outcome fixed.
        # Only filter membership afterwards. This is deliberately retrospective.
        inside=t.id.isin(catalog['overlap'][2])
        for group,keep in [('all',inside|~inside),('kept',inside),('excluded',~inside)]:
            for a,v in [('all',t[keep])]+list(t[keep].groupby('a')):
                filters.append(dict(panel=p,group=group,a=a,fall_share=(v.x[v.x<0]**2).sum()/(t.x[t.x<0]**2).sum(),
                    rise_share=(v.x[v.x>0]**2).sum()/(t.x[t.x>0]**2).sum(),
                    **estimate(v,'zero',52,boot=a=='all')))
        # Quarterly total is measured one year later, starting at F.
        # The denominator for that descriptive flag is the 13 weeks starting at A.
        for a in t.a.unique():
            idx=np.flatnonzero(t.a==a)
            pos=t.id.to_numpy()[idx]
            f=a+65
            y=z[p+'X'][:,pos]
            b=z[other+'X'][:,pos]
            zero=y[f:f+13]
            t.loc[t.a==a,'allmissing']=~np.isfinite(zero).any(axis=0)
            t.loc[t.a==a,'jointmissing']=~np.isfinite(zero).any(axis=0)&~np.isfinite(b[f:f+13]).any(axis=0)
            t.loc[t.a==a,'toend']=~np.isfinite(y[f:]).any(axis=0)
            t.loc[t.a==a,'bothend']=~np.isfinite(y[f:]).any(axis=0)&~np.isfinite(b[f:]).any(axis=0)
            total=np.rint(np.nansum(np.expm1(zero),axis=0))
            base=np.rint(np.nansum(np.expm1(y[a:a+13]),axis=0))
            t.loc[t.a==a,'halve']=(base>0)&(2*total<=base)
            t.loc[t.a==a,'double']=(base>0)&(total>=2*base)
            t.loc[t.a==a,'baseline_zero']=base==0

            # Sensitivity for missing at F, holding trigger and centering population fixed.

            ok=np.isfinite(x[a]+x[a+13])&(np.isfinite(x[a-4:a]).sum(0)>=3)
            replace=np.where(np.isfinite(x[f]),0.,np.nan_to_num(x[a-4:a]).sum(0)/np.maximum(1,np.isfinite(x[a-4:a]).sum(0)))
            ref=center(replace,lab,ok,5)
            t.loc[t.a==a,'ref']=ref[np.argsort(ids)[np.searchsorted(np.sort(ids),pos)]]
        for a,v in [('all',t)]+list(t.groupby('a')):
            for name,g in [('rise',v[v.x>0]),('fall',v[v.x<0])]:
                lost=g.miss52.astype(bool)
                w=g.x**2
                u=g[lost]
                row=dict(panel=p,a=a,side=name,n=len(g),n_missing=len(u),
                         zero_slope=(g.x*g.rzero52).sum()/w.sum(),
                         carry_slope=(g.x*(g.rzero52+g.ref)).sum()/w.sum(),
                         missing_weight=w[lost].sum()/w.sum())
                for col in ['allmissing','jointmissing','toend','bothend','halve','double','baseline_zero']:
                    row[col]=int(g[col].sum())
                    row[col+'_at_miss']=int(u[col].sum())
                    row[col+'_weight']=w[g[col].astype(bool)].sum()/w.sum()
                rows.append(row)
    pd.DataFrame(rows).to_csv(HERE/'fate.csv',index=False,float_format='%.9g')
    pd.DataFrame(filters).to_csv(HERE/'filter_only.csv',index=False,float_format='%.9g')
    print('complete',len(rows))


if __name__=='__main__':
    main()
