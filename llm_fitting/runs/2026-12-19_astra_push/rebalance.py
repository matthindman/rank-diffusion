"""Second-pass verification of the post hoc risk comparison, with estimated weights."""
import numpy as np
import pandas as pd
from panel import ALIGNED,HERE,ORIG
from paired import cluster_ids
from challenge import build,match,center

N=500


def measure(frame,rep=None):
    ids,x,y,cov,tier,_=frame
    if rep is not None:
        idx=np.repeat(np.arange(len(ids)),rep[ids])
        tier=tier[idx]
        x,y,cov=center(x[idx],tier),y[idx],cov[idx]
    w,mass=match(x,tier,cov,'balance')
    f,m,r=(w*y[:,1]).sum(1)
    diff=dict(fall=f,rise=r,gap=f-r,middle=m,retained=10*mass/len(x))
    if rep is not None:
        return diff
    # No outcomes are used in matching. Exclude zero bases only as a diagnostic.
    share=(w*y[:,4]).sum(1)
    fp,_,rp=np.array([f,m,r])/(1-share)
    # Quantify any difference in the shape of the magnitude distribution after tilting.
    ix=np.argsort(abs(x))
    ks=np.abs(np.cumsum((w[0]-w[2])[ix])).max()
    level=abs(x)
    mu=(w*level).sum(1)
    sd=np.sqrt(np.sum(w*(level-mu[:,None])**2,axis=1))
    return dict(**diff,positive_gap=fp-rp,post_tilt_KS=ks,fall_sd=sd[0],rise_sd=sd[-1])


def run():
    z=dict(np.load(ALIGNED))
    src=pd.read_csv(HERE/'match.csv').query("mode=='balance' & spec=='primary' & a=='all'")
    output=[]
    for p in ('RC','RS'):
        for j in (0,1):
            frames=[build(z,p,i,j) for i in range(len(ORIG))]
            ids=np.unique(np.concatenate([f[0] for f in frames]))
            ix=np.full(z['RCX'].shape[1],-1)
            point=pd.DataFrame([measure(f) for f in frames]).mean().to_dict()
            np.testing.assert_allclose(point['gap'],src.query('source==@p & j==@j').halvingGap.iloc[0],atol=1.e-8)
            rng=np.random.default_rng(1691)
            for label,group in [('id',np.arange(len(ids))),('cluster',cluster_ids(z,ids))]:
                ix[ids]=group
                c=group.max()+1
                rows=[]
                failed=0
                for rep in range(N):
                    w=np.bincount(rng.integers(c,size=c),minlength=c)[ix]
                    try:
                        draws=[measure(f,w) for f in frames]
                    except ValueError as e:
                        if 'common support' not in str(e):
                            raise
                        failed+=1
                        continue
                    rows.append([np.mean([d[k] for d in draws]) for k in ('fall','rise','gap','middle','retained')])
                report=dict(source=p,j=j,band=label,reps=N,failed=failed,**point)
                for k,v in zip(['fall','rise','gap','middle','retained'],np.array(rows).T):
                    report[k+'_lo'],report[k+'_median'],report[k+'_hi']=np.quantile(v,[.05,.5,.95])
                print(p,j,label,'failed',failed,'gap',report['gap_lo'],report['gap_hi'],flush=True)
                output.append(report)
                pd.DataFrame(output).to_csv(HERE/'rebalance.csv',index=False,float_format='%.9g')


if __name__=='__main__':
    run()
