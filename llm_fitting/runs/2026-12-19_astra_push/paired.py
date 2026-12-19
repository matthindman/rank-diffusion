"""Matched two-stream test of gapped decline persistence. See DESIGN.md."""
import numpy as np
import pandas as pd
from panel import HERE, K, DATES, ORIG, ALIGNED
from anchors import center, mean

B=1000
STREAMS=['RC','RS']
OUTCOMES=['self','selfN','other','otherN']
FLAG=np.isin(DATES,pd.to_datetime(['2020-04-27','2021-06-07']))


def sample(z,source,i,spec='primary'):
    """Trigger from a and b, predict d-c. Eligibility never depends on c,d except in survivor sensitivity."""
    other='RC' if source=='RS' else 'RS'
    p,q=source,other
    a=ORIG[i]
    blocks=a+np.array([0,52,78,130])[:,None]+np.arange(13)
    assert blocks.max()<len(DATES)
    own=spec=='source'
    ok=z[p+'rank'][i]<=K[p]
    if not own:
        ok &= z[q+'rank'][i]<=K[q]
    ids=np.flatnonzero(ok)
    # [field, window, week, id]
    raw=np.stack([z[key][blocks][:,:,ids] for key in (p+'X',p+'N',q+'X',q+'N')])
    keep=~FLAG[blocks] if spec=='unflagged' else np.ones_like(blocks,bool)
    raw=np.where(keep[None,:,:,None],raw,np.nan)
    valid=np.isfinite(raw).sum(axis=2)>=(keep.sum(axis=1)[None,:,None]-1)
    nfield=2 if own else 4
    nblock=4 if spec=='survivors' else 2
    sel=valid[:nfield,:nblock].all(axis=(0,1))
    v=mean(raw,axis=2)
    # The outcome is recorded activity in 13 calendar weeks. No rows means zero recorded.
    if spec!='survivors':
        v[:,2:]=np.nansum(raw[:,2:],axis=2)/keep[None,2:,:,None].sum(axis=2)
    if own:
        v[2:,:2]=np.nansum(raw[2:,:2],axis=2)/keep[None,:2,:,None].sum(axis=2)
    v=v[:,:,sel]
    ids=ids[sel]
    assert np.isfinite(v).all()
    ranks=z[p+'rank'][i,ids]
    tier=np.searchsorted([K[p]//16,K[p]//4],ranks)
    first=v[:,1]-v[:,0]
    last=v[:,3]-v[:,2]
    if spec=='winsor':
        # Robustness on outcomes only. Keep trigger groups unchanged.
        last=np.clip(last,-np.log(10),np.log(10))
    return dict(id=ids,tier=tier,rank=ranks,second=v[0,1],secondN=v[1,1],
                initial=first,follow=last,exit=z[p+'out'][i,ids].astype(float),
                future_invalid=(~valid[:,2:,sel].all(axis=(0,1))).astype(float),
                lost=((np.isfinite(raw[0,3][:,sel])).sum(axis=0)==0).astype(float))


def masks(x):
    l,h=np.quantile(x,[.1,.9])
    return x<=l,x>=h


def compute(s,trigger=0,idx=None,matched=False):
    if idx is None:
        idx=slice(None)
    g=s['tier'][idx]
    x=center(s['initial'][trigger,idx],g)
    y=center(s['follow'][:,idx],g)
    lf,rt=masks(x)
    f,r=lf.astype(float),rt.astype(float)
    if matched:
        # Equalize the absolute change distribution within tier; keep overlap only.
        code=np.floor(np.abs(x)/.2).astype(int)*3+g
        n0=np.bincount(code,weights=f)
        n1=np.bincount(code,weights=r)
        mass=np.minimum(n0,n1)
        f*=mass[code]/np.maximum(1,n0[code])
        r*=mass[code]/np.maximum(1,n1[code])
        assert f.sum()>0 and np.isclose(f.sum(),r.sum())
    stats=dict(n=len(x),tail_mass=f.sum())
    for label,w in [('fall',f),('rise',r)]:
        den=(w*x).sum()
        stats['x_'+label]=den/w.sum()
        for key,a in zip(OUTCOMES,y):
            stats[key+'_'+label]=(a*w).sum()/den
            stats['dy_'+key+'_'+label]=(a*w).sum()/w.sum()
        for key in ['future_invalid','lost','exit']:
            stats[key+'_'+label]=(w*s[key][idx]).sum()/w.sum()
    for key in OUTCOMES:
        stats[key+'_D']=stats[key+'_fall']-stats[key+'_rise']
    stats['other_vol_half']=stats['otherN_D']-.5*stats['other_D']
    stats['self_vol_half']=stats['selfN_D']-.5*stats['self_D']
    return stats


def corroborate(s):
    # Within loss quintile (within bottom decile) x prefix tier: split by contemporaneous other growth.
    tier=s['tier']
    d=center(s['initial'],tier)
    x=d[0]
    y=center(s['follow'],tier)
    sel=masks(x)[0]
    loss_bin=np.searchsorted(np.quantile(x[sel],[.2,.4,.6,.8]),x)
    z=3*loss_bin+tier
    t=np.zeros(len(x))
    for b in np.unique(z[sel]):
        ids=np.flatnonzero(sel&(z==b))
        order=ids[np.argsort(d[2,ids],kind='stable')]
        n=len(ids)//2
        if n:
            t[order[:n]]=1
            t[order[-n:]]=-1
    use=t!=0
    assert abs(t.sum())==0
    a=t[use]/2
    measures=np.stack([x,d[2],s['second'],s['rank']/s['rank'].max(),y[0],s['exit'],y[1]])
    names=['loss','other','level','rank_scaled','future','outside','futureN']
    # Regress out group fixed effects then residualize the treatment against x and B.
    group=z[use]
    controls=center(np.stack([x,s['second']])[:,use],group).T
    resid=a-np.einsum('ij,j->i',controls,np.linalg.lstsq(controls,a,rcond=None)[0])
    out=dict(n=int(use.sum()))
    # Save additive identity-level contributions for fixed-design confidence intervals.
    influence=[]
    for mode,w in [('raw',a),('adjusted',resid)]:
        coeff=w/(w*a).sum()
        for name,m in zip(names,measures):
            out[mode+'_'+name]=(coeff*m[use]).sum()
        resp=center(measures[4:6,use],group).T
        xmat=np.column_stack([a,controls]) if mode=='adjusted' else a[:,None]
        errors=resp-np.einsum('ij,jk->ik',xmat,np.linalg.lstsq(xmat,resp,rcond=None)[0])
        influence.append(coeff[:,None]*errors)
    return out,s['id'][use],np.column_stack(influence)


def cluster_ids(z,ids):
    # Reproduce stage1_asymmetry.build_comovement_clusters with explicit sums instead
    # of Accelerate matmul (NumPy 2.0.1 raised FP warnings on the latter).
    # These affect uncertainty only, never membership, ranking, or a point estimate.
    both=(np.nan_to_num(z['RCX'][:,ids])+np.nan_to_num(z['RSX'][:,ids]))*.5
    d=np.diff(both,axis=0)
    d-=d.mean(axis=1,keepdims=True)
    sd=d.std(axis=0)
    scaled=np.clip(d/np.where(sd>1e-6,sd,1.),-5,5)
    cov=np.einsum('ti,ui->tu',scaled,scaled)/len(ids)
    u=np.linalg.eigh(cov)[1][:,-15:]
    features=np.einsum('ti,tk->ik',scaled,u)
    features/=np.maximum(np.linalg.norm(features,axis=1,keepdims=True),1e-8)
    centers=features[np.random.default_rng(42).choice(len(ids),50,replace=False)]
    lab=np.zeros(len(ids),dtype=int)
    for _ in range(25):
        dist=(features**2).sum(1)[:,None]+(centers**2).sum(1)-2*np.einsum('ik,jk->ij',features,centers)
        assert np.isfinite(dist).all()
        last,lab=lab,dist.argmin(axis=1)
        if np.array_equal(lab,last):
            break
        for j in np.unique(lab):
            centers[j]=features[lab==j].mean(axis=0)
    return lab

def resample(samples,z,seed):
    ids,inv=np.unique(np.concatenate([a['id'] for a in samples]),return_inverse=True)
    memberships=np.split(inv,np.cumsum([len(a['id']) for a in samples])[:-1])
    cl=cluster_ids(z,ids)
    cluster_count=int(cl.max()+1)
    assert cl.min()==0
    stats={}
    keys=['self_D','other_D','selfN_D','otherN_D','other_vol_half','self_vol_half',
          'self_fall','self_rise','other_fall','other_rise','dy_other_fall','dy_other_rise']
    rng=np.random.default_rng(seed)
    # A single resampling multiplicity follows each id or cluster across all five origins.
    for label,count in [('id',len(ids)),('cluster',cluster_count)]:
        reps=[]
        for _ in range(B):
            weights=np.bincount(rng.integers(count,size=count),minlength=count)
            if label=='cluster':
                weights=weights[cl]
            batch=[]
            for s,map_id in zip(samples,memberships):
                ix=np.repeat(np.arange(len(map_id)),weights[map_id])
                est=compute(s,idx=ix)
                batch.append([est[k] for k in keys])
            reps.append(np.mean(batch,axis=0))
        assert np.isfinite(reps).all()
        for key,values in zip(keys,np.array(reps).T):
            stats[key+'_'+label+'_lo'],stats[key+'_'+label+'_hi']=np.quantile(values,[.05,.95])
    stats['distinct']=len(ids)
    stats['clusters']=cluster_count
    return stats


def shuffle(samples,seed):
    # Negative identity control. A new independent shuffle per date within prefix tier.
    rng=np.random.default_rng(seed)
    out=np.zeros(B)
    for s in samples:
        g=s['tier']
        x=center(s['initial'][0],g)
        y=center(s['follow'][2],g)
        l,h=masks(x)
        influence=l/x[l].sum()-h/x[h].sum()
        for j in np.unique(g):
            m=g==j
            for _ in range(0,B,50):
                val=rng.permuted(np.broadcast_to(y[m],(50,m.sum())),axis=1)
                out[_:_+50]+=(val*influence[m]).sum(axis=1)/len(samples)
    return dict(zip(['shuffle05','shuffle50','shuffle95'],np.quantile(out,[.05,.5,.95])))


def cor_band(samp,vals,seed):
    rng=np.random.default_rng(seed)
    ids=np.unique(np.concatenate([r[1] for r in vals]))
    eff=np.zeros((len(ids),4))
    for _,sub,v in vals:
        eff[np.searchsorted(ids,sub)]+=v/len(samp)
    assert np.max(np.abs(eff.sum(axis=0)))<1e-8
    draw=[]
    for _ in range(0,B,50):
        draw.extend(eff[rng.integers(len(ids),size=(50,len(ids)))].sum(axis=1))
    point=pd.DataFrame([r[0] for r in vals]).mean().to_dict()
    for key,v in zip(['raw_future','raw_outside','adjusted_future','adjusted_outside'],np.array(draw).T):
        point[key+'_lo'],point[key+'_hi']=point[key]+np.quantile(v,[.05,.95])
    return point


def analyze():
    z=dict(np.load(ALIGNED))
    rows,summary,cor=[],[],[]
    for p in STREAMS:
        for spec in ['primary','survivors','source','unflagged','winsor','matched','counts']:
            samples=[sample(z,p,i,spec) for i in range(len(ORIG))]
            est=[compute(s,trigger=int(spec=='counts'),matched=spec=='matched') for s in samples]
            rows.extend(dict(source=p,spec=spec,a=a,**r) for a,r in zip(ORIG,est))
            m=pd.DataFrame(est)
            s=m.mean().to_dict()
            for key in ['self_D','other_D','otherN_D']:
                s[key+'_positive']=int((m[key]>0).sum())
                leave=(m[key].sum()-m[key])/(len(m)-1)
                s[key+'_loo_min'],s[key+'_loo_max']=leave.min(),leave.max()
            if spec=='primary':
                print('resampling',p,flush=True)
                s.update(resample(samples,z,1118))
                s.update(shuffle(samples,553))
                vals=[corroborate(t) for t in samples]
                cor.extend(dict(source=p,a=a,**r[0]) for a,r in zip(ORIG,vals))
                cor.append(dict(source=p,a='all',**cor_band(samples,vals,1230)))
            print(p,spec,*(round(s[k],4) for k in ['n','self_D','other_D','otherN_D']),flush=True)
            summary.append(dict(source=p,spec=spec,**s))
    for fn,tab in [('paired_origins',rows),('paired_summary',summary),('corroboration',cor)]:
        pd.DataFrame(tab).to_csv(HERE/(fn+'.csv'),index=False,float_format='%.9g')


if __name__=='__main__':
    analyze()
