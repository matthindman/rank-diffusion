"""Post hoc tests of sign symmetry, level balance and redundancy. See CHALLENGE.md."""
import numpy as np
import pandas as pd
from anchors import center,mean,B
from panel import ALIGNED,ORIG,HERE,K
from paired import sample,cluster_ids,masks


def expbalance(w,cov,goal):
    # Exponential tilting to match means. Solve the convex dual by Newton steps.
    good=w>0
    u=cov[good]-goal
    logw=np.log(w[good])
    for _ in range(60):
        prob=np.exp(logw-logw.max())
        prob/=prob.sum()
        err=np.einsum('i,ij->j',prob,u)
        if np.max(np.abs(err))<1.e-8:
            res=np.zeros_like(w)
            res[good]=prob
            return res
        hess=np.einsum('i,ij,ik->jk',prob,u-err,u-err)
        step=np.einsum('ij,j->i',u,np.linalg.lstsq(hess,err,rcond=None)[0])
        logw-=step/max(1.,np.max(np.abs(step))/2)
    raise ValueError('no common support for moment balance')


def match(x,tier,cov,mode):
    """Equal masses by permanent tier and 0.2-log magnitude bin. Also use prefix volatility in strict arms."""
    threshold=np.max(np.abs(np.quantile(x,[.1,.9])))
    g=tier
    if mode!='magnitude':
        for v in (cov[:,0],cov[:,1]):
            g=g*3+np.searchsorted(np.quantile(v,[1/3,2/3]),v)
    r=np.searchsorted(np.unique(g),g)
    code=(np.floor(np.abs(x)/.2).astype(int)*(r.max()+1)+r)
    low=x<=-threshold
    high=x>=threshold
    mid=np.abs(x)<=.1
    nf,nr=[np.bincount(code,weights=ix) for ix in (low,high)]
    overlap=np.minimum(nf,nr)[code]
    wf=low*overlap/np.maximum(1,nf[code])
    wr=high*overlap/np.maximum(1,nr[code])
    nm=np.bincount(r,weights=mid)[r]
    wm=mid*np.bincount(r,weights=wf)[r]/np.maximum(nm,1)
    wf[nm==0]=wr[nm==0]=0
    assert np.allclose(np.bincount(code,weights=wf),np.bincount(code,weights=wr))
    assert wf.sum()>0 and abs(wm.sum()-wf.sum())<1.e-6
    mass=wf.sum()
    w=np.stack([wf,wm,wr])/mass
    if mode=='balance':
        target=np.einsum('ki,ij->kj',w,cov).mean(axis=0)
        # Equalize magnitude for the two outer groups. Require x=0 on average at the center.
        mag=np.sum((w[0]+w[2])*np.abs(x))/2
        design=np.column_stack([cov,x])
        for j in range(3):
            w[j]=expbalance(w[j],design,np.r_[target,(j-1)*mag])
    return w,mass


def build(z,p,i,j,spec='primary'):
    s=sample(z,p,i,spec)
    ids=s['id']
    q='RC' if p=='RS' else 'RS'
    a=ORIG[i]
    key='X' if j==0 else 'N'
    rows=[z[t+key][:,ids] for t in (p,q)]
    # Pre-origin level and scale. Absent weeks are zero recorded activity.
    pre=np.stack([np.nan_to_num(v[:a]) for v in rows])
    vol=np.median(np.abs(np.diff(pre,axis=1)),axis=1)
    lev=pre.mean(axis=1)
    ranks=np.stack([np.log(z[t+'rank'][i,ids]) for t in (p,q)])
    cov=np.vstack((vol,lev,ranks)).T
    cov=(cov-cov.mean(axis=0))/cov.std(axis=0)
    x=center(s['initial'][j],s['tier'])
    t1,t2=[np.rint(np.nansum(np.expm1(rows[1][t:t+13]),axis=0)) for t in (a+78,a+130)]
    half=(t1>0)&(2*t2<=t1)
    twice=(t1>0)&(t2>=2*t1)
    y=s['follow'][j+2]
    vals=np.column_stack([y,half,twice,np.clip(y,-np.log(2),np.log(2)),t1==0,t2==0])
    # Target-only history for the redundancy test, measured no later than the trigger.
    ta,tb=[mean(rows[1][t:t+13]) for t in (a,a+52)]
    base=np.column_stack([cov[:,[1,3,4,5]],ta,tb,tb-ta])
    return ids,x,vals,cov,s['tier'],base


def estimates(frame,mode):
    ids,x,y,cov,tier,_=frame
    w,mass=match(x,tier,cov,mode)
    balance=np.einsum('ki,ij->kj',w,cov)
    out=dict(n=len(x),mass=mass,retained=mass/(len(x)*.1),max_imbalance=np.ptp(balance,axis=0).max(),
             max_weight=w.max(),min_ess=1./np.sum(w**2,axis=1).max())
    keys=['change','halve','double','clipped','zeroStart','zeroEnd']
    avg=np.einsum('ki,ij->kj',w,y)
    for j,name in enumerate(['fall','middle','rise']):
        out.update({name+'_'+col:avg[j,k] for k,col in enumerate(keys)})
        out[name+'_x']=np.sum(w[j]*x)
    # Contrasts: conditional midpoint, clipped midpoint, fall-v-rise halving risk,
    # excess halving relative to excess doubling, with matched middle baseline.
    effects=[]
    for label,k in [('midpoint',0),('clippedMid',3),('halvingGap',1),('net',None)]:
        co=np.zeros_like(avg)
        if k is None:
            co[0,1]=1
            co[1,1]=-1
            co[2,2]=-1
            co[1,2]=1
        else:
            co[:,k]=[1,0,-1] if k==1 else [.5,-1,.5]
        out[label]=np.sum(co*avg)
        effects.append(np.sum([w[t]*np.sum((y-avg[t])*co[t],axis=1) for t in range(3)],axis=0))
    return ids,out,np.column_stack(effects)


def interval(est,keys,cl):
    # Fixed-design linearization, conditional on matched weights or fitted nuisance functions.
    ids=np.unique(np.concatenate([a[0] for a in est]))
    influence=np.zeros((len(ids),len(keys)))
    for sub,_,inf in est:
        influence[np.searchsorted(ids,sub)]+=inf/len(est)
    assert np.max(np.abs(influence.sum(0)))<1.e-6
    agg=pd.DataFrame([t[1] for t in est]).mean().to_dict()
    rng=np.random.default_rng(9991)
    for label,ix in [('id',np.arange(len(ids))),('cluster',cl[ids])]:
        c=ix.max()+1
        eff=np.zeros((c,len(keys)))
        np.add.at(eff,ix,influence)
        draw=rng.multinomial(c,np.full(c,1./c),size=B)
        result=np.einsum('bi,ij->bj',draw,eff)
        for j,key in enumerate(keys):
            agg[key+'_'+label+'_lo'],agg[key+'_'+label+'_hi']=agg[key]+np.quantile(result[:,j],[.05,.95])
    return agg


def redundancy(frame,comp,method):
    """Within-date cross-fit. Overlap-weight the two groups. No causal interpretation."""
    from sklearn.ensemble import HistGradientBoostingRegressor
    ids,x,y,cov,tier,z=frame
    low,high=masks(x)
    mid=(x>=np.quantile(x,.4))&(x<=np.quantile(x,.6))
    sub=low|(high if comp=='rise' else mid)
    ids,z,y,t=ids[sub],z[sub],y[sub,:2],low[sub].astype(float)
    z=(z-z.mean(axis=0))/z.std(axis=0)
    codes=np.searchsorted(np.quantile(z[:,-1],np.arange(.1,1,.1)),z[:,-1])
    z=np.column_stack([z,np.eye(10)[codes]])
    fold=ids%5
    residual=np.empty((len(ids),3))
    for f in range(5):
        tr,te=fold!=f,fold==f
        u=np.column_stack([t,y])
        if method=='linear':
            design=np.column_stack([np.ones(len(z)),z])
            pred=np.einsum('ij,jk->ik',design[te],np.linalg.lstsq(design[tr],u[tr],rcond=None)[0])
        elif method=='flex':
            pred=np.column_stack([HistGradientBoostingRegressor(max_iter=100,max_leaf_nodes=7,
                min_samples_leaf=25,learning_rate=.07,early_stopping=False,random_state=12
                ).fit(z[tr],target[tr]).predict(z[te]) for target in u.T])
        residual[te]=u[te]-pred
    d=residual[:,0]
    prop=t-d
    num=d[:,None]*residual[:,1:]
    beta=num.sum(axis=0)/(d*d).sum()
    inf=(num-d[:,None]**2*beta)/(d*d).sum()
    out=dict(change=beta[0],halving=beta[1],n=len(t),residualVar=np.mean(d*d),
             overlap=np.mean((prop>=.1)&(prop<=.9)))
    return ids,out,inf


def plants():
    # Five samples per seed. The null has signed momentum and non-Gaussian scale mixtures.
    result=[]
    for seed in range(1000,1040):
        rng=np.random.default_rng(seed)
        for i in range(5):
            n=4700
            g=rng.choice(3,size=n,p=[.10,.30,.60])
            cov=rng.normal(size=(n,6))
            amp=np.exp(.25*cov[:,0]+.1*cov[:,1])
            x=center(.45*amp*rng.standard_t(5,n),g)
            y=-.25+.1*g+.18*x+.12*np.tanh(x)+.4*amp*(1+.4*np.abs(x))*rng.standard_t(6,n)
            # Shift only the future, conditional on a fall. Exact same innovations, groups and code.
            for mode in ['magnitude','balance']:
                for alt,yy in [('odd',y),('decline',y+.45*np.minimum(0,x))]:
                    v=np.column_stack([yy,yy<=-np.log(2),yy>=np.log(2),np.clip(yy,-np.log(2),np.log(2)),yy*0,yy*0])
                    _,res,_=estimates((np.arange(n),x,v,cov,g,None),mode)
                    result.append(dict(seed=seed,mode=mode,world=alt,midpoint=res['midpoint']))
    return pd.DataFrame(result).groupby(['seed','mode','world'],as_index=False).mean()


def main():
    z=dict(np.load(ALIGNED))
    ids=np.unique(np.concatenate([sample(z,'RC',i)['id'] for i in range(5)]))
    cl=np.full(z['RSX'].shape[1],-1,int)
    cl[ids]=cluster_ids(z,ids)
    rows,extra=[],[]
    for p in ['RC','RS']:
        for j in [0,1]:
            for spec in ['primary','survivors']:
                frames=[build(z,p,i,j,spec) for i in range(5)]
                for mode in ['magnitude','volatility','balance']:
                    est=[estimates(frame,mode) for frame in frames]
                    main=interval(est,['midpoint','clippedMid','halvingGap','net'],cl)
                    config=dict(source=p,j=j,spec=spec,mode=mode)
                    rows.extend(dict(**config,a=a,**v[1]) for a,v in zip(ORIG,est))
                    rows.append(dict(**config,a='all',**main))
                if spec!='primary':
                    continue
                for method in ['linear','flex']:
                    for comp in ['rise','middle']:
                        est=[redundancy(frame,comp,method) for frame in frames]
                        main=interval(est,['change','halving'],cl)
                        config=dict(source=p,j=j,method=method,vs=comp)
                        extra.extend(dict(**config,a=a,**v[1]) for a,v in zip(ORIG,est))
                        extra.append(dict(**config,a='all',**main))
                print('done',p,j)
    pd.DataFrame(rows).to_csv(HERE/'match.csv',index=False,float_format='%.9g')
    pd.DataFrame(extra).to_csv(HERE/'increment.csv',index=False,float_format='%.9g')
    tab=plants()
    tab.to_csv(HERE/'symmetry_plants.csv',index=False,float_format='%.9g')
    print(tab.groupby(['world','mode']).midpoint.quantile([.05,.5,.95]))


if __name__=='__main__':
    main()
