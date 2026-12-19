"""What survives fixing the roster, scaling and event before follow-up? Post hoc."""
from itertools import product
import warnings
import numpy as np
import pandas as pd
from anchors import levels, center, mean, window, B
from paired import cluster_ids
from panel import DATES, K, ALIGNED, HERE

DATES_Q = [65,78,91,104,117]


def signature(x,n):
    # Exact equality of all 424 float32 values including the absence pattern.
    return [r.tobytes() for r in np.ascontiguousarray(np.nan_to_num(
        np.concatenate([x,n],axis=0).T,nan=-123.).astype('f4'))]


def exposures(z,p):
    ix=np.flatnonzero(z[p+'rank'][-1]<=K[p])
    ix=ix[np.argsort(z[p+'rank'][-1,ix])]
    x,n=z[p+'X'][:,ix],z[p+'N'][:,ix]
    q='RS' if p=='RC' else 'RC'
    common=z[q+'rank'][-1,ix]<=K[q]
    xx,nn,pr,_=levels(p)
    xx,nn=xx[-212:],nn[-212:]
    now,old=signature(x,n),signature(xx,nn)
    assert len(set(now))==len(now) and len(set(old))==len(old)
    # Old membership only affects the diagnostic subset; never used to define the prefix.
    overlap=np.fromiter(map(set(old).__contains__,now),bool)
    print(p,'full-panel intersection',overlap.sum(),'of',len(ix),'common',common.sum())
    for tag,xx0,mask in [('prefix',x,np.ones(len(ix),bool)),('joint',x,common),
                         ('overlap',x,overlap),('full',xx,pr>=.5)]:
        k=len(ix)
        band=np.searchsorted(k/2.**np.arange(6,-1,-1),np.arange(1,k+1),side='right')
        # Include rank K, using the last within-K band.
        band=np.minimum(band,6)
        yield tag, xx0[:,mask],band[mask],ix[mask] if tag!='full' else np.arange(k)[mask]


def event_table(x,lab,ids,w):
    ma=x if w==1 else np.stack([window(x,a,w,12) for a in range(len(x)-w+1)])
    d=center(ma[13:]-ma[:-13],lab,minimum=5)
    res=[]
    for a in DATES_Q:
        b=a+13
        y=ma[a]
        past=window(x,a-4,4,3)
        ok=np.isfinite(y+ma[b]+past+d[a])
        ev=pd.DataFrame(dict(a=a,id=ids,x=d[a],low=np.minimum(y,ma[b]),prior=past))
        # scale computed on rolling t -> t+13 increments. No information at or after
        # the first event week can enter the prefix estimate.
        for name,rule in [('pre',np.arange(len(d))+13+w<=65),
                          ('all',np.abs(np.arange(len(d))-a)>=13)]:
            xx=d[rule]
            with warnings.catch_warnings():
                warnings.simplefilter('ignore',RuntimeWarning)
                s=np.nanmedian(np.abs(xx),axis=0)/.6745
            s[(np.isfinite(xx).sum(axis=0)<8)|(s<=1e-8)]=np.nan
            ev[name]=np.abs(d[a]/s)>3
        l,r=np.quantile(d[a,ok],[.1,.9])
        ev['tenth']=(d[a]<=l)|(d[a]>=r)
        for L in [13,26,52]:
            raw=x[b+L:b+L+w]
            f=ma[b+L]
            ev['miss'+str(L)]=~np.isfinite(f)
            # Zero-recording arm uses a fixed calendar denominator at the future end.
            for label,v in [('zero',np.nan_to_num(raw).mean(axis=0)),('present',f)]:
                base,net=center(np.stack([past-y,v-past]),lab,ok&np.isfinite(v),5)
                ev['r'+label+str(L)]=base+net
                ev['d'+label+str(L)]=net
        res.append(ev.loc[ok])
    return pd.concat(res,ignore_index=True)


def estimate(t,label,L,boot=False,cl=None):
    x=t.x.to_numpy()
    u=t['r'+label+str(L)].to_numpy()
    v=t['d'+label+str(L)].to_numpy()
    non=t['miss'+str(L)].to_numpy()
    usable=np.isfinite(u+v)
    assert np.all(usable) if label=='zero' else True
    out={}
    stacked=[]
    ids,ix=np.unique(t.id,return_inverse=True)
    for sign,s in [('rise',x>0),('fall',x<0)]:
        good=s&usable
        vals=np.column_stack([x[good]**2,x[good]*u[good],x[good]*v[good]])
        part=np.zeros((len(ids),3))
        np.add.at(part,ix[good],vals)
        stacked.append(part)
        out[sign+'_n']=good.sum()
        out[sign+'_distinct']=(part[:,0]>0).sum()
        out[sign+'_absent']=non[s].mean() if s.any() else np.nan
        out[sign+'_misswt']=(x[non&s]**2).sum()/(x[s]**2).sum() if s.any() else np.nan
        den=part[:,0].sum()
        out[sign+'_maxwt']=part[:,0].max()/den if den else np.nan
        out[sign+'_floorwt']=np.sum((x[good&(t.low.to_numpy()==0)])**2)/den if den else np.nan
    vals=np.column_stack(stacked)
    def ratio(vv):
        with np.errstate(invalid='ignore',divide='ignore'):
            return vv[...,1:3]/vv[...,0:1],vv[...,4:]/vv[...,3:4]
    a,b=ratio(vals.sum(0))
    out.update(rise=a[0],fall=b[0],gap=a[0]-b[0],netrise=a[1],netfall=b[1],netgap=a[1]-b[1])
    if boot:
        rng=np.random.default_rng(542)
        up,dn=ratio(vals.sum(0)-vals)
        out['delete_min'],out['delete_max']=np.nanquantile((up-dn)[:,0],[0,1])
        for name in ['id','cluster']:
            m=vals
            if name=='cluster':
                if cl is None:
                    continue
                m=np.zeros((50,6))
                np.add.at(m,cl[ids],vals)
            reps=[]
            for _ in range(0,B,50):
                sums=m[rng.integers(len(m),size=(50,len(m)))].sum(axis=1)
                up,dn=ratio(sums)
                reps.extend(up-dn)
            for k,r in zip(['gap','netgap'],np.array(reps).T):
                out[k+'_'+name+'_lo'],out[k+'_'+name+'_hi']=np.nanquantile(r,[.05,.95])
    return out


def main():
    z=dict(np.load(ALIGNED))
    rows=[]
    detail=[]
    for p in ['RC','RS']:
        for tag,x,lab,ids in exposures(z,p):
            cl=None
            if tag=='prefix':
                cl=np.full(z[p+'X'].shape[1],-1,int)
                cl[ids]=cluster_ids(z,ids)
            for w in [1,13]:
                events=event_table(x,lab,ids,w)
                for scale,label,L in product(['pre','all','tenth'],['zero','present'],[13,26,52]):
                    s=events.loc[events[scale]]
                    spec=dict(panel=p,roster=tag,w=w,scale=scale,missing=label,L=L)
                    rows.append(dict(**spec,**estimate(s,label,L,boot=L==52,cl=cl)))
                    if L==52:
                        for date,t in s.groupby('a'):
                            detail.append(dict(**spec,a=date,**estimate(t,label,L)))
                if tag=='prefix':
                    for cut in [1,10,100]:
                        s=events.loc[events.pre&(events.low>=np.log1p(cut))]
                        rows.append(dict(panel=p,roster=tag,w=w,scale='min'+str(cut),missing='zero',L=52,
                                         **estimate(s,'zero',52,True,cl)))
    pd.DataFrame(rows).to_csv(HERE/'quarter.csv',index=False,float_format='%.9g')
    pd.DataFrame(detail).to_csv(HERE/'quarter_dates.csv',index=False,float_format='%.9g')
    print('trigger weeks',DATES[DATES_Q].date,'second weeks',DATES[np.array(DATES_Q)+13].date)
    print('complete',len(rows),len(detail))


if __name__=='__main__':
    main()
