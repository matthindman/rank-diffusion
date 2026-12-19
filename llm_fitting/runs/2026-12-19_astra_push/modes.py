"""What moves together, and how often does a fall precede another halving? Post hoc."""
from itertools import product
import numpy as np
import pandas as pd
from scipy.stats import rankdata
from anchors import center, B
from paired import sample, cluster_ids, masks
from panel import HERE, ALIGNED, ORIG, K, DATES

LOG2 = np.log(2.)


def incidence(s,z,i,p,trigger,version):
    q='RS' if p=='RC' else 'RC'
    a=ORIG[i]
    ids=s['id']
    d=center(s['initial'][trigger],s['tier'])
    dy=s['follow'][2+trigger].copy()
    if version=='total':
        b=z[q+('X' if trigger==0 else 'N')][:,ids]
        # Log1p of the quarter's total. Same prespecified trigger cohort throughout.
        u,v=[1.+np.rint(np.nansum(np.expm1(b[t:t+13]),axis=0)) for t in [a+78,a+130]]
        dy=np.log(v/u)
        # Exact equality at 2:1 must count in both directions.
        np.testing.assert_equal(dy<=-LOG2,2*v<=u)
        np.testing.assert_equal(dy>= LOG2,2*u<=v)
    if version=='relative':
        dy=center(dy,s['tier'])
    l,h=masks(d)
    # One central quintile, not a mixture of the two tails.
    lc,hc=np.quantile(d,[.4,.6])
    m=(d>=lc)&(d<=hc)
    return ids,d,dy,(l,m,h)


def risk(inc):
    ids,d,y,groups=inc
    rows=[]
    for g,take in zip(['fall','middle','rise'],groups):
        x,v=d[take],y[take]
        rows.append(dict(group=g,n=len(v),trigger=x.mean(),mean=v.mean(),median=np.median(v),
                         halve=np.mean(v<=-LOG2),double=np.mean(v>=LOG2),negative=np.mean(v<0),
                         close=np.mean(np.abs(v)<LOG2),
                         clipped=np.clip(v,-LOG2,LOG2).mean()))
    return rows


def rate_draws(inc,cl,seed):
    # Fixed trigger groups. Pair across dates, resampling whole histories.
    rng=np.random.default_rng(seed)
    raw=[]
    for ids,d,y,(l,m,h) in inc:
        den=np.array([l,m,h,h,m,l]).astype(float).T
        num=den*np.column_stack([y<=-LOG2]*3+[y>=LOG2]*3)
        raw.append((ids,num,den))
    out={}
    for band in ['id','cluster']:
        all_ids=np.unique(np.concatenate([row[0] for row in raw]))
        index=np.zeros(len(cl),int)
        index[all_ids]=np.arange(len(all_ids))
        if band=='cluster':
            index=cl
        count=index.max()+1
        arr=np.zeros((count,len(inc),12))
        for j,(ids,num,den) in enumerate(raw):
            np.add.at(arr[:,j],index[ids],np.column_stack([num,den]))
        pts=[arr.sum(axis=0)[None]]
        for _ in range(0,B,50):
            c=rng.multinomial(count,np.full(count,1/count),size=50)
            pts.append(np.einsum('bi,ijk->bjk',c,arr))
        vv=np.vstack(pts)
        rates=(vv[:,:,:6]/vv[:,:,6:]).mean(axis=1)
        assert np.isfinite(rates).all()
        f,m,r,w,mid,lo=rates.T
        for name,v in dict(halve_fall=f,halve_mid=m,halve_rise=r,double_rise=w,double_mid=mid,
                           double_fall=lo,excess_fall=f-m,excess_rise=w-mid,raw_gap=f-w,
                           net_gap=(f-m)-(w-mid),fall_RR=f/m).items():
            out[name]=v[0]
            out[name+'_'+band+'_lo'],out[name+'_'+band+'_hi']=np.quantile(v[1:],[.05,.95])
    return out


def get_modes(s,z,i,j,idx=slice(None),full=True):
    ids=s['id'][idx]
    # A symmetric past-only rank index. Cut its empirical distribution at 1/16,1/4.
    score=np.sqrt(z['RCrank'][i,ids]*z['RSrank'][i,ids])
    tier=np.searchsorted(np.quantile(score,[1/16,1/4]),score)
    x,y=[center(s[phase][[j,j+2]][:,idx],tier) for phase in ['initial','follow']]
    g,m=(x[0]+x[1])/2,(x[0]-x[1])/2
    h,n=(y[0]+y[1])/2,(y[0]-y[1])/2
    cov=np.mean
    out=dict(GG=cov(g*h),GM=cov(g*n),MG=cov(m*h),MM=cov(m*n),
             CC=cov(x[0]*y[0]),CS=cov(x[0]*y[1]),SC=cov(x[1]*y[0]),SS=cov(x[1]*y[1]))
    for key,u,v in [('G',g,h),('M',m,n)]:
        l,r=masks(u)
        fall=v[l].mean()/u[l].mean()
        rise=v[r].mean()/u[r].mean()
        out[key+'_D']=fall-rise
        if full:
            a,b=rankdata(u),rankdata(v)
            out[key+'_rho']=np.mean((a-a.mean())*(b-b.mean()))/(a.std()*b.std())
            out[key+'_fall']=fall
            out[key+'_rise']=rise
            out[key+'_var']=u.var()
            out[key+'_slope']=cov(u*v)/u.var()
    if full:
        assert np.isclose(out['GG']+out['MM'],(out['CC']+out['SS'])/2)
        out['corr_CS']=cov(x[0]*x[1])/(x[0].std()*x[1].std())
    return out


def mode_ci(samples,z,j,cl):
    ids,inv=np.unique(np.concatenate([a['id'] for a in samples]),return_inverse=True)
    ix=np.split(inv,np.cumsum([len(a['id']) for a in samples])[:-1])
    rng=np.random.default_rng(624)
    res={}
    keys=['GG','MM','GM','MG','G_D','M_D']
    for name,lab in [('id',np.arange(len(ids))),('cluster',cl[ids])]:
        c=lab.max()+1
        vals=[]
        for _ in range(B):
            w=np.bincount(rng.integers(c,size=c),minlength=c)[lab]
            batch=[]
            for i,(s,mapids) in enumerate(zip(samples,ix)):
                cols=np.repeat(np.arange(len(mapids)),w[mapids])
                q=get_modes(s,z,i,j,cols,False)
                batch.append([q[k] for k in keys])
            vals.append(np.mean(batch,axis=0))
        for key,v in zip(keys,np.array(vals).T):
            res[key+'_'+name+'_lo'],res[key+'_'+name+'_hi']=np.quantile(v,[.05,.95])
    return res


def quarterly(s,z,i,p,j):
    q='RS' if p=='RC' else 'RC'
    ids=s['id']
    a=ORIG[i]
    d=center(s['initial'][j],s['tier'])
    l,h=masks(d)
    b=z[q+('X' if j==0 else 'N')][:,ids]
    last=np.stack([np.nan_to_num(b[t:t+13]).mean(axis=0) for t in range(a+78,a+131,13)])
    y=center(np.diff(last,axis=0),s['tier'])
    rows=[]
    for k,u in enumerate(y):
        fall=u[l].mean()/d[l].mean()
        rise=u[h].mean()/d[h].mean()
        rows.append(dict(a=a,j=j,source=p,quarter=k+1,start=str(DATES[a+78+13*k].date()),fall=fall,rise=rise,D=fall-rise))
    return rows


def main():
    z=dict(np.load(ALIGNED))
    samps={p:[sample(z,p,i) for i in range(5)] for p in ['RC','RS']}
    for a,b in zip(samps['RC'],samps['RS']):
        np.testing.assert_array_equal(a['id'],b['id'])
    ids=np.unique(np.concatenate([s['id'] for s in samps['RC']]))
    cl=np.full(z['RCX'].shape[1],-1,int)
    cl[ids]=cluster_ids(z,ids)
    modes,risks,rates,quarters=[],[],[],[]
    for j in [0,1]:
        m=samps['RC']
        vals=[dict(j=j,a=a,**get_modes(s,z,i,j)) for i,(a,s) in enumerate(zip(ORIG,m))]
        modes.extend(vals)
        point=pd.DataFrame(vals).mean().to_dict()
        point.update(mode_ci(m,z,j,cl))
        point['a']='all'
        modes.append(point)
        print('modes',j,point['G_D'],point['M_D'],flush=True)
        for p,version in product(['RC','RS'],['raw','relative','survivors','total']):
            ss=samps[p] if version!='survivors' else [sample(z,p,i,'survivors') for i in range(5)]
            inc=[incidence(s,z,i,p,j,version) for i,s in enumerate(ss)]
            spec=dict(source=p,j=j,version=version)
            for i,(a,frame) in enumerate(zip(ORIG,inc)):
                risks.extend(dict(a=a,**spec,**r) for r in risk(frame))
                if version=='raw':
                    quarters.extend(quarterly(ss[i],z,i,p,j))
            row=rate_draws(inc,cl,3341)
            rates.append(dict(**spec,**row))
    for name,v in [('modes',modes),('risk_origins',risks),('risk',rates),('quarters',quarters)]:
        pd.DataFrame(v).to_csv(HERE/(name+'.csv'),index=False,float_format='%.9g')


if __name__=='__main__':
    main()
