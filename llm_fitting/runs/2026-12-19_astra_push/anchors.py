"""Two estimands on matched observations. All measures are descriptive."""
from itertools import product
import json
import warnings
import numpy as np
import pandas as pd
from panel import CACHE, HERE, K, LABELS, filehash

B = 1000
SEED = 703
SEL = {'RC':(13,52,13,13,.9),'RS':(13,52,13,13,.9),'IG':(4,16,4,4,.75),'FB':(4,26,4,4,.9)}


def mean(y,axis=0):
    finite=np.isfinite(y)
    num=np.nansum(y,axis=axis)
    cnt=finite.sum(axis=axis)
    return np.where(cnt,num/np.maximum(cnt,1),np.nan)


def center(y,lab,ok=None,minimum=1):
    y = np.asarray(y)
    yy=np.full_like(y,np.nan,dtype=float)
    if ok is not None:
        y=np.where(ok,y,np.nan)
    for b in np.unique(lab):
        where=lab==b
        u=y[...,where]
        yy[...,where]=np.where((np.isfinite(u).sum(axis=-1)>=minimum)[...,None],
                               u-mean(u,axis=-1)[...,None],np.nan)
    return yy


def window(y,a,w,need):
    assert a>=0 and a+w<=len(y)
    v=y[a:a+w]
    return np.where(np.isfinite(v).sum(axis=0)>=need,mean(v),np.nan)


def levels(p):
    f=CACHE/(LABELS[p]+'.npz')
    with np.load(f, allow_pickle=False) as z:
        k=K[p]
        assert z['K']==k
        r=z['R']
        perm=np.where(np.isfinite(r),r,z['floors'][:,None]).mean(axis=0)
        np.testing.assert_allclose(perm,z['rperm'])
        assert np.all(np.diff(perm)>=0)
        x=z['X'][:,:k].astype(float)
        n=np.log1p(z['C'][:,:k].astype(float))
        pres=z['pres'][:k]
        assert np.array_equal(np.isfinite(x),np.isfinite(n))
        return x,n,pres,filehash(f)


def figure4(x,pres,p):
    w,h,g,step,f=SEL[p]
    k=x.shape[1]
    ok=pres>=(.5 if p=='IG' else 0.)
    x=x[:,ok]
    lab=np.searchsorted([k//16,k//4],np.arange(1,k+1)[ok])
    rows=[]
    for a in range(0,len(x)-2*(w+h)-g+1,step):
        aa,bb,cc,dd=[window(x,i,w,w*f) for i in (a,a+h,a+h+w+g,a+2*h+w+g)]
        good=np.isfinite(aa+bb+cc+dd)
        u,v=center(np.stack([bb-aa,dd-cc]),lab,good,31)
        l,r=np.nanquantile(u,[.1,.9])
        f1,f2=[v[b].mean()/u[b].mean() for b in (u<=l,u>=r)]
        rows.append(dict(panel=p,origin=a,n=np.isfinite(u).sum(),fall=f1,rise=f2,D=f1-f2))
    return rows


def s5_selection(x,lab,L):
    h=13
    diff=center(x[h:]-x[:-h],lab,minimum=5)
    later=center(x[h+L:]-x[:-h-L],lab,minimum=5)
    for a in range(0,len(later),h):
        other=diff[np.abs(np.arange(len(diff))-a)>=h]
        with warnings.catch_warnings():
            warnings.simplefilter('ignore',RuntimeWarning)
            scale=np.nanmedian(np.abs(other),axis=0)/.6745
        good=(np.isfinite(other).sum(axis=0)>=8)&(scale>1e-8)
        yield a,diff[a],later[a],np.where(good,diff[a]/np.where(good,scale,1.),np.nan)


def anchor_records(x,n,pres,p):
    k=x.shape[1]
    L=13 if p=='IG' else 52
    r=np.arange(1,k+1)
    ok=(pres>=.5)&(r<k)  # reproduce fork B exact K boundary (right side)
    lab=np.searchsorted(k/2.**np.arange(6,-1,-1),r[ok],side='right')
    x,n=x[:,ok],n[:,ok]
    orig=[]
    rec=[]
    for a,d,ret,z in s5_selection(x,lab,L):
        b=a+13
        t=b+L
        sel=(np.abs(z)>3)&np.isfinite(ret)
        orig.append(pd.DataFrame(dict(a=a,id=np.flatnonzero(sel),x=d[sel],ret=ret[sel])))
        if a<4:
            continue
        for spec,start,fw in [('main',a-4,1),('gap4',a-8,1),('avgF',a-4,4)]:
            aa,bb=x[a],x[b]
            pp=window(x,start,4,3)
            ff=window(x,t+1-fw,fw,3 if fw>1 else 1)
            good=np.isfinite(aa+bb+pp+ff+d+ret)
            take=good&sel
            prior=window(n,start,4,3)
            future=window(n,t+1-fw,fw,3 if fw>1 else 1)
            # All additive comparisons use this same date x band centering population.
            base,rem,baseN,remN=center(np.stack([pp-aa,ff-pp,prior-n[a],future-prior]),lab,good,5)
            take &= np.isfinite(base+rem)
            # Low endpoint's departure from the surrounding four weeks (excl. itself).
            def local(i):
                v=x[i+np.array([-2,-1,1,2])]
                return np.where(np.isfinite(v).sum(axis=0)>=3,mean(v)-x[i],np.nan)
            low=np.where(d>0,aa,bb)
            high=np.where(d>0,bb,aa)
            va,vb=local(a),local(b)
            rec.append(pd.DataFrame(dict(spec=spec,a=a,id=np.flatnonzero(take),x=d[take],
                ret=(base+rem)[take],base=base[take],net=rem[take],baseN=baseN[take],
                netN=remN[take],baseE=(base-baseN)[take],netE=(rem-remN)[take],
                low=low[take],high=high[take],lowdip=np.where(d>0,va,vb)[take],
                highpeak=np.where(d>0,-vb,-va)[take])))
    return pd.concat(orig,ignore_index=True),pd.concat(rec,ignore_index=True)


def slope_summary(frame,keys,seed=SEED,boot=B):
    # Sums over each identity, then pairs bootstrap. Tails and centering held fixed.
    ids,g=np.unique(frame.id,return_inverse=True)
    d=frame.x.to_numpy()
    z=frame[keys].to_numpy()
    assert np.isfinite(z).all()
    pieces=[]
    out={}
    for name,sel in [('up',d>0),('down',d<0)]:
        agg=np.zeros((len(ids),len(keys)+1))
        np.add.at(agg,g[sel],np.column_stack((d[sel]**2,z[sel]*d[sel,None])))
        pieces.append(agg)
        w=d[sel]**2
        out.update({name+'_n':int(sel.sum()),name+'_ids':int(np.sum(agg[:,0]>0)),
                    name+'_weight':w.sum(),name+'_max_id_frac':agg[:,0].max()/w.sum()})
    arr=np.column_stack(pieces)
    rng=np.random.default_rng(seed)
    draws=[arr.sum(axis=0,keepdims=True)]
    for i in range(0,boot,50):
        draws.append(arr[rng.integers(len(ids),size=(min(50,boot-i),len(ids)))].sum(axis=1))
    up,dn=np.split(np.vstack(draws),2,axis=1)
    up=up[:,1:]/up[:,0:1]
    dn=dn[:,1:]/dn[:,0:1]
    for tag,vals in [('rise',up),('fall',dn),('gap',up-dn)]:
        for j,key in enumerate(keys):
            name=key+'_'+tag
            out[name]=vals[0,j]
            if boot:
                out[name+'_lo'],out[name+'_hi']=np.quantile(vals[1:,j],[.05,.95])
    if 'base' in keys:
        gap=up-dn
        half=gap[:,keys.index('base')]-.5*gap[:,keys.index('ret')]
        out['half_contrast']=half[0]
        if boot:
            out['half_lo'],out['half_hi']=np.quantile(half[1:],[.05,.95])
    return out


def analyze_cache():
    outputs={'annual':[], 'anchor':[], 'diagnostics':[], 'factorial':[], 'factorial_origin':[]}
    hashes={}
    for p in LABELS:
        x,n,pres,hashes[p]=levels(p)
        rows=figure4(x,pres,p)
        outputs['annual']+=rows
        orig,rec=anchor_records(x,n,pres,p)
        full=slope_summary(orig,['ret'])
        print(p,'D',np.mean([r['D'] for r in rows]),'S5',full['ret_rise'],full['ret_fall'])
        outputs['anchor'].append(dict(panel=p,spec='S5',**full))
        for spec,frm in rec.groupby('spec'):
            out=slope_summary(frm,['ret','base','net','baseN','netN','baseE','netE'])
            assert abs(out['base_gap']+out['net_gap']-out['ret_gap'])<1e-10
            outputs['anchor'].append(dict(panel=p,spec=spec,**out))
            if spec!='main':
                continue
            for side,sub in frm.groupby(frm.x>0):
                q=sub.x**2
                for tag,mask in [('all',np.ones(len(sub),bool)),('nonzero',sub.low>0),
                                 ('positive10',sub.low>=np.log1p(10))]:
                    c=sub.loc[mask]
                    w=c.x**2
                    v=c.lowdip.notna()&c.highpeak.notna()
                    outputs['diagnostics'].append(dict(panel=p,rise=side,subset=tag,n=len(c),
                        weight=w.sum()/q.sum(),local_weight=w[v].sum()/w.sum(),
                        local_low=(c.x[v].abs()*c.lowdip[v]).sum()/w[v].sum(),
                        local_high=(c.x[v].abs()*c.highpeak[v]).sum()/w[v].sum(),
                        retention=(c.x*c.ret).sum()/w.sum(),net=(c.x*c.net).sum()/w.sum()))
        if p in ['RC','RS']:
            grid=factorial(x,p)
            outputs['factorial_origin']+=grid
            outputs['factorial']+=pd.DataFrame(grid).groupby(
                ['panel','w','h','tails','weight'],as_index=False).mean().to_dict('records')
    for name,records in outputs.items():
        pd.DataFrame(records).to_csv(HERE/(name+'.csv'),index=False,float_format='%.9g')
    (HERE/'cache_sha256.json').write_text(json.dumps(hashes,indent=2)+'\n')

def factorial(x,p):
    """Fixed six start dates. Partial crossing of Fork B and manuscript designs."""
    k=x.shape[1]
    lab=np.searchsorted([k//16,k//4],np.arange(1,k+1))
    rows=[]
    for w,h in product([1,13],[13,52]):
        levels=x if w==1 else np.array([window(x,i,w,12) for i in range(len(x)-w+1)])
        diffs=center(levels[h:]-levels[:-h],lab,minimum=5)
        for a in range(0,66,13):
            b=a+h
            c=b+w+13
            ok=np.isfinite(levels[a]+levels[b]+levels[b+52]+levels[c]+levels[c+52])
            change=levels[b]-levels[a]
            d,r,y=center(np.stack([change,levels[b+52]-levels[a],levels[c+52]-levels[c]]),lab,ok,31)
            other=diffs[np.abs(np.arange(len(diffs))-a)>=h]
            with warnings.catch_warnings():
                warnings.simplefilter('ignore',RuntimeWarning)
                scale=np.nanmedian(np.abs(other),axis=0)/.6745
            z=d/np.where((np.isfinite(other).sum(axis=0)>=8)&(scale>1e-8),scale,np.nan)
            dec=np.nanquantile(d,[.1,.9])
            for tails,(lo,hi) in [('decile',(d<=dec[0],d>=dec[1])),('z3',(z< -3,z>3))]:
                for wt in ['equal','squared']:
                    def ratio(sel,v):
                        if sel.sum()<15:
                            return np.nan
                        ww=d[sel] if wt=='squared' else np.ones(sel.sum())
                        return np.sum(ww*v[sel])/np.sum(ww*d[sel])
                    rf,rr,cf,cr=[ratio(i,j) for j in (r,y) for i in (lo,hi)]
                    rows.append(dict(panel=p,w=w,h=h,origin=a,tails=tails,weight=wt,
                                     nf=lo.sum(),nr=hi.sum(),rf=rf,rr=rr,cf=cf,cr=cr,
                                     retention_D=rf-rr,continuation_D=cf-cr))
    return rows


def plant(seed):
    rng=np.random.default_rng(seed)
    t,k=212,2400
    noise=rng.normal(0,.12,size=(t,k))
    shock=1.8*(rng.random((t,k))<.03)
    walk=rng.normal(0,.04,size=(t,k)).cumsum(axis=0)
    perm=(1.8*rng.choice([-1.,1.],size=(t,k))*(rng.random((t,k))<.006)).cumsum(axis=0)
    # A minority has a sustained negative growth rate for the whole observation period.
    slope=-.035*(rng.random(k)<.12)
    base=8+noise+walk
    out=[]
    for label,xx in [('dip',base-shock),('peak',base+shock),('permanent',base+perm),
                     ('dip_trend',base-shock+np.arange(t)[:,None]*slope)]:
        pres=np.ones(k)
        orig,rec=anchor_records(xx,xx,pres,'RS')
        res=slope_summary(rec.loc[rec.spec=='main'],['ret','base','net'],boot=0)
        d=np.mean([r['D'] for r in figure4(xx,pres,'RS')])
        out.append(dict(seed=seed,plant=label,D=d,**res))
    return out


if __name__=='__main__':
    analyze_cache()
    data=[]
    for s in range(1000,1040):
        data+=plant(s)
    tab=pd.DataFrame(data)
    tab.to_csv(HERE/'plants.csv',index=False,float_format='%.9g')
    print(tab.groupby('plant')[['D','ret_rise','ret_fall','ret_gap','net_gap']].quantile([.05,.5,.95]))
