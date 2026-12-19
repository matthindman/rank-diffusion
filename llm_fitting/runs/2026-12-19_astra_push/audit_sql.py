"""Independent census-to-result audit. Only aggregates leave memory."""
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd

ROOT=Path(__file__).resolve().parents[3]
HERE=Path(__file__).resolve().parent
PANELS={'RC':('reddit_comments_2018-12_2022-12_weekly_REGISTERED.parquet','comment_count',12500),
        'RS':('reddit_weekly_long.parquet','submission_count',5000)}
ORIG=[13,26,39,52,65]


def read_census(con,p):
    file,count,k=PANELS[p]
    f=ROOT/'data'/'ssd'/'derived'/file
    con.execute(f"""CREATE TEMP VIEW {p} AS SELECT endpoint_id AS id, metric_value AS points,
                   {count} AS items, date_diff('week', DATE '2018-12-03', date::date) AS t
                   FROM read_parquet('{f}')
                   WHERE date>=DATE '2018-12-03' AND date<DATE '2022-12-26' AND metric_value>=0""")
    # Reverse rank is exactly the advantage over an absence. Ascending metric, descending key.
    con.execute(f"""CREATE TEMP TABLE history AS SELECT t,id,points,
            row_number() OVER(PARTITION BY t ORDER BY points ASC,id DESC) AS credit
            FROM {p} WHERE t<65""")
    for a in ORIG:
        con.execute(f"""CREATE TEMP TABLE {p}{a} AS
            WITH pool AS (SELECT id FROM history WHERE t<{a}
                    GROUP BY id ORDER BY sum(credit) DESC,id LIMIT {4*k}),
            rerank AS (SELECT id, row_number() OVER(PARTITION BY t ORDER BY points ASC,id DESC) AS within_credit
                    FROM history SEMI JOIN pool USING(id) WHERE t<{a}),
            members AS (SELECT id, row_number() OVER (ORDER BY sum(within_credit) DESC,id) AS pr
                    FROM rerank GROUP BY id)
            SELECT * FROM members WHERE pr<={k}""")
    con.execute('DROP TABLE history')
    print(p,'ranked by SQL',flush=True)


def collect(con):
    for p in PANELS:
        read_census(con,p)
    sql=' UNION ALL '.join(f"SELECT {a} AS a,id,c.pr AS rc_rank,s.pr AS rs_rank FROM RC{a} c JOIN RS{a} s USING(id)" for a in ORIG)
    con.execute('CREATE TEMP TABLE matched AS '+sql)
    cohorts=con.sql('SELECT * FROM matched').df()
    for p in PANELS:
        con.execute(f"""CREATE TEMP TABLE obs{p} AS SELECT * FROM {p}
                                    SEMI JOIN (SELECT DISTINCT id FROM matched) USING(id)""")
    out=[]
    for a in ORIG:
        tab=cohorts[cohorts.a==a].set_index('id')
        before=len(tab)
        need=[]
        for p in PANELS:
            aggregates=[]
            for i,t in enumerate([a,a+52,a+78,a+130]):
                where=f'FILTER(WHERE t>={t} AND t<{t+13})'
                aggregates.append(f'count(*) {where} AS {p}n{i}')
                for j,name in enumerate(['points','items']):
                    f='avg' if i<2 else 'sum'
                    den='' if i<2 else '/13.'
                    aggregates.append(f'coalesce({f}(ln(1.+{name})) {where}{den},0.) AS {p}{j}L{i}')
                    aggregates.append(f'coalesce(sum({name}) {where},0.) AS {p}{j}T{i}')
            df=con.sql('SELECT id,'+','.join(aggregates)+f' FROM obs{p} GROUP BY id').df().set_index('id')
            tab=tab.join(df)
            need.extend([p+'n0',p+'n1'])
        tab=tab.loc[tab[need].min(axis=1)>=12].copy()
        print('window',a,before,'->',len(tab))
        for p,q in [('RC','RS'),('RS','RC')]:
            pr=tab[p.lower()+'_rank']
            k=PANELS[p][2]
            g=pd.cut(pr,[0,k//16,k//4,k])
            def within(v):
                return v-v.groupby(g,observed=True).transform('mean')
            for j in [0,1]:
                x=within(tab[f'{p}{j}L1']-tab[f'{p}{j}L0'])
                y=within(tab[f'{q}{j}L3']-tab[f'{q}{j}L2'])
                z=within(tab[f'{p}{j}L3']-tab[f'{p}{j}L2'])
                lo=x<=x.quantile(.1)
                hi=x>=x.quantile(.9)
                mid=x.between(x.quantile(.4),x.quantile(.6))
                def asym(v):
                    return v[lo].sum()/x[lo].sum()-v[hi].sum()/x[hi].sum()
                record=dict(a=a,source=p,j=j,n=len(x),own_D=asym(z),other_D=asym(y))
                u,v=tab[f'{q}{j}T2'],tab[f'{q}{j}T3']
                for name,mask in [('fall',lo),('mid',mid),('rise',hi)]:
                    record[name+'_n']=mask.sum()
                    record[name+'_no_base']=(u[mask]==0).sum()
                    record[name+'_half']=((2*v[mask]<=u[mask])&(u[mask]>0)).mean()
                    record[name+'_twice']=((v[mask]>=2*u[mask])&(u[mask]>0)).mean()
                    record[name+'_half1']=(2*(v[mask]+1)<=u[mask]+1).mean()
                    record[name+'_twice1']=(v[mask]+1>=2*(u[mask]+1)).mean()
                out.append(record)
    return pd.DataFrame(out)


def main():
    print('DuckDB',duckdb.__version__)
    con=duckdb.connect(config={'threads':2,'memory_limit':'6GB','preserve_insertion_order':False,
                               'temp_directory':str(HERE/'.scratch/duckdb')})
    df=collect(con)
    con.close()
    expected=pd.read_csv(HERE/'paired_origins.csv').query("spec in ['primary','counts']").copy()
    expected['j']=(expected.spec=='counts').astype(int)
    # The 'counts' row changes only the trigger. Compare N -> N to the N outcomes.
    counts=expected['j']==1
    expected.loc[counts,['self_D','other_D']]=expected.loc[counts,['selfN_D','otherN_D']].to_numpy()
    merged=df.merge(expected,on=['source','a','j'],validate='one_to_one')
    assert len(merged)==20
    np.testing.assert_equal(merged.n_x.to_numpy(),merged.n_y.to_numpy())
    for x,y in [('own_D','self_D'),('other_D_x','other_D_y')]:
        err=(merged[x]-merged[y]).abs().max()
        print(x,'max difference',err)
        assert err<1e-7
    ref=pd.read_csv(HERE/'risk_origins.csv').query("version=='total'")
    for code,group in [('fall','fall'),('rise','rise'),('mid','middle')]:
        t=df.merge(ref[ref.group==group],on=['source','j','a'],validate='one_to_one')
        for suffix,col in [('half1','halve'),('twice1','double')]:
            err=(t[code+'_'+suffix]-t[col]).abs().max()
            print(group,col,'max difference',err)
            assert len(t)==20 and err<1e-7
    df.to_csv(HERE/'audit_sql.csv',index=False,float_format='%.10g')
    print('Independent reproduction passed across all 20 cells')



def audit_equal():
    """Independent census-to-ordinal check, using SQL ranking and order-statistic cutoffs."""
    con=duckdb.connect(config={'threads':2,'memory_limit':'6GB','preserve_insertion_order':False,
                               'temp_directory':str(HERE/'.scratch/duckdb')})
    expected=pd.read_csv(HERE/'equal_dates.csv')
    checked=0
    files=dict(FB='fb_weekly_rebuilt.parquet',**{k:t[0] for k,t in PANELS.items()})
    for p,file in files.items():
        src=ROOT/'data'/'ssd'/'derived'/file
        # Fall back to no imputations. Only identities present on all matched dates are ranked.
        con.execute(f"""CREATE TEMP TABLE pool AS
            SELECT date AS t, endpoint_id AS id, metric_value AS val,
            row_number() OVER (PARTITION BY date ORDER BY metric_value,endpoint_id DESC) AS points
            FROM read_parquet('{src}')
            WHERE date BETWEEN DATE '2020-11-02' AND DATE '2022-06-27'
              AND date<>DATE '2021-10-18' AND metric_value>=0""")
        r=con.sql("""WITH buffer AS (
                SELECT id FROM pool GROUP BY id ORDER BY sum(points) DESC,id LIMIT 14000),
            sub AS (SELECT *, row_number() OVER(PARTITION BY t ORDER BY val,id DESC) AS pts
                    FROM pool SEMI JOIN buffer USING(id)),
            inner_ranks AS (SELECT id, count(*) AS n,
                       row_number() OVER (ORDER BY sum(pts) DESC,id) AS pr
                       FROM sub GROUP BY id),
            used AS (SELECT * FROM inner_ranks WHERE pr<=3500 AND n=86
                     ORDER BY pr LIMIT 3111)
            SELECT t,pr,row_number() OVER(PARTITION BY t ORDER BY val DESC,id) AS pos
                   FROM sub JOIN used USING(id)""").df()
        con.execute('DROP TABLE pool')
        z=r.pivot(index='t',columns='pr',values='pos').to_numpy()
        assert z.shape==(86,3111)
        np.testing.assert_equal(np.sort(z,axis=1),np.tile(np.arange(1,3112),(86,1)))
        k=z.shape[1]
        def tail(v,q):
            h=q*len(v)
            cut=np.partition(v,int(np.ceil(h)-1))[int(np.ceil(h)-1)]
            return (v<cut).astype(float)+(v==cut)*((h-(v<cut).sum())/(v==cut).sum())
        offsets=sorted(set(range(0,23,4))|{22-a for a in range(0,23,4)})
        def delta(start):
            return z[start:start+4].sum(0)-z[start+26:start+30].sum(0)
        for a in offsets:
            for q in (.05,.1,.2):
                x,y=delta(a),delta(a+34)
                parts=np.split(np.column_stack([x,y]),[k//16,k//4])
                values=[sum(np.dot(tail(sign*v[:,0],q),tail(sign*v[:,1],q))
                            for v in parts)/(q*k) for sign in [1,-1]]
                row=expected.query("arm=='attention' & panel==@p & start==@a & q==@q").iloc[0]
                np.testing.assert_allclose(values,[row.LL,row.WW],atol=1.e-8,rtol=0.)
                checked+=1
        print(p,'all equal-size rank tails agree')
    assert checked==108
    print('108 census-to-ordinal comparisons passed')
    con.close()

if __name__=='__main__':
    main()
    audit_equal()
