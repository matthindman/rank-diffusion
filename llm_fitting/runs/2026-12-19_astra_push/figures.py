"""Build report figures from the aggregate tables only."""
import os
from pathlib import Path
HERE=Path(__file__).resolve().parent
os.environ['MPLCONFIGDIR']=str(HERE/'.scratch/mpl')
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.patches as patches
from matplotlib.lines import Line2D
import pandas as pd
import numpy as np

INK='#172D3E'
SUB='#4D6173'
LINE='#D8E0E6'
BLUE='#006E91'
RED='#AD4128'
TEAL='#007B6B'
PURPLE='#7153A3'
plt.rcParams.update({'font.family':'DejaVu Sans','font.size':11,'text.color':INK,
                      'axes.labelcolor':INK,'xtick.color':SUB,'ytick.color':SUB,
                      'axes.spines.top':False,'axes.spines.right':False,
                      'axes.spines.left':False,'axes.spines.bottom':False,
                      'xtick.major.size':0,'ytick.major.size':0,'svg.fonttype':'none',
                      'svg.hashsalt':'astra'})
def canvas(tag,title,subtitle):
    fig=plt.figure(figsize=(12,7.35))
    text(fig,.048,.949,tag,10,TEAL,'bold')
    text(fig,.048,.886,title,21,INK,'bold')
    text(fig,.048,.831,subtitle,12,SUB)
    rule(fig,.79)
    return fig

def text(fig,x,y,s,sz=11,col=INK,w='normal',ha='left'):
    return fig.text(x,y,s,fontsize=sz,color=col,fontweight=w,va='center',ha=ha)

def rule(fig,y):
    fig.add_artist(Line2D([.048,.952],[y,y],transform=fig.transFigure,color=LINE,lw=1))

def save(fig,name):
    fig.savefig(HERE/(name+'.png'),dpi=160,facecolor='white')
    fig.savefig(HERE/(name+'.svg'),metadata={'Date':None},facecolor='white')
    path=HERE/(name+'.svg')
    path.write_text('\n'.join(line.rstrip() for line in path.read_text().splitlines())+'\n')
    plt.close(fig)

def paired():
    fig=canvas('01   /   REDDIT     •     2018–22     /     DEVELOPMENT',
        'A fall in one activity precedes losses in the other',
        'After comparable gains and losses, how often does the other activity halve over a later year?')
    ax=fig.add_axes([.05,.604,.9,.17])
    ax.set(xlim=(-1,144),ylim=(0,1))
    ax.axis('off')
    ax.plot([0,143],[.485,.485],color=LINE,lw=2,zorder=0)
    for a,b,clr,label in [(0,52,INK,'Measure the initial change'),(78,130,TEAL,'Measure the other activity')]:
        for t in (a,b):
            ax.add_patch(patches.Rectangle((t,.38),13,.21,color=clr))
            ax.text(t+6.5,.245,f'Weeks {t}–{t+12}',fontsize=10,ha='center',color=SUB,va='top')
        ax.text((a+b+13)/2,.78,label,ha='center',color=clr,weight='bold',va='center')
        ax.annotate('',(b-1,.485),(a+14,.485),arrowprops=dict(arrowstyle='->',lw=1.5,color=clr))
    ax.text(71.5,.775,'13-week gap',color=SUB,fontsize=10,ha='center',va='center')
    rule(fig,.596)
    df=pd.read_csv(HERE/'match.csv').query("mode=='balance' & spec=='primary' & a=='all'").set_index(['source','j'])
    bands=pd.read_csv(HERE/'rebalance.csv').query("band=='cluster'").set_index(['source','j'])
    text(fig,.05,.548,'Initial → later measure',11,INK,'bold')
    text(fig,.326,.548,'●  After a rise',11,BLUE,'bold')
    text(fig,.503,.548,'●  After a fall',11,RED,'bold')
    text(fig,.819,.548,'Gap in points  [90%]',11,INK,'bold','center')
    ax=fig.add_axes([.296,.20,.400,.31])
    ax.set(xlim=(0,50),ylim=(-.5,3.5),yticks=[],xticks=np.arange(0,51,10),
           xticklabels=[f'{n}%' for n in range(0,51,10)])
    ax.tick_params(labelsize=10)
    ax.grid(axis='x',color=LINE,linewidth=.8)
    for t,(p,j,name) in enumerate([('RC',0,'Comment karma → post karma'),('RS',0,'Post karma → comment karma'),
                                   ('RC',1,'Comments → posts'),('RS',1,'Posts → comments')]):
        d=df.loc[p,j]
        y=3-t
        v=.20+(y+.5)*.31/4
        text(fig,.05,v,name,10.5)
        a,b=100*d.rise_halve,100*d.fall_halve
        ax.plot([a,b],[y,y],lw=2.2,color='#9FAFBB',zorder=2)
        for rate,sign,color,ha in [(a,-1,BLUE,'right'),(b,1,RED,'left')]:
            ax.scatter([rate],[y],color=color,s=68,zorder=3)
            ax.text(rate+sign*1.4,y,f'{rate:.1f}%',ha=ha,color=color,weight='bold',va='center')
        text(fig,.776,v,f'{100*d.halvingGap:+.1f}',12,INK,'bold','right')
        text(fig,.795,v,f'[{100*bands.loc[p,j].gap_lo:.1f}, {100*bands.loc[p,j].gap_hi:.1f}]',11,SUB)
    rule(fig,.139)
    text(fig,.05,.104,'Five overlapping starts. Groups balanced on change size and prior activity, rank and volatility. Each block lasts 13 weeks.',10,SUB)
    text(fig,.05,.066,'Halving uses recorded totals from a positive base. Bands refit the matches in 500 resamples of 50 groups that move together.',10,SUB)
    save(fig,'other_activity')


def model():
    fig=canvas('02   /   TWO DIAGNOSTICS     •     DEVELOPMENT',
               'Who stays in the sample changes what looks lasting',
               'Retention measures how much of the first move remains. Continuation measures what happens in a later period.')
    text(fig,.05,.738,'A    Retention on the same Reddit events',13,INK,'bold')
    text(fig,.535,.738,'B    Later halving risk in data and models',13,INK,'bold')
    text(fig,.05,.69,'Rise minus fall retention slope, 52 weeks later',10.5,SUB)
    text(fig,.535,.69,'Prior losers minus winners, in percentage points',10.5,SUB)
    df=pd.read_csv(HERE/'filter_only.csv').query("a=='all'").set_index(['panel','group'])
    ax=fig.add_axes([.186,.258,.293,.386])
    ax.set(xlim=(-.66,1.08),ylim=(-.49,2.49),yticks=[],xticks=[-.5,0,.5,1.])
    ax.grid(axis='x',color=LINE)
    ax.axvline(0,color=SUB,linewidth=1)
    for i,(group,label) in enumerate([('all','Prior cohort'),('kept','Kept in full era'),('excluded','Left out')]):
        text(fig,.05,.258+(2.49-i)*.386/2.98,label,10.5)
        for j,(p,col,name) in enumerate([('RC',TEAL,'Comments'),('RS',PURPLE,'Posts')]):
            row=df.loc[p,group]
            y=2-i+(.134 if j==0 else -.134)
            ax.plot([row.gap_id_lo,row.gap_id_hi],[y,y],lw=2.5,color=col)
            ax.scatter([row.gap],[y],color=col,s=52,zorder=3,label=name if not i else None,marker=['o','s'][j])
    ax.legend(loc='upper center',bbox_to_anchor=(.38,-.095),frameon=False,ncol=2,fontsize=10,columnspacing=1)
    df=pd.read_csv(HERE/'world_summary.csv').query("metric=='halvingGap'").set_index(['panel','world'])
    ax=fig.add_axes([.636,.258,.302,.386])
    ax.set(xlim=(-18,14),ylim=(-.49,2.49),yticks=[],xticks=[-15,-10,-5,0,5,10])
    ax.grid(axis='x',color=LINE)
    ax.axvline(0,color=SUB,linewidth=1)
    for i,(p,nm) in enumerate([('RC','Comments'),('RS','Posts'),('FB','Facebook')]):
        text(fig,.535,.258+(2.49-i)*.386/2.98,nm,10.5)
        for j,(nm,color) in enumerate([('Data',INK),('P4',RED),('S3',BLUE)]):
            row=df.loc[p,nm if j else 'P4']
            v,a,b=100*row[['median','q05','q95'] if j else ['observed','lo','hi']].values
            y=2-i+(.22-j*.22)
            ax.plot([a,b],[y,y],color=color,lw=2.3)
            ax.scatter([v],[y],s=50,marker=['o','D','s'][j],color=color,zorder=3,label=nm if i==0 else None)
    ax.legend(loc='upper center',bbox_to_anchor=(.38,-.095),frameon=False,ncol=3,fontsize=10,columnspacing=.9)
    rule(fig,.14)
    text(fig,.05,.104,'A   The prior cohort splits into two groups by full-era membership. Events and weights stay fixed. Absence means zero recorded.',10,SUB)
    text(fig,.05,.063,'B   Single-stream changes relative to permanent tier. Intervals show the central 90% of entity resamples or 20 simulated paths.',10,SUB)
    save(fig,'two_tests')


def arrow():
    fig=canvas('03   /   TIME REVERSAL     •     DEVELOPMENT',
               'On Reddit, large rank losses repeat more often',
               'Within each permanent rank tier, take the top and bottom tenth of each move. How often do the same entities recur?')
    text(fig,.05,.735,'A    Chance of repeating a move',13,INK,'bold')
    text(fig,.536,.735,'B    Repeat losses minus repeat gains',13,INK,'bold')
    text(fig,.05,.690,'Same direction in both periods',10.5,SUB)
    text(fig,.536,.690,'Difference in percentage points, with 90% bands',10.5,SUB)
    d=pd.read_csv(HERE/'arrow.csv').query('q==.1').set_index(['panel','arm'])
    eq=pd.read_csv(HERE/'equal_clock.csv').query("q==.1 & arm=='attention'").set_index('panel')
    ax=fig.add_axes([.194,.258,.282,.386])
    ax.set(xlim=(0,24),ylim=(-.49,2.49),yticks=[],xticks=[0,5,10,15,20],
           xticklabels=['0%','5%','10%','15%','20%'])
    ax.grid(axis='x',color=LINE)
    ax.axvline(10,color=SUB,ls='--',lw=1)
    bx=fig.add_axes([.555,.258,.38,.386])
    bx.set(xlim=(-5,9),ylim=(-.49,2.49),yticks=[],xticks=[-4,-2,0,2,4,6,8])
    bx.grid(axis='x',color=LINE)
    bx.axvline(0,color=SUB,lw=1.1)
    for i,(p,name,span) in enumerate([('RC','Reddit comments','52 weeks'),('RS','Reddit posts','52 weeks'),('FB','Facebook pages','26 weeks')]):
        hy=.258+(2.49-i)*.386/2.98
        text(fig,.05,hy+.017,name,11,INK,'bold')
        text(fig,.05,hy-.019,span,10,SUB)
        for j,(key,label,col) in enumerate([('LL','Losses',RED),('WW','Gains',BLUE)]):
            v=100*d.loc[(p,'ordinal'),key]
            y=2-i+.135-j*.27
            ax.barh(y,v,height=.19,color=col,label=label if not i else None,zorder=2)
            ax.text(v+.38,y,f'{v:.1f}%',va='center',color=col,fontsize=10,weight='bold')
        for j,(key,label,col,style) in enumerate([('ordinal','Original',INK,'o'),('fixed','Fixed roster',TEAL,'s'),('shared','Shared dates & size',PURPLE,'D')]):
            row=eq.loc[p] if j==2 else d.loc[p,key]
            left,right=('cluster_lo','cluster_hi') if j==2 else ('A_cluster_lo','A_cluster_hi')
            v,a,b=100*row[['A',left,right]].values
            y=2-i+.22-j*.22
            assert -5<=a<=b<=9
            bx.plot([a,b],[y,y],lw=2.3,color=col)
            bx.scatter([v],[y],s=48,marker=style,color=col,label=label if not i else None,zorder=3)
    ax.legend(loc='upper center',bbox_to_anchor=(.38,-.095),frameon=False,ncol=2,fontsize=10,columnspacing=1)
    bx.legend(loc='upper center',bbox_to_anchor=(.49,-.095),frameon=False,ncol=3,fontsize=9.3,columnspacing=.65,handletextpad=.25)
    rule(fig,.143)
    text(fig,.05,.105,'A   The dashed line marks 10% under independent orderings. Reversing the same observation windows swaps the two bars.',10,SUB)
    text(fig,.05,.066,f'B   Fixed rosters occupy the same set of ranks each week. The last test compares {int(eq.n.iloc[0]):,} per panel on 86 dates, over 26 weeks.',10,SUB)
    save(fig,'rank_direction')

if __name__=='__main__':
    paired()
    model()
    arrow()
