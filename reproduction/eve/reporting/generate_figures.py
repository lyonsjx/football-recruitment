#!/usr/bin/env python3
"""Generate report and presentation figures from completed, verified Spark runs."""
import argparse, hashlib, html, itertools, json, math
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager, colors, patches, ticker

ROOT = Path(__file__).resolve().parents[1]
p = argparse.ArgumentParser(); p.add_argument('--reference-run', default='report_reference')
p.add_argument('--primary-run', default='report_training')
p.add_argument('--training-run', default='report_training'); p.add_argument('--output', required=True, type=Path)
p.add_argument('--font', type=Path); a = p.parse_args()
OUT = a.output.resolve(); FIG = OUT / 'figures'; FIG.mkdir(parents=True, exist_ok=True)
if a.font:
    for font in a.font.parent.glob('Carlito-*.ttf'):
        font_manager.fontManager.addfont(font)
    font_manager.fontManager.addfont(a.font)
    family = font_manager.FontProperties(fname=a.font).get_name()
else:
    family = 'DejaVu Sans'
plt.style.use('seaborn-v0_8-whitegrid')
plt.rcParams.update({'font.family':family, 'font.size':12, 'axes.labelsize':12,
    'axes.titlesize':12, 'xtick.labelsize':10, 'ytick.labelsize':10,
    'axes.spines.top':False,'axes.spines.right':False,'figure.dpi':120,
    'savefig.dpi':240,'pdf.fonttype':42,'svg.fonttype':'none','axes.titlepad':10,
    'grid.alpha':.3,'axes.axisbelow':True})
C = {'DEF':'#2166AC','MID':'#16877A','FWD':'#D49424'}
BLUE, TEAL, ORANGE, RED, GRAY = '#2166AC','#16877A','#D49424','#B64D48','#84909C'
paths = {}; figures = []

def read(name, mode='primary'):
    run_id = {'primary': a.primary_run, 'reference': a.reference_run, 'training': a.training_run}.get(mode)
    folder = ROOT / 'reference/tables' if mode == 'archive' else ROOT / 'runs' / run_id / 'tables'
    path = folder / name; paths[str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()
    return pd.read_csv(path)

def bools(series): return series.astype(str).str.lower().eq('true')
def label(text): return text.replace('_',' ').replace('defensive awareness','Def. awareness').title()
def save(fig, key, title, caption, sources, main=False):
    fig.suptitle(title, fontsize=15, fontweight='bold', y=1.015)
    fig.tight_layout(pad=1.0)
    for ext in ['png','pdf','svg']:
        target = FIG / f'{key}.{ext}'
        fig.savefig(target, bbox_inches='tight', facecolor='white')
        if ext == 'svg':
            target.write_text('\n'.join(line.rstrip() for line in target.read_text().splitlines()) + '\n')
    figures.append({'id':key,'title':title,'caption':caption,'sources':sources,'main_report':main,
                    'png':f'figures/{key}.png','pdf':f'figures/{key}.pdf','svg':f'figures/{key}.svg'})
    plt.close(fig)

players = read('audit_players.csv'); val = read('step4_valuation.csv'); tv = read('step4_valuation.csv','training')
reference_values = read('step4_valuation.csv', 'reference')
agep = read('step6_players.csv'); leagues = read('step2_leagues.csv'); tiers = read('step5_league_tiers.csv')
summary = read('step3_cluster_summary.csv'); profiles = read('step3_cluster_profiles.csv').set_index('archetype')
order = [f'{g}-{k}' for g in ['DEF','MID','FWD'] for k in [1,2,3]]; profiles = profiles.loc[order]
archive_k = read('step3_k_selection.csv','archive'); train_k = read('step3_k_selection.csv','training')
audit = read('report_column_audit.csv'); precise = json.loads((ROOT/'runs'/a.primary_run/'evidence/regression_full_precision.json').read_text())
raw_stats = json.loads((ROOT/'runs'/a.primary_run/'evidence/report_statistics.json').read_text())
graphstats = read('step7_graph_stats.csv').iloc[0].to_dict(); compare = read('step5_version_comparison.csv').iloc[0].to_dict()
recommend = read('step7b_recommended.csv'); main_rec = recommend[recommend.rule.str.startswith('Like-for-like')].copy()
candidates = read('step7_candidates.csv'); stars = list(main_rec.star)
short_stars = {'Achraf Hakimi Mouh':'Hakimi','Erling Braut Håland':'Haaland','Mohamed Salah Hamed Ghaly':'Salah','Rodri':'Rodri','Virgil van Dijk':'Van Dijk'}
short_names = {'Marcos Llorente':'Llorente','Alexander Sørloth':'Sørloth','Ronaldo Cabrais':'Ronaldo Cabrais',
               'Manuel Locatelli':'Locatelli','Manuel Obafemi Akanji':'Akanji'}

# Exact dataset and model comparisons, including arbitrary cluster-label alignment.
vf = set(reference_values.loc[bools(reference_values.undervalued),'player_id']); tf = set(tv.loc[bools(tv.undervalued),'player_id'])
joined = reference_values[['player_id','position_group','archetype']].merge(tv[['player_id','archetype']], on='player_id', suffixes=('_ref','_train'))
stability = []; matrices = {}
choose2 = lambda x: np.asarray(x)*(np.asarray(x)-1)/2
for group in ['DEF','MID','FWD']:
    d = joined[joined.position_group.eq(group)]; labels = [f'{group}-{i}' for i in [1,2,3]]
    tab = pd.crosstab(d.archetype_ref,d.archetype_train).reindex(index=labels,columns=labels,fill_value=0).to_numpy()
    perm = max(itertools.permutations(range(3)), key=lambda q: sum(tab[i,q[i]] for i in range(3)))
    aligned = tab[:,perm]; matrices[group] = aligned
    n = len(d); nij = choose2(tab).sum(); r = choose2(tab.sum(1)).sum(); c = choose2(tab.sum(0)).sum(); expected = r*c/choose2(n)
    ari = (nij-expected)/(.5*(r+c)-expected)
    stability.append({'position_group':group,'players':n,'changed_after_label_alignment':int(n-np.trace(aligned)),
                      'adjusted_rand_index':float(ari),'column_alignment':[labels[i] for i in perm]})
metrics = {'primary_run':a.primary_run, 'primary_mode':'fresh fitted submission', 'flags':int(bools(val.undervalued).sum()), 'reference_run':a.reference_run,'training_run':a.training_run,'raw':raw_stats,
           'cleaned':len(players),'eligible':int(val.n_peers.ge(10).sum()),'reference_flags':len(vf),'fresh_flags':len(tf),
           'flag_overlap':len(vf&tf),'reference_only':len(vf-tf),'fresh_only':len(tf-vf),
           'flag_jaccard':len(vf&tf)/len(vf|tf),'cluster_stability':stability,
           'league_comparison':compare,'graph':graphstats,'regression':precise,
           'recommendations':main_rec.to_dict('records'),
           'full_league_players':len(agep),'full_leagues':len(tiers),'partial_leagues':int(bools(leagues.partial_league).sum()),
           'young_age_le23_flagged':int((agep.age.le(23)&bools(agep.undervalued_b)).sum())}

# 01: architecture, deliberately describing the actual local execution.
fig, ax = plt.subplots(figsize=(7.2,3.0)); ax.set(xlim=(0,10),ylim=(0,4)); ax.axis('off')
boxes = [(0.1,2.1,2.0,1.15,'HDFS','Raw CSV + durable\ntables/checkpoints',BLUE),
         (2.65,2.1,2.0,1.15,'Iceberg','Typed tables, partitions,\nschemas and snapshots',TEAL),
         (5.2,2.1,2.0,1.15,'Spark SQL / MLlib','Cleaning, peers,\nclusters and regression',ORANGE),
         (7.75,2.1,2.1,1.15,'GraphFrames','Motifs, components,\nPageRank',RED)]
for x,y,w,h,title,body,color in boxes:
    ax.add_patch(patches.FancyBboxPatch((x,y),w,h,boxstyle='round,pad=.05',fc=color,ec='none',alpha=.13))
    ax.text(x+w/2,y+.83,title,ha='center',va='center',fontweight='bold',fontsize=11,color=color)
    ax.text(x+w/2,y+.34,body,ha='center',va='center',fontsize=9)
for x in [2.15,4.7,7.25]: ax.annotate('',xy=(x+.43,2.66),xytext=(x,2.66),arrowprops={'arrowstyle':'->','color':GRAY,'lw':1.8})
ax.text(5,1.28,'Spark local[2] connected to the project HDFS containers',ha='center',fontsize=11)
ax.text(5,.62,'Saved tables and models → validation → report figures',ha='center',fontsize=11)
save(fig,'01_pipeline','Four course tools in the recruitment workflow',
     'HDFS and Iceberg store the data; Spark runs the analysis; GraphFrames performs graph operations. Matplotlib renders saved results locally. This is not a multi-worker scalability benchmark.', ['evidence/course_execution.json'],True)

# 02: cleaning population and skewed values.
funnel = read('step2_cleaning_funnel.csv'); fig, axes = plt.subplots(1,2,figsize=(7.2,3.5))
labs = ['Raw','Deduplicated','With league','Outfield','Positive value']; values = funnel.rows_remaining.iloc[:5].to_numpy()
axes[0].barh(labs[::-1],values[::-1],color=[TEAL]*4+[BLUE]); axes[0].set_xlim(0,23000); axes[0].set_xlabel('Players')
for i,v in enumerate(values[::-1]): axes[0].text(v+250,i,f'{v:,}',va='center',fontsize=10)
axes[0].xaxis.set_major_formatter(ticker.FuncFormatter(lambda x,p:f'{x/1000:g}k')); axes[0].set_title('Cleaning funnel')
axes[1].hist(players.value_eur/1e6,bins=np.geomspace(players.value_eur.min()/1e6,players.value_eur.max()/1e6,32),color=BLUE,alpha=.85)
axes[1].set_xscale('log'); axes[1].axvline(1,color=RED,ls='--',label='Median €1m'); axes[1].set(xlabel='Recorded value (€m, log scale)',ylabel='Players',title='Value is strongly right-skewed'); axes[1].legend(fontsize=9)
save(fig,'02_data_and_cleaning','A documented funnel produces 16,557 analysis players',
     'The full funnel removes 33 duplicate copies, 85 players without a league, 2,090 goalkeepers, and eight remaining zero-value outfield players. No selected-field missingness removes further rows.', ['step2_cleaning_funnel.csv','audit_players.csv'],True)

# 03: raw missingness.
d = audit[audit.missing_rows.gt(0)].sort_values('pct_missing'); fig, ax = plt.subplots(figsize=(7.2,5.7))
ax.barh(d.column,d.pct_missing,color=np.where(d.pct_missing.gt(90),RED,BLUE)); ax.set(xlabel='Missing raw rows (%)',xlim=(0,105))
save(fig,'03_raw_missingness','Missingness is concentrated in optional metadata',
     'Spark counted missing values in every raw column: 157,687 cells across 19 of 74 columns. The selected analysis fields are complete after the documented filters.', ['report_column_audit.csv'])

# 04 and 05: silhouette and meaningful relative features.
fig, axes = plt.subplots(1,3,figsize=(7.2,3.0),sharey=True)
for ax,g in zip(axes,['DEF','MID','FWD']):
    d=train_k[train_k.position_group.eq(g)]
    ax.plot(d.k,d.silhouette,'-',marker='o',ms=4,color=BLUE,label='Fitted models')
    ax.axvline(3,color=GRAY,lw=1,ls=':'); ax.set(title=g,xlabel='k',xticks=[2,3,4,5,6,7,8]); ax.set_ylim(.08,.43)
axes[0].set_ylabel('Squared-Euclidean silhouette'); axes[-1].legend(fontsize=8)
save(fig,'04_silhouette','k = 3 is a constrained choice; k = 2 scores higher',
     'Scores come from the completed Spark fits. The chosen k maximizes silhouette over 3–8; k = 2 is also evaluated and scores higher, but three styles are retained for interpretation.', ['training/step3_k_selection.csv'],True)
selected=['heading_accuracy','standing_tackle','defensive_awareness','acceleration','agility','dribbling','vision','long_shots','strength','height_cm']
fig,ax=plt.subplots(figsize=(7.2,4.1)); im=ax.imshow(profiles[selected],aspect='auto',cmap='RdBu_r',vmin=-1.5,vmax=1.5)
ax.set_yticks(range(9),order); ax.set_xticks(range(len(selected)),[label(c) for c in selected],rotation=40,ha='right',fontsize=9)
fig.colorbar(im,ax=ax,shrink=.8,label='Mean standardized relative feature')
save(fig,'05_archetype_profiles','Archetypes separate relative playing styles',
     'Ten illustrative dimensions of the 31-feature representation are shown. All 29 centered skills plus height and weight enter the model. Colors compare each archetype with its own position-group baseline.', ['step3_cluster_profiles.csv'],True)
all_features=[c for c in profiles.columns if c!='position_group']; fig,ax=plt.subplots(figsize=(14,5))
im=ax.imshow(profiles[all_features],aspect='auto',cmap='RdBu_r',vmin=-1.5,vmax=1.5); ax.set_yticks(range(9),order)
ax.set_xticks(range(len(all_features)),[label(c) for c in all_features],rotation=60,ha='right',fontsize=9)
fig.colorbar(im,ax=ax,shrink=.8,label='Mean standardized feature')
save(fig,'06_full_feature_profiles','All 31 dimensions of the archetype profiles',
     'Full feature matrix. The 29 skill attributes are centered within player before all 31 dimensions are standardized within position group.', ['step3_cluster_profiles.csv'])
pos=read('step3_cluster_positions.csv').set_index('archetype').loc[order]; shares=pos.div(pos.sum(0),axis=1).fillna(0)*100
fig,ax=plt.subplots(figsize=(8.5,4)); im=ax.imshow(shares,aspect='auto',cmap='Blues',vmin=0,vmax=100)
ax.set_yticks(range(9),order); ax.set_xticks(range(len(pos.columns)),pos.columns); fig.colorbar(im,ax=ax,label='Share of listed position (%)')
save(fig,'07_position_overlap','A listed position can contain several playing styles',
     'Each column sums to 100%. CAM players, for example, are divided across all three midfield archetypes. Archetype labels do not simply duplicate listed positions.', ['step3_cluster_positions.csv'])

# 08: values and cutoff sensitivity.
sens=read('step4_threshold_sensitivity.csv'); eligible=val[val.n_peers.ge(10)]
fig,axes=plt.subplots(1,2,figsize=(7.2,3.25)); axes[0].hist(eligible.value_ratio,bins=np.arange(0,2.01,.04),color=BLUE)
axes[0].axvline(.75,color=RED,ls='--'); axes[0].set(xlabel='Value / peer median',ylabel='Eligible players',xlim=(.3,1.7),title='Peer-relative values')
axes[1].plot(sens.cutoff,sens.flagged,'o-',color=TEAL); axes[1].scatter([.75],[metrics['flags']],color=RED,zorder=5)
for _,r in sens.iterrows(): axes[1].annotate(f'{int(r.flagged):,}',(r.cutoff,r.flagged),xytext=(0,7),textcoords='offset points',ha='center',fontsize=10)
axes[1].set(xlabel='Strict ratio cutoff',ylabel='Flagged players',ylim=(0,1450),title='Threshold sensitivity')
save(fig,'08_valuation_and_threshold',f'The 0.75 rule flags {metrics["flags"]:,} of {metrics["eligible"]:,} eligible players',
     'Peers share an archetype and lie within ±2 overall-rating points and ±2 years, excluding self; at least ten peers are required. Thresholds use unrounded ratios. The histogram display is restricted to 0.3–1.7.', ['step4_valuation.csv','step4_threshold_sensitivity.csv'],True)
bl=read('step4_by_league.csv'); metrics['league_rating_value_ratio_correlation']=float(bl.league_avg_overall.corr(bl.median_value_ratio))
fig,ax=plt.subplots(figsize=(7.2,3.6)); partial=bools(bl.partial_league)
ax.scatter(bl.loc[~partial,'league_avg_overall'],bl.loc[~partial,'median_value_ratio'],s=45,color=BLUE,label='Full leagues')
ax.scatter(bl.loc[partial,'league_avg_overall'],bl.loc[partial,'median_value_ratio'],s=60,color=RED,marker='x',label='Partial leagues')
ax.axhline(1,color=GRAY,ls=':'); ax.set(xlabel='League average overall rating',ylabel='Median value / peer median')
for name in ['Premier League (England)','La Liga','Premier Division','Indian Super League']:
    d=bl[bl.league.eq(name)]
    if len(d): ax.annotate(name,(d.iloc[0].league_avg_overall,d.iloc[0].median_value_ratio),xytext=(5,5),textcoords='offset points',fontsize=8)
ax.legend(fontsize=9); ax.text(.02,.96,f'Pearson r = {metrics["league_rating_value_ratio_correlation"]:.3f}; 41 leagues',transform=ax.transAxes,va='top',fontsize=10)
save(fig,'09_league_confounding','A global peer comparison retains a strong league association',
     'League summaries are restricted to leagues with at least 100 eligible players. The correlation is descriptive and does not establish a causal league effect.', ['step4_by_league.csv'])
bt=read('step5_by_tier.csv'); fig,axes=plt.subplots(1,2,figsize=(7.2,3.2)); x=np.arange(4)
axes[0].bar(x-.18,bt.pct_under_a,.36,label='Any-league peers',color=BLUE); axes[0].bar(x+.18,bt.pct_under_b,.36,label='Same-tier peers',color=TEAL)
axes[0].set(xticks=x,xticklabels=['1','2','3','4'],xlabel='League strength tier (1 = strongest)',ylabel='Flagged in common cohort (%)'); axes[0].legend(fontsize=8)
counts=[int(compare['flagged_a']-compare['flagged_both']),int(compare['flagged_both']),int(compare['flagged_b']-compare['flagged_both'])]; labels=['A only\nDropped','A and B\nRetained','B only\nNew']
axes[1].bar(labels,counts,color=[BLUE,GRAY,TEAL]); axes[1].set(ylabel='Players',ylim=(0,405),title=f'{int(compare["players_compared"]):,} eligible in both versions')
for i,n in enumerate(counts): axes[1].text(i,n+8,str(n),ha='center',fontsize=11)
save(fig,'10_league_tier_comparison','League-aware peers materially change the recruitment shortlist',
     f'On the same {int(compare["players_compared"]):,}-player cohort, Version A flags {int(compare["flagged_a"])} and Version B {int(compare["flagged_b"])}: {counts[1]} overlap, {counts[0]} drop out and {counts[2]} enter. Jaccard overlap is {compare["overlap_jaccard"]:.3f}; Spark percent-rank correlation is {compare["rank_correlation_spearman"]:.3f}. The shared eligibility denominator is used.', ['step5_by_tier.csv','step5_version_comparison.csv'],True)

# 11–13: age, potential, and explanatory-model diagnostics.
bands=read('step6_age_bands.csv'); names=['≤20','21–23','24–26','27–29','30–32','33+']; fig,axes=plt.subplots(1,2,figsize=(7.2,3.2))
axes[0].plot(names,bands.avg_overall,'o-',color=BLUE,label='Overall'); axes[0].plot(names,bands.avg_potential,'o-',color=TEAL,label='Potential')
axes[0].set(ylabel='Average rating',xlabel='Age band'); axes[0].legend(fontsize=9)
axes[1].bar(names,bands.median_value_m,color=BLUE); axes[1].set(xlabel='Age band',ylabel='Median value (€m)')
save(fig,'11_age_profiles','Growth potential and recorded value vary across age groups',
     'Descriptive summaries cover 15,189 players in full leagues. Differences across age groups mix differences in current ability, potential, and other characteristics.', ['step6_age_bands.csv'])
effects=read('report_age_effects.csv'); future=read('step6_future_vs_current.csv'); fig,axes=plt.subplots(1,2,figsize=(7.2,3.3))
axes[0].plot(effects.age,effects.one_year_conditional_change_pct,color=BLUE,lw=2); axes[0].axhline(0,color=GRAY,ls=':')
for age in [20,28,34]:
    row=effects[effects.age.eq(age)].iloc[0]; axes[0].scatter([age],[row.one_year_conditional_change_pct],color=BLUE)
    axes[0].annotate(f'{row.one_year_conditional_change_pct:.1f}%',(age,row.one_year_conditional_change_pct),xytext=(4,7),textcoords='offset points',fontsize=9)
axes[0].set(xlabel='Age before one-year contrast',ylabel='Conditional value difference (%)',xlim=(18,36),title='Quadratic age association')
axes[1].plot(future.rating,100*future.future_as_share_of_current,'o-',color=TEAL,ms=4)
axes[1].set(xlabel='Matched potential / current rating',ylabel='Young-potential / current value (%)',ylim=(0,30),title='Buying potential versus ability now')
save(fig,'12_age_and_potential','Age and potential expose a different kind of value trade-off',
     'Left: full-precision Spark coefficients give the one-year contrast holding other regressors fixed; this is not observed depreciation. Right: median price of players aged ≤21 with potential X relative to players currently rated X, with at least five players in both groups.', ['report_age_effects.csv','step6_future_vs_current.csv'],True)
pred=read('report_regression_predictions.csv'); fig,axes=plt.subplots(1,2,figsize=(7.2,3.4))
hb=axes[0].hexbin(pred.prediction,pred.log_value,gridsize=35,mincnt=1,cmap='Blues',bins='log'); low=min(pred.prediction.min(),pred.log_value.min()); high=max(pred.prediction.max(),pred.log_value.max())
axes[0].plot([low,high],[low,high],color=RED,ls='--'); axes[0].set(xlabel='Fitted log value',ylabel='Observed log value',title=f'In-sample R² = {precise["r_squared"]:.4f}')
axes[1].hexbin(pred.prediction,pred.residual,gridsize=35,mincnt=1,cmap='Blues',bins='log'); axes[1].axhline(0,color=RED,ls='--'); axes[1].set(xlabel='Fitted log value',ylabel='Residual (log units)',title='Residual structure remains')
save(fig,'13_regression_diagnostics','High explanatory fit is not proof of forecasting performance',
     'These diagnostics use the same 15,189 players used to fit the model. There is no temporal holdout, realized transfer-price target, or causal identification.', ['report_regression_predictions.csv'])

# 14–17: graph-based recommendations and their constraints.
fig,ax=plt.subplots(figsize=(7.2,4.0)); palette=[BLUE,ORANGE,TEAL,RED,'#795599']
for star,color in zip(stars,palette):
    d=candidates[candidates.star.eq(star)]; ax.scatter(d.saving_pct,d.similarity,s=22,c=color,alpha=.48,label=short_stars[star])
    r=main_rec[main_rec.star.eq(star)].iloc[0]; ax.scatter([r.saving_pct],[r.similarity],marker='*',s=180,c=color,edgecolors='black',linewidths=.6,zorder=6)
    offset={'Hakimi':(-58,22),'Haaland':(12,-18),'Salah':(30,-10),'Rodri':(12,24),'Van Dijk':(-55,-18)}[short_stars[star]]
    ax.annotate(short_names[r['name']],(r.saving_pct,r.similarity),xytext=offset,textcoords='offset points',fontsize=9,
                bbox={'facecolor':'white','edgecolor':'none','alpha':.8,'pad':1},
                arrowprops={'arrowstyle':'-','color':color,'lw':.7})
ax.axvline(50,color=GRAY,ls=':'); ax.set(xlabel='Saving relative to star (%)',ylabel='Direct style cosine similarity',xlim=(-2,102),ylim=(.15,1.01))
ax.legend(fontsize=8,ncol=3,loc='lower left')
save(fig,'14_replacement_tradeoffs','Cheaper style substitutes involve quality trade-offs',
     'All 144 cheaper candidates come from one- or two-hop searches and are at most eight overall points below the star. Stars mark the most similar candidates saving at least 50%, aged ≤30, in tiers 1–2. Style similarity is not equal playing quality.', ['step7_candidates.csv','step7b_recommended.csv'],True)
degrees=read('report_graph_degrees.csv'); fig,axes=plt.subplots(1,2,figsize=(7.2,3.3))
axes[0].hist(degrees.in_degree,bins=np.arange(0,201,5),color=BLUE); axes[0].set(xlabel='In-degree',ylabel='Players',title='Every player has 20 outgoing edges')
axes[1].hexbin(degrees.overall_rating,degrees.in_degree,gridsize=30,mincnt=1,cmap='Blues',bins='log'); axes[1].set(xlabel='Overall rating',ylabel='In-degree',title='Incoming links are rating-constrained')
save(fig,'15_graph_degrees','In-degree is affected by the graph construction rule',
     'There are 122 zero-in-degree players and a maximum in-degree of 197. Targets may be at most two rating points above the source, making raw incoming-degree rankings unsuitable as an unbiased measure of star uniqueness.', ['report_graph_degrees.csv'])
unique=read('step7b_uniqueness.csv').sort_values('top5_similarity'); fig,axes=plt.subplots(1,2,figsize=(9,4.8))
for ax,d,title in [(axes[0],unique.head(10),'Hardest to replace'),(axes[1],unique.tail(10),'Closest alternatives')]:
    ax.barh(d['name'],d.top5_similarity,color=BLUE if ax is axes[0] else TEAL); ax.set(xlabel='Mean top-5 cosine similarity',xlim=(0,1),title=title); ax.tick_params(axis='y',labelsize=9)
save(fig,'16_profile_uniqueness','Some highly rated profiles have much closer substitutes than others',
     'The uniqueness proxy averages each player’s five closest retained neighbors among the 110 graph players rated 84+. Lower average similarity indicates fewer close style substitutes under these candidate constraints.', ['step7b_uniqueness.csv'])
sb=read('step7b_saving_bands.csv'); names=[x.split(': ',1)[1] for x in sb.saving_band]; fig,axes=plt.subplots(1,2,figsize=(7.2,3.3))
axes[0].bar(names,sb.avg_age,color=BLUE); axes[0].set(xlabel='Saving band',ylabel='Average candidate age',ylim=(0,42))
axes[1].bar(names,sb.pct_aged_31_plus,color=ORANGE); axes[1].set(xlabel='Saving band',ylabel='Candidates aged 31+ (%)',ylim=(0,110))
save(fig,'17_savings_and_age','The deepest discounts concentrate among older candidates',
     'At 75–90% saving, 67.7% of candidates are aged 31+; at 90%+ all eight candidates are aged 31+. These are candidate-star pairs, not 144 distinct players.', ['step7b_saving_bands.csv'])

# 18 and 19: stability is a separate question from reference replay accuracy.
fig,ax=plt.subplots(figsize=(7.2,3.1)); counts=[len(vf-tf),len(vf&tf),len(tf-vf)]; names=['Reference only','Both','Fresh fit only']
ax.bar(names,counts,color=[BLUE,GRAY,ORANGE]); ax.set(ylabel='Flagged players',ylim=(0,max(counts)*1.22))
for i,count in enumerate(counts): ax.text(i,count+8,str(count),ha='center',fontsize=13)
ax.text(.98,.96,f'Reference: {len(vf)}  |  Fresh fit: {len(tf)}\nJaccard: {metrics["flag_jaccard"]:.3f}',transform=ax.transAxes,ha='right',va='top',fontsize=11)
save(fig,'18_shortlist_stability','Similar flag counts conceal different player lists',
     'Historical comparison only. The earlier calculation uses archived player-to-cluster labels; the current analysis fits and saves new models. Both use the same corrected values and peer rules. This comparison is separate from the exact reproduction check of the submitted results.', ['reference/step4_valuation.csv','training/step4_valuation.csv'])
fig,axes=plt.subplots(1,3,figsize=(8.2,3.3))
for ax,group in zip(axes,['DEF','MID','FWD']):
    matrix=matrices[group]; pct=matrix/matrix.sum(axis=1,keepdims=True)*100; ax.imshow(pct,vmin=0,vmax=100,cmap='Blues')
    for i,j in itertools.product(range(3),repeat=2): ax.text(j,i,f'{pct[i,j]:.0f}%',ha='center',va='center',color='white' if pct[i,j]>60 else '#172635',fontsize=10)
    ax.set(xticks=range(3),yticks=range(3),xticklabels=['1','2','3'],yticklabels=['1','2','3'],title=group,xlabel='Aligned fresh cluster')
axes[0].set_ylabel('Reference cluster')
save(fig,'19_cluster_stability','Cluster membership changes even after aligning arbitrary labels',
     'Columns are permuted within each position group to maximize agreement. Rows show the percentage of each reference cluster assigned to the aligned fresh clusters; this avoids treating a label swap as a membership change.', ['step3_assignments.csv','training/step3_assignments.csv'])

# 20–24: readable star ego networks, with all original retained edges.
ego_nodes=read('step7b_ego_nodes.csv'); ego_edges=read('step7b_ego_edges.csv')
for index,star in enumerate(stars,start=20):
    nodes=ego_nodes[ego_nodes.star.eq(star)].sort_values(['value_m','name']); edges=ego_edges[ego_edges.star.eq(star)]
    neighbors=[name for name in nodes['name'] if name!=star]; angles=np.linspace(0,2*np.pi,len(neighbors),endpoint=False)
    xy={name:np.array([math.cos(t),math.sin(t)]) for name,t in zip(neighbors,angles)}; xy[star]=np.zeros(2)
    fig,ax=plt.subplots(figsize=(8.5,7)); ax.set_aspect('equal'); ax.axis('off')
    for _,edge in edges.iterrows():
        x,y=xy[edge.src_name],xy[edge.dst_name]; direct=edge.src_name==star
        ax.annotate('',xy=y*.97,xytext=x*.97,arrowprops={'arrowstyle':'-|>','color':BLUE if direct else '#A8B5C2','alpha':.5 if direct else .18,'lw':1.2 if direct else .55,'mutation_scale':7})
    for _,node in nodes.iterrows():
        point=xy[node['name']]; is_star=node['name']==star; size=160 if is_star else 35+node.value_m*2.3
        ax.scatter(*point,s=size,color=RED if is_star else TEAL,edgecolors='white',linewidths=.5,zorder=5)
        name=short_stars[star] if is_star else node['name']
        if len(name)>27: name=' '.join(name.split()[-2:])
        ax.text(*(point*1.13 if not is_star else point+np.array([0,.09])),name,ha='left' if point[0]>.1 else 'right' if point[0]<-.1 else 'center',va='center',fontsize=9,fontweight='bold' if is_star else 'normal')
    ax.set_xlim(-1.7,1.7); ax.set_ylim(-1.33,1.33)
    save(fig,f'{index:02d}_ego_{short_stars[star].lower().replace(" ","_")}',f'{short_stars[star]}: direct style-neighbor network',
         'The star and its 20 direct neighbors are shown, with all retained directed edges among these 21 players. Node size represents recorded value. Circular positions are for readability and do not encode distance or similarity.', ['step7b_ego_nodes.csv','step7b_ego_edges.csv'])

# 25: partial-league coverage.
d=leagues.sort_values('avg_overall'); fig,ax=plt.subplots(figsize=(8.2,10)); partial=bools(d.partial_league)
ax.barh(d.league,d.avg_overall,color=np.where(partial,GRAY,BLUE)); ax.set(xlabel='Mean overall rating',xlim=(0,90)); ax.tick_params(axis='y',labelsize=8)
ax.legend(handles=[patches.Patch(color=BLUE,label='Full: at least 8 clubs'),patches.Patch(color=GRAY,label='Partial: fewer than 8 clubs')],loc='lower right',fontsize=9)
save(fig,'25_league_coverage','League rankings need a coverage filter',
     'All 51 represented leagues are shown. Seventeen contain fewer than eight distinct clubs and are excluded from tiers and graph analysis; their means describe the sampled clubs, not necessarily an entire league.', ['step2_leagues.csv'])

audit.to_csv(OUT/'column_dictionary.csv',index=False)
with (OUT/'analysis_summary.json').open('w') as f: json.dump(metrics,f,indent=2,ensure_ascii=False,default=lambda x:x.item() if hasattr(x,'item') else str(x))
with (OUT/'figure_manifest.json').open('w') as f: json.dump({'renderer':'Local Matplotlib from actual Spark exports','primary_run':a.primary_run,'reference_run':a.reference_run,'training_run':a.training_run,'input_sha256':paths,'figures':figures},f,indent=2,ensure_ascii=False)
historical_ids={'18_shortlist_stability','19_cluster_stability'}
def cards_for(items):
    return ''.join(f'<article id="{x["id"]}"><h2>{html.escape(x["title"])}</h2><img loading="lazy" src="{x["png"]}" alt="{html.escape(x["title"])}"><p>{html.escape(x["caption"])}</p><p><a href="{x["png"]}">PNG</a> · <a href="{x["pdf"]}">Vector PDF</a> · <a href="{x["svg"]}">SVG</a></p></article>' for x in items)
style='<style>body{font:16px/1.5 system-ui;color:#172635;background:#f3f5f7}main{max-width:1100px;margin:auto;padding:24px}article{background:white;padding:24px;margin:24px 0;border-radius:10px}img{width:100%;height:auto}h1{font-size:30px}h2{font-size:20px}a{color:#2166AC}td,th{padding:8px 16px;text-align:left}table{border-collapse:collapse;background:white}</style>'
main_figures=[x for x in figures if x['id'] not in historical_ids]
(OUT/'figure_gallery.html').write_text(f'<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>DS8003 figure gallery</title>{style}<main><h1>Football recruitment: figure gallery</h1><p>{len(main_figures)} figures from the completed analysis. The initial screening rule flags {metrics["flags"]} of {metrics["eligible"]:,} eligible players. Eight figures appear in the main report. Two additional historical comparisons are retained in the <a href="supporting_notes.html">supporting notes</a>.</p>{cards_for(main_figures)}</main></html>')
stability_rows=''.join(f'<tr><td>{s["position_group"]}</td><td>{s["changed_after_label_alignment"]:,} / {s["players"]:,}</td><td>{s["adjusted_rand_index"]:.3f}</td></tr>' for s in stability)
history_intro=(f'The archived analysis flags {len(vf)} players and the current fitted analysis flags {len(tf)}. '
               f'The lists share {len(vf&tf)} players, with {len(vf-tf)} in the archived list only and {len(tf-vf)} in the current list only. '
               'Different player-to-cluster memberships produce different peer groups and medians. '
               'The earlier fitted scaler and KMeans files were not available, so this comparison does not isolate the fitting condition responsible for the difference. '
               'It is not a controlled random-seed experiment. The main report uses the current fitted analysis throughout; these earlier outputs are retained only as supporting methodological evidence.')
(OUT/'supporting_notes.html').write_text(f'<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Historical analysis comparison</title>{style}<main><h1>Supporting notes: historical analysis comparison</h1><p>{history_intro}</p><table><thead><tr><th>Group</th><th>Players changing cluster after label alignment</th><th>Adjusted Rand index</th></tr></thead><tbody>{stability_rows}</tbody></table>{cards_for([x for x in figures if x["id"] in historical_ids])}<p><a href="figure_gallery.html">Return to the current analysis figures</a></p></main></html>')
print(json.dumps({'figures':len(figures),'flags_reference':len(vf),'flags_fresh':len(tf),'overlap':len(vf&tf),'jaccard':metrics['flag_jaccard'],'output':str(OUT)},indent=2))
