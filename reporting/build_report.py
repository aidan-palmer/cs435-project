"""Build portable Word/PDF reports and figures from a verified study checkout."""
import argparse
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import sys

import numpy as np
import pandas as pd
from docx import Document
from docx.shared import Inches,Pt,RGBColor
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import getSampleStyleSheet,ParagraphStyle
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,Image,PageBreak
from xml.sax.saxutils import escape

REPO=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(REPO))
from scripts.study_paths import runtime_path,metadata_path

LABEL={'rf':'RF demand only','rf-temperature':'RF temperature','rf-housing':'RF temperature and housing',
       'lstm':'LSTM demand only','lstm-temperature':'LSTM temperature','lstm-context':'LSTM housing and calendar',
       'previous-day':'Previous day','previous-week':'Previous week','historical-mean':'Frozen historical mean'}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--study-root',type=Path,default=REPO/'outputs/final-study-v1')
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--cluster-results',type=Path,default=REPO/'results/cluster/class-yarn-v1')
    args=parser.parse_args();run=args.study_root.resolve();out=args.output.resolve()
    verification=json.loads((run/'verification.json').read_text())
    if verification['status']!='passed':raise ValueError('Verify the study before reporting')
    out.mkdir(parents=True,exist_ok=False);figures=out/'figures';figures.mkdir()
    tables=out/'tables';tables.mkdir()
    cluster=None
    if (args.cluster_results/'verification.json').is_file():
        cluster=json.loads((args.cluster_results/'verification.json').read_text())
        if cluster['status']!='passed' or not cluster['committed_source_verified']:raise ValueError('Cluster evidence/source checks have not passed')
        import shutil
        for name in ['summary.csv','measurements.csv']:shutil.copy2(args.cluster_results/name,tables/('cluster_'+name))
    accuracy=pd.read_csv(run/'evaluation/forecast_accuracy.csv').set_index('model')
    allocations=pd.read_csv(run/'evaluation/allocation_comparison.csv')
    scaling=pd.read_csv(run/'scaling/summary.csv')
    protocol=json.loads((run/'evaluation/protocol.json').read_text())
    for path in [*sorted((run/'evaluation').glob('*.csv')),*sorted((run/'scaling').glob('*.csv'))]:
        import shutil
        shutil.copy2(path,tables/(('scaling_' if path.parent.name=='scaling' else '')+path.name))
    pros=allocations[allocations['mode'].eq('prospective')&allocations.scenario.eq('base')]
    base=pros[pros.budget_usd.eq(54000)].set_index('model')
    ref=pros[pros.model.eq('rf-temperature')].sort_values('budget_usd')
    sens=allocations[allocations['mode'].eq('prospective')&allocations.model.eq('rf-temperature')&allocations.budget_usd.eq(54000)]
    os.environ.setdefault('MPLCONFIGDIR',str(out/'.matplotlib'))
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':9,'axes.spines.top':False,'axes.spines.right':False,'pdf.fonttype':42,'svg.fonttype':'none'})
    palette=['#2864A0','#14825D','#A26728','#6E54A3','#C26B61','#718096','#9B7D96','#A5ADB7','#425563']
    def save(fig,name):
        fig.tight_layout()
        for suffix in ['png','pdf','svg']:fig.savefig(figures/(name+'.'+suffix),dpi=250,bbox_inches='tight')
        plt.close(fig)
    fig,axes=plt.subplots(1,2,figsize=(10,4.1))
    for ax,column,title in zip(axes,['mae_kwh','rmse_kwh'],['Mean absolute error','Root mean squared error']):
        values=accuracy[column];y=np.arange(len(values));ax.barh(y,values,color=palette[:len(values)])
        ax.set_yticks(y,[LABEL[k] for k in values.index]);ax.invert_yaxis();ax.set_xlabel('kWh per hourly target');ax.set_title(title,loc='left')
        ax.set_xlim(0,values.max()*1.24)
        for i,value in enumerate(values):ax.text(value+values.max()*.02,i,f'{value:.4f}',va='center',fontsize=8)
    save(fig,'forecast_accuracy')
    source=pd.read_parquet(REPO/'data/processed/grid-import-2018',columns=['building_id','hour_start_utc','grid_import_without_solar_kwh','grid_import_with_solar_kwh','solar_generation_kwh','self_consumed_solar_kwh','excess_solar_kwh'])
    source.building_id=source.building_id.astype(str);source.hour_start_utc=pd.to_datetime(source.hour_start_utc,utc=True)
    annual=source.select_dtypes('number').sum();ids=set(source.building_id)
    source['month']=source.hour_start_utc.dt.tz_convert('America/Denver').dt.month
    monthly=source.groupby('month').sum(numeric_only=True)
    monthly.to_csv(tables/'monthly_energy.csv');annual.to_csv(tables/'annual_energy.csv',header=['kwh'])
    day=source[source.building_id.eq('128')&source.hour_start_utc.ge(pd.Timestamp('2018-11-08T00:00Z'))&source.hour_start_utc.lt(pd.Timestamp('2018-11-09T00:00Z'))].sort_values('hour_start_utc')
    fig,ax=plt.subplots(figsize=(9,2.7));ax.plot(range(24),day.grid_import_without_solar_kwh,label='Held-out demand',color='#263340')
    ax.plot(range(24),day.solar_generation_kwh,label='4 kW solar',color='#A26728')
    for model,folder,color in [('lstm-temperature','lstm-temperature','#2864A0'),('lstm-context','lstm-context','#14825D')]:
        path=run/folder/'predictions.parquet'
        if not path.exists():continue
        prediction=pd.read_parquet(path);prediction.building_id=prediction.building_id.astype(str);prediction.target_timestamp=pd.to_datetime(prediction.target_timestamp,utc=True)
        prediction=prediction[prediction.building_id.eq('128')&prediction.target_timestamp.isin(day.hour_start_utc)].sort_values('target_timestamp')
        if len(prediction)!=24:raise ValueError('Example prediction coverage differs')
        ax.plot(range(24),prediction.predicted_kwh,label=LABEL[model],color=color)
    ax.set_xlabel('UTC hour start on 8 November 2018');ax.set_ylabel('kWh');ax.legend(frameon=False,fontsize=8,ncol=2);ax.grid(alpha=.15);save(fig,'hourly_example')
    fig,ax=plt.subplots(figsize=(9,3.5));ax.bar(np.arange(len(base)),base.realized_kg/1000,color=palette[:len(base)])
    ax.axhline(base.random_mean_kg.iloc[0]/1000,color='#718096',ls='--',label='Random mean')
    ax.set_xticks(np.arange(len(base)),[LABEL[k] for k in base.index],rotation=25,ha='right');ax.set_ylabel('Modeled avoided CO2 tonnes');ax.legend(frameon=False);save(fig,'portfolios')
    fig,ax=plt.subplots(figsize=(9,3.4));budgets=sorted(pros.budget_usd.unique())
    for model,color in [('rf-temperature','#2864A0'),('rf-housing','#14825D'),('lstm-temperature','#A26728'),('lstm-context','#6E54A3'),('historical-mean','#718096')]:
        frame=pros[pros.model.eq(model)].set_index('budget_usd')
        if frame.empty:continue
        ax.plot(np.arange(len(budgets)),frame.loc[budgets].realized_kg/1000,marker='o',label=LABEL[model],color=color)
    ax.plot(np.arange(len(budgets)),ref.set_index('budget_usd').loc[budgets].random_mean_kg/1000,ls='--',color='#A5ADB7',label='Random mean')
    ax.set_xticks(np.arange(len(budgets)),[f'${b/1000:g}k' for b in budgets]);ax.set_ylabel('Modeled avoided CO2 tonnes');ax.set_xlabel('Discrete budget scenarios');ax.legend(frameon=False,fontsize=7,ncol=2);ax.grid(alpha=.15);save(fig,'budgets')
    fig,ax=plt.subplots(figsize=(9,3.5));y=np.arange(len(sens));ax.barh(y-.18,sens.realized_kg/1000,.36,color='#14825D',label='Prioritized realized')
    ax.barh(y+.18,sens.random_mean_kg/1000,.36,color='#2864A0',label='Random mean');ax.set_yticks(y,sens.scenario);ax.invert_yaxis();ax.set_xlabel('Modeled avoided CO2 tonnes');ax.legend(frameon=False,fontsize=8,loc='lower right');save(fig,'sensitivity')
    fig,axes=plt.subplots(1,3,figsize=(10,3.2))
    for ax,phase,title in zip(axes,['processing_seconds','training_seconds','prediction_seconds'],['Preparation','Training','Prediction']):
        for model,color in [('rf','#2864A0'),('lstm','#14825D')]:
            frame=scaling[scaling.model.eq(model)].sort_values('buildings');ax.plot(frame.buildings,frame[phase+'_median'],marker='o',color=color,label=model.upper())
            ax.fill_between(frame.buildings,frame[phase+'_min'],frame[phase+'_max'],alpha=.15,color=color)
        ax.set_title(title,loc='left');ax.set_xlabel('Buildings');ax.set_ylabel('Seconds');ax.set_xticks([50,150,300,573]);ax.grid(alpha=.15)
    axes[0].legend(frameon=False);save(fig,'scaling')
    fig,axes=plt.subplots(1,2,figsize=(10,3.5))
    for column,label,color in [('grid_import_without_solar_kwh','Without solar','#2864A0'),('grid_import_with_solar_kwh','With solar','#14825D')]:axes[0].plot(monthly.index,monthly[column]/1000,marker='o',label=label,color=color)
    axes[0].set_title('Grid imports',loc='left');axes[0].set_ylabel('MWh');axes[0].set_xlabel('2018 Colorado month');axes[0].legend(frameon=False)
    axes[1].bar(monthly.index,monthly.self_consumed_solar_kwh/1000,label='Used by household',color='#14825D')
    axes[1].bar(monthly.index,monthly.excess_solar_kwh/1000,bottom=monthly.self_consumed_solar_kwh/1000,label='Excess solar',color='#A26728')
    axes[1].set_title('Modeled solar production',loc='left');axes[1].set_ylabel('MWh');axes[1].set_xlabel('2018 Colorado month');axes[1].legend(frameon=False,fontsize=8);save(fig,'monthly_grid')
    meta=pd.read_csv(metadata_path(REPO),dtype=str);meta=meta[meta.upgrade.eq('0')&meta.bldg_id.isin(ids)]
    city=meta['in.city'].fillna('Unknown').value_counts();city.to_csv(tables/'city_counts.csv',header=['profiles'])
    fig,ax=plt.subplots(figsize=(9,3));ax.barh(city.index,city.values,color=palette[:len(city)]);ax.invert_yaxis();ax.set_xlabel('Simulated profiles');save(fig,'geography')
    if cluster:
        frame=pd.DataFrame(cluster['summaries'])
        fig,axes=plt.subplots(1,3,figsize=(10,3.1))
        for ax,phase,label in zip(axes,['processing_seconds','training_seconds','prediction_seconds'],['Preparation','Training','Prediction']):
            ax.plot(frame.buildings,frame[phase+'_median'],marker='o',color='#2864A0')
            ax.fill_between(frame.buildings,frame[phase+'_min'],frame[phase+'_max'],alpha=.15,color='#2864A0')
            ax.set_title(label,loc='left');ax.set_xlabel('Buildings');ax.set_ylabel('Seconds');ax.set_xticks([50,150,300,573]);ax.grid(alpha=.15)
        save(fig,'cluster_scaling')

    doc=Document();section=doc.sections[0];section.top_margin=section.bottom_margin=Inches(.65);section.left_margin=section.right_margin=Inches(.7)
    doc.styles['Normal'].font.name='Calibri';doc.styles['Normal'].font.size=Pt(10.5);doc.styles['Normal'].paragraph_format.space_after=Pt(7)
    for style in ['Title','Heading 1','Heading 2']:doc.styles[style].font.color.rgb=RGBColor(0,0,0)
    footer_para=section.footer.paragraphs[0];footer_para.alignment=2;footer_para.add_run('Page ').font.size=Pt(8)
    page_field=OxmlElement('w:fldSimple');page_field.set(qn('w:instr'),'PAGE');footer_para._p.append(page_field)
    styles=getSampleStyleSheet();styles.add(ParagraphStyle(name='Copy',fontName='Helvetica',fontSize=10,leading=14,spaceAfter=8));styles.add(ParagraphStyle(name='CaptionCopy',fontName='Helvetica-Oblique',fontSize=8.5,leading=11,spaceAfter=8));styles.add(ParagraphStyle(name='CellCopy',fontName='Helvetica',fontSize=8,leading=10,spaceAfter=0))
    story=[];plain=[]
    def p(text):doc.add_paragraph(text);story.append(Paragraph(escape(text),styles['Copy']));plain.append(text)
    def heading(text):doc.add_heading(text,1);story.append(Paragraph(escape(text),styles['Heading1']));plain.append(text)
    def page(text):doc.add_page_break();story.append(PageBreak());heading(text)
    def table(headers,rows):
        tab=doc.add_table(rows=1,cols=len(headers));tab.style='Light Shading Accent 1'
        for cell,value in zip(tab.rows[0].cells,headers):cell.text=str(value)
        for row in rows:
            for cell,value in zip(tab.add_row().cells,row):cell.text=str(value)
        for row in tab.rows:
            for cell in row.cells:
                for para in cell.paragraphs:
                    para.paragraph_format.space_after=Pt(3)
                    for run_ in para.runs:run_.font.size=Pt(9);run_.font.color.rgb=RGBColor(0,0,0)
        doc.add_paragraph('')
        values=[[Paragraph(escape(str(v)),styles['CellCopy']) for v in row] for row in [headers,*rows]]
        weights=[1.6]+[1]*(len(headers)-1);widths=[526*w/sum(weights) for w in weights]
        pdf_table=Table(values,colWidths=widths,repeatRows=1,hAlign='LEFT')
        pdf_table.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#E6EDF5')),('VALIGN',(0,0),(-1,-1),'TOP'),('BOTTOMPADDING',(0,0),(-1,-1),6),('TOPPADDING',(0,0),(-1,-1),5),('LINEBELOW',(0,0),(-1,-1),.3,colors.HexColor('#CCD5DF'))]))
        story.extend([pdf_table,Spacer(1,10)]);plain.append(' | '.join(headers));plain.extend(' | '.join(map(str,row)) for row in rows)
    def image(name,caption):
        from PIL import Image as PILImage
        path=figures/(name+'.png');width,height=PILImage.open(path).size
        doc.add_picture(str(path),width=Inches(6.5));para=doc.add_paragraph(caption)
        for run_ in para.runs:run_.font.size=Pt(9);run_.italic=True
        story.extend([Image(str(path),width=468,height=468*height/width),Paragraph(escape(caption),styles['CaptionCopy'])]);plain.append(caption)
    title='Forecasting residential demand to guide solar investment'
    doc.add_paragraph(title,'Title');story.append(Paragraph(title,styles['Title']))
    p('Reese Edens, Calvin Edlund, Kaleb Flowers, and Aidan Palmer')
    p(('Reproduction LSTM context and class cluster study | ' if cluster else 'Fresh-checkout reproduction and LSTM context study | ')+datetime.now(timezone.utc).astimezone(__import__('zoneinfo').ZoneInfo('America/Denver')).strftime('%d %B %Y'))
    heading('Research question and findings')
    p('We evaluate whether next-day residential demand forecasts improve simulated solar placement under fixed budgets. The aligned cohort contains 573 simulated Larimer County profiles; 382 detached profiles are installation candidates. Forecasting uses 742,608 common held-out hourly targets per method. The context variant supplies static housing and known future calendar inputs in addition to historical demand and temperature.')
    best_mae=accuracy.mae_kwh.idxmin();best_rmse=accuracy.rmse_kwh.idxmin()
    p(f'The lowest observed MAE is {LABEL[best_mae]} at {accuracy.loc[best_mae,"mae_kwh"]:.4f} kWh; the lowest RMSE is {LABEL[best_rmse]} at {accuracy.loc[best_rmse,"rmse_kwh"]:.4f} kWh. These are single-seed descriptive results. More input fields or lower demand error do not guarantee a better solar portfolio.')
    p(f'The evaluator retains {len(allocations):,} allocation cases and 100 paired random controls per case. At the added $54,000 five-home reference, methods realize {base.realized_kg.min():,.2f}-{base.realized_kg.max():,.2f} kg modeled avoided CO2 versus a random mean of {base.random_mean_kg.iloc[0]:,.2f} kg. The original $15,000/$20,000 scenarios each fund one system at the $10,800 cost assumption.')
    p('Input acquisition from a hashed frozen source bundle, preparation, full training, evaluation, repeated local scaling, saved-model replay, dashboard generation and this report are separate recorded stages. The source overlay and dependency installation are retained. '+('The class YARN preprocessing and RF benchmark succeeded; twelve repeat records and task observations on Montgomery and Phoenix have been verified against the transferred evidence. TensorFlow training remains local CPU.' if cluster else 'The class YARN run still requires execution after SSH/HDFS access; no local timing is labeled as multi-node evidence.'))
    p('All demand and benefits are simulated. Typical-year PV, constant regional emissions, fixed-shape PV capacity changes, immediate installation and periodic weekly planning are explicit assumptions. No measured household carbon savings, parcel feasibility or population-generalization claim follows.')

    page('Data and forecast availability')
    p('Source 15-minute interval-end energy is shifted back 15 minutes before hourly grouping. Each hour requires four distinct valid quarters. Energy is summed, temperature averaged, fixed EST labels converted to UTC, and two wrapped source hours restored to the Colorado year end. Independent aligned and solar-join preparation must agree exactly on demand and building/UTC-hour keys.')
    table(['Partition','UTC target dates','Hourly targets'],[['Train','9 January-14 September 2018','3,424,248'],['Validation','15 September-7 November 2018','742,608'],['Test','8 November-31 December 2018','742,608']])
    p('Each forecast observes 168 complete historical hours and predicts 24 subsequent hours. The issue label is the start of the last observed hour, 23:00 UTC; observations become available one hour later. Target hours are next-day 00:00-23:00 UTC. Normalization uses training histories only; validation selects configurations or early-stopping weights, and test demand never selects settings.')
    heading('Model inputs')
    p('RF uses lagged demand, rolling 24/168-hour summaries, target calendar information and horizon; temperature RF adds historical temperature summaries. Housing RF adds floor area and heating-fuel one-hot features, excluding annual outcome fields. The original LSTMs use historical demand alone or demand and temperature.')
    p('The context LSTM combines a 64-unit LSTM state and dropout with training-standardized floor area, heating-fuel indicators and six sine/cosine calendar values per target hour (hour, weekday, within-year phase). A dense 64-unit ReLU layer maps the concatenated representation to 24 outputs. Target dates are known at issue; actual future temperature or demand is not used. Fuel vocabulary and floor-area scaling use training-building IDs only.')
    p('All LSTMs use seed 42, Adam learning rate 0.001, batch size 128, at most 30 epochs and validation-loss early stopping with patience five and best-weight restoration. RF selects among the same three predeclared tree/depth configurations. Separate model files, normalizers, histories and predictions are retained.')

    page('Matched demand forecasting results')
    image('forecast_accuracy','Figure 1. Errors on identical held-out hourly targets. Lower is better. The added context variant is a separately fitted comparison, not a claim that housing causally improves accuracy.')
    table(['Method','MAE kWh','RMSE kWh'],[[LABEL[k],f'{r.mae_kwh:.4f}',f'{r.rmse_kwh:.4f}'] for k,r in accuracy.iterrows()])
    if 'lstm-context' in accuracy.index:
        c=accuracy.loc['lstm-context'];t=accuracy.loc['lstm-temperature']
        p(f'Context LSTM changes temperature-LSTM MAE by {100*(c.mae_kwh/t.mae_kwh-1):+.2f}% and RMSE by {100*(c.rmse_kwh/t.rmse_kwh-1):+.2f}%. This reports the observed variant even when it is worse; no test-driven retuning or selective removal was performed.')
    p('MAE weights absolute hourly errors equally; RMSE weights large errors more heavily. Errors remain in kWh after inverse normalization. Solar-hour and horizon 1-24 breakdowns are retained in tables/forecast_breakdown.csv. Historical 728,856-target aggregate logs and the original aligned run are separate snapshots, not independent repeats pooled into this comparison.')

    page('Hourly overlap and the one time decision')
    image('hourly_example','Figure 2. Predefined household 128 on the first test day. The day was not selected for forecast quality. Solar uses the shared 4 kW production profile.')
    p('Solar benefit depends on demand-generation overlap and household ranking. Negative forecast demand is clipped at zero for benefit scoring; hourly self-consumption is min(max(demand,0),solar). Exports receive zero credit. Forecast accuracy and portfolio quality therefore answer related but distinct questions.')
    p('The one-time decision occurs at 8 November 2018 00:00 UTC. Selected models reconstruct predictions on pre-cutoff validation inputs, average the preceding 28 days by UTC hour of week, and freeze the weekly profiles over evaluation. Seasonal methods and an actual-history reference use the same prior period. These are periodic planning proxies, not direct multi-month forecasts or claims that final selected models were deployed on earlier historical issue dates.')
    p('Model selection, processing and construction delays are idealized away. No later test forecasts or held-out actual demand inform the earlier installation choice. Direct daily test-forecast rankings are retained only as a separately labeled retrospective diagnostic. A hindsight best portfolio is an evaluation reference, never a prospective ranking input.')

    page('Forecast driven installation portfolios')
    image('portfolios','Figure 3. One-time planning methods at the added $54,000 five-home reference. The dashed line is the mean of 100 paired random portfolios. These are held-out-period totals, not annual or lifetime benefits.')
    table(['Planning method','Realized kg CO2','Gain vs random','Hindsight capture'],[[LABEL[k],f'{r.realized_kg:,.2f}',f'{r.gain_pct:.2f}%',f'{r.hindsight_capture_pct:.2f}%'] for k,r in base.iterrows()])
    p('Each case uses identical candidates, integer-cent budget arithmetic and seeds 42-141 for 100 random controls. Under uniform cost, all ranking methods fund the same number of whole systems. Hindsight capture is realized portfolio benefit divided by the best feasible portfolio scored on held-out demand. It is not used to choose installations.')
    p('The frozen historical mean is retained as a simple planning reference. Small differences among advanced and simple methods do not establish reliable superiority. Uniform emissions factors rescale totals while preserving benefit ranking and percentage gain within an equal-cost scenario.')

    page('Installation budgets')
    image('budgets','Figure 4. Discrete budget cases. Lines connect measured scenarios and do not estimate untested budgets. $15,000 and $20,000 each fund one whole installation at $10,800 per system.')
    table(['Budget USD','Homes','Spent USD','Realized kg','Random mean kg'],[[f'{r.budget_usd:,.0f}',int(r.selected_homes),f'{r.spent_usd:,.0f}',f'{r.realized_kg:,.2f}',f'{r.random_mean_kg:,.2f}'] for _,r in ref.iterrows()])
    p('Temperature RF is a predeclared reference for the detailed budget table. Larger budgets fund 2, 5, 10 and 20 systems. $54,000 was added as five times the $10,800 historical scenario cost; it is not a proposal-specified funding amount or a current installer quotation.')
    p('Full case tables retain predicted/realized benefits, grid reduction, budget use, benefit per dollar, random sample spread and hindsight capture. Whole-system affordability is enforced. The general greedy allocator is not claimed to solve every variable-cost knapsack problem globally.')

    page('Sensitivity to cost solar capacity and emissions')
    image('sensitivity','Figure 5. Prospective temperature-RF reference at $54,000 across eight one-at-a-time assumption cases.')
    table(['Case','Homes','Prioritized kg','Random mean kg'],[[r.scenario,int(r.selected_homes),f'{r.realized_kg:,.2f}',f'{r.random_mean_kg:,.2f}'] for _,r in sens.iterrows()])
    p('Installation cost is $8,640/$10,800/$12,960; solar capacity is 2/4/6/8 kW; the common emissions factor is 0.55976/0.6997/0.83964 kg per kWh. Capacity rescales the fixed hourly shape before overlap is recomputed and holds cost fixed. These are not independent physical inverter/clipping simulations or market pricing for larger systems.')
    p('Cost changes affordability. PV changes self-consumption nonlinearly because excess receives zero credit. A common positive emissions multiplier rescales benefits without changing rankings under uniform cost. Manufacturing emissions, lifetime decarbonization and hourly marginal emissions are not estimated.')

    page('Repeated local computation and runtime evidence')
    image('scaling','Figure 6. Three measurements per model and nested cohort. Lines show medians; shading spans observed minima and maxima, not confidence intervals.')
    table(['Model','Buildings','Preparation median s','Training median s','Prediction median s'],[[r.model.upper(),int(r.buildings),*[f'{r[p+"_median"]:.3f}' for p in ['processing_seconds','training_seconds','prediction_seconds']]] for _,r in scaling.iterrows()])
    p('The separate short protocol trains on July, validates 1-7 August and tests 8-14 August. RF is fixed at 50 trees/depth 8; LSTM runs one epoch. Warm JVM/OS caches, local[2], 16 shuffle partitions and TensorFlow thread limits are recorded. Preparation includes materialized input readiness; prediction materializes a checksum on prepared test inputs. Full tuned-model fits and these shorter timing experiments are not interchangeable.')

    page('Full cohort preparation training and prediction phases')
    runtime_rows=[];runtime_csv=[]
    for model,folder in [('rf','rf-demand'),('rf-temperature','rf-temperature'),('rf-housing','rf-housing'),('lstm','lstm-demand'),('lstm-temperature','lstm-temperature'),('lstm-context','lstm-context')]:
        if model not in accuracy.index:continue
        record=json.loads(runtime_path(REPO,run,folder).read_text());phases=record['phases_seconds']
        runtime_rows.append([LABEL[model],f'{phases["processing_seconds"]:.2f}',f'{phases.get("selected_model_training_seconds",phases.get("training_seconds")):.2f}',f'{phases.get("prediction_and_test_metrics_seconds",phases.get("prediction_metrics_and_export_seconds")):.2f}'])
        runtime_csv.append(dict(model=model,**phases))
    table(['Full run','Preparation s','Selected fit s','Prediction and metrics s'],runtime_rows)
    pd.DataFrame(runtime_csv).to_csv(tables/'full_model_runtimes.csv',index=False)
    prep=json.loads(runtime_path(REPO,run,'aligned-hourly').read_text());seq=json.loads(runtime_path(REPO,run,'sequences').read_text())
    p(f'Shared aligned-hourly preparation took {prep["phases_seconds"]["processing_seconds"]:.2f} seconds; shared LSTM sequence generation took {seq["phases_seconds"]["processing_seconds"]:.2f} seconds. These precede the per-model preparation entries. LSTM preparation includes normalization and input readiness, not regenerating shared sequences. Context preparation also fits static encoding on training IDs.')
    p('Full-run RF fit reports the selected configuration only; total tuning and validation time is retained in the runtime CSV. LSTM fit includes validation during executed epochs. Prediction includes test metrics and, for LSTM, Parquet export; pure model-call times are separately recorded. Validation forecast export is a separate phase. RF and LSTM lanes can run concurrently during reproduction. These observations describe the executed workflow, not a controlled universal speed ranking.')
    p('The repeated size-scaling experiment runs after model training completes and uses its own fixed short protocol. Spark startup, OS cache behavior, thread limits, partition counts, source settings and actual package versions are retained in per-stage records. Training and prediction timings do not demonstrate multi-machine speedup.')

    if cluster:
        page('Measured RF computation on the class YARN cluster')
        image('cluster_scaling','Figure 7. Three RF measurements at each cohort size on YARN. Lines show medians and shading spans observed minima and maxima; these are not confidence intervals.')
        table(['Buildings','Preparation median s','Training median s','Prediction median s'],[[int(r['buildings']),*[f'{r[p+"_median"]:.3f}' for p in ['processing_seconds','training_seconds','prediction_seconds']]] for r in cluster['summaries']])
        p(f'Spark {cluster["spark_version"]} with Python {cluster["python_version"]} completed application {cluster["application_id"]}. Scheduler status is SUCCEEDED. Prediction-task records cover all test rows across 16 partitions, with nonempty tasks on '+', '.join(cluster['observed_worker_hosts'])+'. All 12 standalone records agree with evidence.json. The retained 573-building fitted model is included in the evidence archive.')
        p(f'Requested resources were two executors, two cores and 2 GiB per executor, with a 2 GiB driver; dynamic allocation was disabled and default parallelism was four. The separate preprocessing application {cluster["preprocessing_application_id"]} produced 5,019,480 hourly rows across 573 profiles in {cluster["preprocessing_seconds"]:.2f} seconds.')
        p('The benchmark fixes RF at 50 trees and depth eight, July training, seven validation days and seven test days; a ten-building warm-up is excluded. Preparation materializes inputs and prediction materializes a checksum. CSV tables retain medians, IQR and observed ranges. Different Spark/Python versions, resources and machines prevent a controlled local-to-cluster speedup claim. TensorFlow was not trained across YARN workers.')
        p('The source ZIP and 40 source-file hashes match the clean committed revision '+cluster['source_revision'][:12]+'. Requested settings and scheduler aggregate resource use are retained; physical topology and time-resolved container allocations are not independently established. Log aggregation was disabled; successful scheduler status and submission logs are retained. HDFS input identity is a path/count record, without a separate HDFS checksum inventory.')

    page('Annual simulation and regional scope')
    image('monthly_grid',f'Figure {8 if cluster else 7}. Annual context across all 573 profiles, each hypothetically receiving a representative 4 kW system. Monthly bins follow the Colorado calendar.')
    p(f'Annual grid import changes from {annual.grid_import_without_solar_kwh/1000:,.2f} to {annual.grid_import_with_solar_kwh/1000:,.2f} MWh, a {100*(1-annual.grid_import_with_solar_kwh/annual.grid_import_without_solar_kwh):.2f}% reduction. This all-profile scenario is separate from shorter budget-limited portfolios.')
    image('geography',f'Figure {9 if cluster else 8}. Published city/census-place tags for the unweighted simulated cohort. Tags are not household locations or parcel addresses.')
    p('Larimer County is regional context for Fort Collins. The 382 detached profiles do not have verified ownership, roofs or structural suitability. Separate ACS county housing estimates describe contextual housing stock, not population weights for these 2018 simulations.')

    page('Reproduction and class cluster evidence')
    def record_path(name):
        local=run/'reproduction-records'/name
        return local if local.is_file() else REPO/'reproduction-artifacts'/name
    acquisition=record_path('input_acquisition.json')
    if acquisition.exists():
        record=json.loads(acquisition.read_text());p('Source inputs were acquired and verified from the supplied frozen archive, SHA256 '+record['archive_sha256']+'. This does not claim a fresh independent download of the original public datasets. The archive contains interval inputs, metadata and PV cache, without trained models or prepared data.')
    overlay=record_path('source_overlay.json')
    if overlay.exists():p('The fresh local checkout used an explicit implementation overlay retained with its execution records. It is not described as an unmodified published revision. '+('The later class run uses the published clean revision '+cluster['source_revision'][:12]+' with an independently verified source bundle. Subsequent reporting and submission-helper changes are separate from the sources that produced these measurements.' if cluster else 'Commit/publish that source version with the bundle before another team member reruns it.'))
    p('The new environment has separately retained dependency-install reports, package checks, source hashes and stage execution records. Models are trained afresh; independent verification then reloads them and checks matched predictions, metric recalculation, budget arithmetic, paired controls and emissions scaling. Earlier local model replay and unit tests remain different evidence from this full rerun.')
    comparison=record_path('prediction_comparison.json')
    if comparison.exists():
        compared=json.loads(comparison.read_text())
        if len(compared['models'])==6 and {row['model'] for row in compared['models']}=={row['model'] for row in verification['retained_model_replay']['checks']} and all(row['max_absolute_prediction_difference_kwh']==0 for row in compared['models']):
            p('Independent fresh training reproduced all six reference models\' test forecasts exactly: each matched 742,608 targets with maximum absolute prediction difference 0 kWh. This is stronger than saved-weight replay, but remains a same-platform, fixed-seed reproduction rather than evidence of statistical significance or bitwise portability to other hardware.')
    p('The portable report builder and dependency list are tracked under reporting/. The Results app snapshot and this report use the same verified CSV artifacts. Keep the input archive, source overlay/revision, execution logs, fitted models, predictions, CSVs and report together; large inputs and trained outputs are supplied separately from Git.')
    heading('Class YARN execution verified' if cluster else 'YARN execution remains pending')
    if cluster:
        p('The transferred archive retains scheduler status, submission logs, runtime JSON, twelve raw repeat records, worker probes, source ZIP/manifest and a fitted RF model. Verification recalculates the summaries, checks per-repeat target and partition coverage, confirms both worker hosts, and matches all packaged source hashes to the committed revision. Archive/file hashes are retained with the reporting package.')
        p('The first application failed before Spark initialization because an older container Python could not import PySpark. Explicitly selecting /usr/local/python-env/py313/bin/python3 for driver and executors resolved the failure. Failed-attempt logs remain evidence of troubleshooting, not successful timings. The distributed RF case now supplies the cluster execution evidence; it does not demonstrate distributed TensorFlow training or controlled speedup.')
    else:
        p('Follow docs/CLUSTER_RUN.md after SSH/HDFS access. Retain actual YARN application status, worker observations, resources, source manifest and measured repeats before completing the cluster claim.')

    page('Sources and interpretation boundaries')
    for text in ['Demand and metadata: ResStock AMY 2018 Release 2 baseline, original acquisition paths and transformations in docs/DATA.md; https://data.openei.org/submissions/4520. Simulated records, not actual property addresses.',
        'Solar: four-location representative Fort Collins PVWatts profile, 4 kW reference, typical-year weather mapped to 2018. The key-free cache and source parameters are preserved with input hashes.',
        'Cost: Fu, Feldman and Margolis (2018), U.S. Solar Photovoltaic System Cost Benchmark Q1 2018, NREL/PR-6A20-72133. $2.70/W times 4,000 W gives the historical $10,800 research assumption; https://docs.nlr.gov/docs/fy19osti/72133.pdf.',
        'Emissions: EPA eGRID2018 RMPA non-baseload CO2, 1,542.6 lb/MWh converted to about 0.6997 kg/kWh. Constant regional proxy, not hourly marginal emissions. ACS county housing data provide separate contextual geography/year.',
        'Protocol: configs/context-reproduction-v2.json and the retained evaluation/protocol.json. Actual execution: execution.json, runtime/, logs/, verification.json and reproducibility/ in the study directory. Cluster workflow: docs/CLUSTER_RUN.md.',
        'The original proposal and historical results are preserved as context. This fresh-environment/context study is separate from the original aligned run. No results are pooled as independent replicates or selected for publication based on favorable test performance.']:p(text)
    p('Observed errors and modeled held-out benefits do not establish statistical significance, causal effects, countywide population totals, measured carbon savings, lifetime returns or real-property feasibility. Batteries, detailed roofs and genetic algorithms remain secondary proposal goals.')
    doc.core_properties.title=title;doc.core_properties.author='Reese Edens; Calvin Edlund; Kaleb Flowers; Aidan Palmer'
    for element in [doc.element,doc.styles.element]:
        for border in list(element.iter(qn('w:pBdr'))):border.getparent().remove(border)
    doc.save(out/'report.docx')
    def footer(canvas,document):
        canvas.setFont('Helvetica',8);canvas.drawRightString(569,24,'Page '+str(document.page))
    SimpleDocTemplate(str(out/'report.pdf'),pagesize=letter,leftMargin=43,rightMargin=43,topMargin=38,bottomMargin=38,title=title).build(story,onFirstPage=footer,onLaterPages=footer)
    completion=[Paragraph('Proposal completion and cluster handoff',styles['Title'])]
    completion_text=[]
    def note(text):
        completion.append(Paragraph(escape(text),styles['Copy']));completion_text.append(text)
    note(f'The fresh local workflow rebuilds inputs, fits all {len(verification["retained_model_replay"]["checks"])} model variants, evaluates the common test set, rebuilds allocation/scaling evidence, reloads the models, and generates the app and report. The source is an explicit implementation overlay on a fresh checkout. '+('The later class YARN run uses a clean published revision and a separately verified source bundle.' if cluster else 'Publish those changes before the class SSH clone.'))
    note(f'Forecasting uses 573 simulated profiles and 742,608 common held-out targets per method. Allocation uses 382 detached candidates and {len(allocations)} cases. The original $15,000/$20,000 budgets are retained; $54,000 is an additional five-home reference at the historical $10,800 system-cost assumption.')
    note('README cleanup makes the aligned results primary, labels the 728,856-target logs as historical, supplies environment/input/run commands, and distinguishes local evidence from the separately measured class cluster case. Portable report code and dependencies are included under reporting/.')
    if 'lstm-context' in accuracy.index:
        c=accuracy.loc['lstm-context'];note(f'The added LSTM context model combines demand/temperature history, floor area, heating fuel and known target calendar. It scores MAE {c.mae_kwh:.6f} and RMSE {c.rmse_kwh:.6f} kWh. The input-family commitment is implemented; the observed accuracy is reported even though it does not improve the temperature LSTM.')
    note('Independent prediction comparisons and saved-model replay are retained as different checks. Inspect reproduction-artifacts/prediction_comparison.json for the fresh-training comparison. Same-platform, fixed-seed reproducibility does not establish statistical significance or guaranteed bitwise portability.')
    note('The local repeated scaling protocol contains three measurements at four nested sizes for RF and LSTM. Its fixed short models differ from full accuracy tuning. No local runtime is labeled as multi-machine speedup.')
    completion.append(PageBreak());completion.append(Paragraph('Cluster evidence and final submission checks' if cluster else 'What to do after SSH and HDFS access',styles['Heading1']))
    remaining=[
        '1. Commit and publish the new source changes, then clone that revision on the class SSH host. Keep the recorded source revision and source-bundle manifest with the run.',
        '2. Transfer frozen-inputs.tar and its checksum, import with scripts/reproduction_bundle.py, and retain the acquisition log. Use the class environment; do not copy the macOS virtual environment to Linux.',
        '3. Follow docs/CLUSTER_RUN.md to upload interval files to HDFS, package the Python sources and submit preprocessing plus the fixed RF case through YARN. Use the class queue and supported Spark/Python/Java versions.',
        '4. Retain actual YARN application status/logs, observed worker hosts, resources, source/input hashes and the raw repeat measurements. The default evidence check requires at least two measured worker hostnames. A single-machine exercise must be identified as such.',
        '5. Download the cluster evidence and add its measured results to the report. Complete team review of figures, assumptions and citations, and rehearse the application demonstration.',
        'The proposal cluster requirement remains pending until the class job has actually run and its evidence is reviewed. A prepared submission package, HDFS path or local Spark run does not close it. Batteries, detailed roofs and genetic algorithms remain secondary proposal goals.'
    ]
    if cluster:
        remaining=[
            f'Class preprocessing {cluster["preprocessing_application_id"]} and RF benchmark {cluster["application_id"]} both finished with SUCCEEDED. Preprocessing covered 5,019,480 hourly rows and 573 profiles in {cluster["preprocessing_seconds"]:.2f} seconds. Twelve RF repeat records and task-worker hosts Montgomery and Phoenix have been independently checked.',
            'Source verification matches the source ZIP and all 40 source-file hashes to the clean published revision '+cluster['source_revision'][:12]+'. The 573-building fitted model and scheduler status/submission logs are retained. The initial Python import failure and interpreter correction remain separate troubleshooting records.',
            'This satisfies the measured distributed RF execution case. TensorFlow training remains local CPU. Distinct task hostnames do not independently establish physical topology; requested resources and aggregate scheduler usage are not a time-resolved allocation trace. Successful driver/executor logs are not included because log aggregation was disabled. No separate HDFS input checksum inventory is supplied.',
            'Final team tasks are to review figures, assumptions and citations; retain the matching input/evidence archives; publish the subsequent reporting and Python-selection fixes; and rehearse the app demonstration. Do not rerun successful jobs solely to replace the recorded evidence.',
            'More seeds, physical PV reruns, hourly marginal emissions, batteries, detailed roofs and genetic algorithms remain robustness or secondary goals. Local/cluster time ratios are not controlled speedup estimates.'
        ]
    for text in remaining:note(text)
    SimpleDocTemplate(str(out/'proposal_completion.pdf'),pagesize=letter,leftMargin=43,rightMargin=43,topMargin=38,bottomMargin=38,title='Proposal completion and cluster handoff').build(completion,onFirstPage=footer,onLaterPages=footer)
    (out/'proposal_completion.txt').write_text('\n\n'.join(completion_text))
    (out/'report.txt').write_text('\n\n'.join(plain))
    (out/'report_manifest.json').write_text(json.dumps(dict(study_root=str(run),verification=verification,protocol=protocol,cluster=cluster,figures=9 if cluster else 8,created_at_utc=datetime.now(timezone.utc).isoformat()),indent=2))
    print('Built portable Word/PDF reports and supporting figures/tables in',out)


if __name__=='__main__':main()
