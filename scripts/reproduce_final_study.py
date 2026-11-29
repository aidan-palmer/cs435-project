"""Rebuild source inputs, train, evaluate and publish a study in an isolated checkout."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Lock
import time


def artifact_ready(path):
    path=Path(path)
    return path.exists() and (path.name!='_SUCCESS' or any(path.parent.rglob('*.parquet')))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage',choices=['prepare','train','evaluate','scaling','verify','dashboard','report','all'],default='all')
    parser.add_argument('--resume',action='store_true')
    parser.add_argument('--study-root',type=Path,default=Path('outputs/final-study-v1'))
    parser.add_argument('--metadata',type=Path,default=Path('data/raw/resstock/metadata.csv'))
    parser.add_argument('--raw',type=Path,default=Path('data/raw/resstock/intervals'))
    parser.add_argument('--config',type=Path,default=Path('configs/context-reproduction-v2.json'))
    parser.add_argument('--no-context',action='store_true',help='Reproduce the original five-variant design without the additional context LSTM')
    parser.add_argument('--serial-training',action='store_true',help='Run RF and LSTM lanes sequentially')
    args=parser.parse_args();repo=Path(__file__).resolve().parents[1]
    os.chdir(repo);root=args.study_root.resolve();logs=root/'logs';logs.mkdir(parents=True,exist_ok=True)
    runtime=root/'runtime';runtime.mkdir(exist_ok=True)
    aligned=repo/'data/processed/aligned-hourly-2018-v1';sequence=repo/'data/processed/final-study-v1/sequences'
    environment=os.environ.copy();environment.update(SPARK_LOCAL_IP='127.0.0.1',PYTHONUNBUFFERED='1',
        PYSPARK_PYTHON=sys.executable,PYSPARK_DRIVER_PYTHON=sys.executable,
        TF_NUM_INTRAOP_THREADS='2',TF_NUM_INTEROP_THREADS='1',
        PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 4g --conf spark.sql.shuffle.partitions=16 --conf spark.ui.showConsoleProgress=false pyspark-shell')
    events=json.loads((root/'execution.json').read_text())['events'] if (root/'execution.json').exists() else []
    lock=Lock()
    def ready(path):
        return artifact_ready(path)
    def quarantine_checkout_markers(path):
        if path.is_dir() and not any(path.glob('*.parquet')):
            files=list(path.iterdir())
            if files and all(p.is_file() and (p.name=='_SUCCESS' or (p.name.startswith('.') and p.name.endswith('.crc'))) for p in files):
                archive=root/'checkout-placeholders'/path.name;archive.parent.mkdir(exist_ok=True)
                path.rename(archive)
                print('Archived checkout markers without data: '+str(path),flush=True)
    def run(name,command,complete):
        complete=[Path(p) for p in complete]
        if args.resume and all(ready(p) for p in complete):
            print('Retaining complete '+name,flush=True)
            with lock:
                events.append(dict(stage=name,status='passed',mode='validated retained artifacts',command=[sys.executable,*map(str,command)]))
                (root/'execution.json').write_text(json.dumps(dict(study_root=str(root),events=events),indent=2))
            return
        print('Running '+name,flush=True);started=time.perf_counter()
        record=dict(stage=name,command=[sys.executable,*map(str,command)],started_at_utc=datetime.now(timezone.utc).isoformat(),
            source_sha256={str(p.relative_to(repo)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((repo/'scripts').glob('*.py'))})
        log_path=logs/(name+'.log')
        if log_path.exists():log_path.rename(logs/(name+'-attempt-'+str(sum(e['stage']==name for e in events))+'.log'))
        with log_path.open('w') as stream:
            result=subprocess.run(record['command'],cwd=repo,env=environment,stdout=stream,stderr=subprocess.STDOUT)
        record.update(seconds=time.perf_counter()-started,returncode=result.returncode,status='passed' if result.returncode==0 and all(ready(p) for p in complete) else 'failed')
        with lock:
            events.append(record);(root/'execution.json').write_text(json.dumps(dict(study_root=str(root),events=events),indent=2))
        if record['status']!='passed':raise RuntimeError('Stage failed: '+name+'; inspect '+str(logs/(name+'.log')))
    if args.stage in ['all','prepare']:
        for path in [repo/'data/processed/resstock-pvwatts-2018',repo/'data/processed/grid-import-2018']:quarantine_checkout_markers(path)
        run('aligned-hourly',['scripts/build_model_features.py',args.raw,aligned,'--runtime-output',runtime/'aligned-hourly.json'],[aligned/'_SUCCESS',runtime/'aligned-hourly.json'])
        hourly=repo/'data/processed/source-hourly-2018'
        run('source-hourly',['scripts/resstock_pilot.py',args.raw,hourly,'--metadata',args.metadata,'--all-larimer','--test-start','2018-10-01'],[hourly/'_SUCCESS'])
        solar=repo/'data/processed/pvwatts/fort-collins-rooftop-hourly-api.csv'
        run('pvwatts',['scripts/build_pvwatts_profile.py','--from-api','--cache-dir','data/raw/pvwatts/cache','--output',solar],[solar])
        joined=repo/'data/processed/resstock-pvwatts-2018'
        run('join',['scripts/join_resstock_pvwatts.py',hourly,solar,joined],[joined/'_SUCCESS'])
        run('simulation',['scripts/simulate_grid_import.py',joined,'data/processed/grid-import-2018'],[repo/'data/processed/grid-import-2018/_SUCCESS'])
        run('alignment-audit',['scripts/audit_time_alignment.py','--aligned',aligned,'--joined',joined,'--raw-example',args.raw/'128-0.parquet','--output',runtime/'time_alignment_audit.json'],[runtime/'time_alignment_audit.json'])
        run('sequences',['scripts/prepare_lstm_data.py',aligned,sequence,'--val-start','2018-09-15','--test-start','2018-11-08','--runtime-output',runtime/'sequences.json'],[sequence/'_SUCCESS',sequence/'_sequence_metadata.json',runtime/'sequences.json'])
    if args.stage in ['all','train']:
        def forests():
            for model,flags in [('rf-temperature',['--use-temperature']),('rf-demand',[]),('rf-housing',['--use-temperature','--use-housing','--metadata',args.metadata])]:
                run(model,['scripts/train_random_forest.py',aligned,root/model,'--val-start','2018-09-15','--test-start','2018-11-08','--runtime-output',runtime/(model+'.json'),*flags,
                    *(['--prepared-features',root/'rf-temperature/features'] if model!='rf-temperature' else [])],[root/model/'metrics.json',root/model/'model',root/model/'validation_predictions/_SUCCESS',root/model/'predictions/_SUCCESS',runtime/(model+'.json')])
        def networks():
            variants=[('lstm-demand',[]),('lstm-temperature',['--use-temperature'])]
            if not args.no_context:variants.append(('lstm-context',['--use-temperature','--context-metadata',args.metadata]))
            for model,flags in variants:
                run(model,['scripts/train_lstm.py',sequence,root/model,'--runtime-output',runtime/(model+'.json'),*flags],[root/model/'metrics.json',root/model/'model.keras',root/model/'validation_predictions.parquet',root/model/'predictions.parquet',runtime/(model+'.json')])
        if args.serial_training:forests();networks()
        else:
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs=[pool.submit(forests),pool.submit(networks)]
                for job in jobs:job.result()
    if args.stage in ['all','evaluate']:
        run('evaluation',['scripts/final_allocation.py','--study-root',root,'--metadata',args.metadata,'--config',args.config,'--output',root/'evaluation'],[root/'evaluation/protocol.json'])
    if args.stage in ['all','scaling']:
        run('scaling',['scripts/benchmark_scaling.py','--output',root/'scaling'],[root/'scaling/summary.csv',root/'scaling/protocol.json'])
    if args.stage in ['all','verify']:
        run('verification',['scripts/verify_final_study.py','--study-root',root,'--metadata',args.metadata],[root/'verification.json'])
    if args.stage in ['all','dashboard']:
        run('dashboard',['scripts/build_results_dashboard.py','--study-root',root],[repo/'data/processed/dashboard-results/results.json'])
    if args.stage in ['all','report']:
        run('report',['reporting/build_report.py','--study-root',root,'--output',root/'report'],[root/'report/report.docx',root/'report/report.pdf'])
    models=['rf-demand','rf-temperature','rf-housing','lstm-demand','lstm-temperature']+([] if args.no_context else ['lstm-context'])
    required=[root/model/'metrics.json' for model in models]+[root/'evaluation/protocol.json',root/'scaling/summary.csv',root/'verification.json',root/'report/report.docx',root/'report/report.pdf',repo/'data/processed/dashboard-results/results.json',runtime/'time_alignment_audit.json',repo/'reproduction-artifacts/input_acquisition.json']
    if all(path.exists() for path in required):
        result=dict(status='local end-to-end reproduction passed',completed_at_utc=datetime.now(timezone.utc).isoformat(),
            fitted_variants=models,source_scope='Fresh checkout plus explicit implementation overlay' if (repo/'reproduction-artifacts/source_overlay.json').exists() else 'Checkout source; inspect recorded revision/worktree',
            input_acquisition='Hashed frozen input archive; no prepared data or fitted models imported',
            environment_install_record=(repo/'reproduction-artifacts/dependency-install.json').exists(),
            cluster_execution='Pending actual class Spark/YARN submission and evidence review',
            evidence='execution.json, runtime/, verification.json, model files, predictions, dashboard and report; failed attempts retained')
        (root/'reproduction_status.json').write_text(json.dumps(result,indent=2))
    print('Requested stages completed',flush=True)


if __name__=='__main__':main()
