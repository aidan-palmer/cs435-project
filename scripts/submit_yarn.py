"""Submit the project hourly job or measured RF case from the class SSH host."""
import argparse
from pathlib import Path
import shutil
import subprocess
import sys


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage',choices=['hourly','benchmark'])
    parser.add_argument('--input',required=True,help='HDFS interval directory (hourly) or aligned directory (benchmark)')
    parser.add_argument('--output',required=True,help='New HDFS output path')
    parser.add_argument('--bundle',type=Path,required=True,help='Output of package_yarn_job.py')
    parser.add_argument('--queue',default='default');parser.add_argument('--executors',type=int,default=2)
    parser.add_argument('--executor-cores',type=int,default=2);parser.add_argument('--executor-memory',default='2g')
    parser.add_argument('--minimum-worker-hosts',type=int,default=2)
    parser.add_argument('--spark-submit',default='spark-submit')
    parser.add_argument('--event-log-dir',help='Optional pre-created HDFS event-log directory supported by the class setup')
    args=parser.parse_args();repo=Path(__file__).resolve().parents[1]
    source_revision=subprocess.check_output(['git','rev-parse','HEAD'],cwd=repo,text=True).strip()
    archive=args.bundle.resolve()/'solaropt-code.zip';manifest=args.bundle.resolve()/'source_manifest.json'
    if not archive.is_file() or not manifest.is_file():parser.error('Build the source bundle first')
    command=[args.spark_submit,'--master','yarn','--deploy-mode','cluster','--queue',args.queue,
        '--num-executors',str(args.executors),'--executor-cores',str(args.executor_cores),'--executor-memory',args.executor_memory,
        '--driver-memory','2g','--conf','spark.dynamicAllocation.enabled=false',
        '--conf','spark.sql.shuffle.partitions=16',
        '--conf','spark.yarn.appMasterEnv.SOLAR_SOURCE_REVISION='+source_revision,
        '--py-files',str(archive),'--files',str(manifest)]
    if args.event_log_dir:command += ['--conf','spark.eventLog.enabled=true','--conf','spark.eventLog.dir='+args.event_log_dir]
    runtime_output=('hdfs://'+args.output if args.output.startswith('/') else args.output)+'-runtime.json'
    if args.stage=='hourly':command += [str(repo/'scripts/build_model_features.py'),args.input,args.output,'--runtime-output',runtime_output]
    else:command += [str(repo/'scripts/cluster_benchmark.py'),'--input',args.input,'--output',args.output,
        '--minimum-worker-hosts',str(args.minimum_worker_hosts),'--source-revision',source_revision]
    print('Submitting',args.stage,'to class YARN; retain stdout/application ID and YARN logs',flush=True)
    subprocess.run(command,check=True)


if __name__=='__main__':main()
