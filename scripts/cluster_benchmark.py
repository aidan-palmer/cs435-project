"""Run the fixed RF scaling protocol on YARN and retain actual worker evidence."""
import argparse
from datetime import datetime,timezone
import json
import random
import socket
import time

from pyspark.sql import SparkSession,functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from scripts import train_random_forest as rf


def worker_probe(rows):
    import os,socket
    from pyspark import TaskContext
    count=sum(1 for _ in rows)
    yield dict(host=socket.gethostname(),pid=os.getpid(),partition=TaskContext.get().partitionId(),rows=count)


def write_json(spark,path,value):
    target=spark._jvm.org.apache.hadoop.fs.Path(path)
    fs=target.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(target):raise FileExistsError(path)
    fs.mkdirs(target.getParent());stream=fs.create(target,False)
    try:stream.write(bytearray(json.dumps(value,indent=2,allow_nan=False).encode()))
    finally:stream.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',required=True,help='Aligned UTC hourly Parquet in HDFS')
    parser.add_argument('--output',required=True,help='New HDFS run directory')
    parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--sizes',type=int,nargs='+',default=[50,150,300,573])
    parser.add_argument('--minimum-worker-hosts',type=int,default=2)
    parser.add_argument('--source-revision',required=True)
    args=parser.parse_args()
    if args.repeats<1 or args.minimum_worker_hosts<1:parser.error('Counts must be positive')
    spark=SparkSession.builder.appName('SolarOpt measured YARN RF scaling').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone','UTC');spark.conf.set('spark.sql.shuffle.partitions','16')
    spark.conf.set('spark.sql.adaptive.coalescePartitions.enabled','false')
    records=[];hosts=set()
    evidence=dict(recorded_at_utc=datetime.now(timezone.utc).isoformat(),application_id=spark.sparkContext.applicationId,
        spark_version=spark.version,master=spark.sparkContext.master,source_revision=args.source_revision,
        driver_host=socket.gethostname(),input=args.input,settings=dict(seed=42,rf_trees=50,rf_depth=8,repeats=args.repeats,sizes=args.sizes),
        resource_configuration={key:spark.sparkContext.getConf().get(key,'unset') for key in [
            'spark.executor.instances','spark.executor.cores','spark.executor.memory','spark.executor.memoryOverhead',
            'spark.driver.memory','spark.driver.cores','spark.dynamicAllocation.enabled','spark.submit.deployMode','spark.yarn.queue']},
        default_parallelism=spark.sparkContext.defaultParallelism,
        scope='Actual YARN scheduler and worker observations; physical machine topology must be documented separately. No TensorFlow distributed-training claim.')
    try:
        if spark.sparkContext.master!='yarn':raise ValueError('This evidence job requires --master yarn; local mode cannot pass')
        hourly=spark.read.parquet(args.input)
        ids=[str(row[0]) for row in hourly.select('building_id').distinct().collect()]
        ids=sorted(ids,key=int);random.Random(42).shuffle(ids)
        if len(ids)!=573:raise ValueError('Expected all 573 source profiles')
        rf.feature_cols=rf.BASE_FEATURE_COLS+rf.TEMP_FEATURE_COLS
        schedule=[(r,n) for r in range(1,args.repeats+1) for n in args.sizes]
        random.Random(42).shuffle(schedule)
        for repeat,n in [(0,10),*schedule]:
            began=time.perf_counter()
            part=hourly.where(F.col('building_id').cast('string').isin(ids[:n])).where("timestamp >= timestamp('2018-06-24') AND timestamp < timestamp('2018-08-15')")
            features=rf.build_features(part).where("target_timestamp >= timestamp('2018-07-01') AND target_timestamp < timestamp('2018-08-15')")
            ready=VectorAssembler(inputCols=rf.feature_cols,outputCol='features').transform(features).select('features','label','target_timestamp').cache()
            train=ready.where("target_timestamp < timestamp('2018-08-01')")
            val=ready.where("target_timestamp >= timestamp('2018-08-01') AND target_timestamp < timestamp('2018-08-08')")
            test=ready.where("target_timestamp >= timestamp('2018-08-08')")
            counts=(train.count(),val.count(),test.count());processing=time.perf_counter()-began
            if counts!=(n*31*24,n*7*24,n*7*24):raise ValueError('Unexpected benchmark coverage')
            began=time.perf_counter();model=RandomForestRegressor(numTrees=50,maxDepth=8,minInstancesPerNode=5,seed=42).fit(train)
            training=time.perf_counter()-began
            began=time.perf_counter();predicted=model.transform(test).cache()
            checksum=predicted.agg(F.sum('prediction')).first()[0];prediction=time.perf_counter()-began
            workers=predicted.select('prediction').rdd.mapPartitions(worker_probe).collect()
            hosts.update(row['host'] for row in workers if row['rows'])
            if repeat:
                records.append(dict(model='rf',repeat=repeat,buildings=n,training_targets=counts[0],test_targets=counts[2],
                    processing_seconds=processing,training_seconds=training,prediction_seconds=prediction,
                    prediction_checksum=checksum,partitions=ready.rdd.getNumPartitions(),workers=workers))
                write_json(spark,args.output+f'/measurements/r{repeat}-n{n}.json',records[-1])
            if repeat==1 and n==573:model.write().save(args.output+'/rf-573-model')
            predicted.unpersist();ready.unpersist()
            print(json.dumps(dict(repeat=repeat,buildings=n,seconds=training,worker_hosts=sorted(hosts))),flush=True)
        evidence.update(measurements=records,observed_worker_hosts=sorted(hosts),status='passed' if len(hosts)>=args.minimum_worker_hosts else 'insufficient-worker-hosts')
        write_json(spark,args.output+'/evidence.json',evidence)
        if evidence['status']!='passed':raise ValueError('YARN ran, but fewer distinct worker hostnames were observed than requested; retain the record and request resources that span workers')
    finally:spark.stop()


if __name__=='__main__':main()
