"""Record measured phase times with configuration and local environment."""
import json
import hashlib
from importlib import metadata
import os
from pathlib import Path
import platform
import subprocess
import sys
from datetime import datetime, timezone


def save_runtime(path, phases, configuration, spark=None):
    repo=Path(__file__).resolve().parents[1]
    try:revision=subprocess.check_output(['git','rev-parse','HEAD'],cwd=repo,text=True,stderr=subprocess.DEVNULL).strip()
    except (OSError,subprocess.CalledProcessError):revision=os.environ.get('SOLAR_SOURCE_REVISION','not-available-in-distributed-driver')
    record=dict(recorded_at_utc=datetime.now(timezone.utc).isoformat(),
                phases_seconds=phases,configuration=configuration,
                environment=dict(python=sys.version,platform=platform.platform(),
                                 machine=platform.machine(),logical_cpus=os.cpu_count()),
                git_head=revision,
                scope='One measured local run; no distributed speedup or repeated-run uncertainty established')
    record['code_sha256']={str(p.relative_to(repo)):hashlib.sha256(p.read_bytes()).hexdigest()
                           for p in sorted((repo/'scripts').glob('*.py'))}
    record['environment']['packages']={}
    for package in ['numpy','pandas','pyarrow','pyspark','tensorflow','keras']:
        try:record['environment']['packages'][package]=metadata.version(package)
        except metadata.PackageNotFoundError:pass
    if spark is not None:
        record['environment'].update(spark=spark.version,master=spark.sparkContext.master,
            application_id=spark.sparkContext.applicationId,
            default_parallelism=spark.sparkContext.defaultParallelism,
            shuffle_partitions=spark.conf.get('spark.sql.shuffle.partitions'))
        if spark.sparkContext.master=='yarn':record['scope']='One measured Spark run submitted to YARN; physical topology and repeated-run uncertainty require separate evidence'
        if not record['code_sha256']:
            from pyspark import SparkFiles
            manifest=Path(SparkFiles.get('source_manifest.json'))
            if manifest.is_file():
                package=json.loads(manifest.read_text())
                record['code_sha256']={row['path']:row['sha256'] for row in package['source_files']}
                record['source_zip_sha256']=package['code_zip_sha256']
    if str(path).startswith(('hdfs://','viewfs://')) or (spark is not None and spark.sparkContext.master=='yarn' and str(path).startswith('/')):
        if spark is None:raise ValueError('A Spark session is required for distributed runtime output')
        target=spark._jvm.org.apache.hadoop.fs.Path(str(path))
        fs=target.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(target):raise FileExistsError(str(path))
        fs.mkdirs(target.getParent());stream=fs.create(target,False)
        try:stream.write(bytearray(json.dumps(record,indent=2,allow_nan=False).encode()))
        finally:stream.close()
        return
    out=Path(path);out.parent.mkdir(parents=True,exist_ok=True)
    with out.open('x') as stream:json.dump(record,stream,indent=2,allow_nan=False)
