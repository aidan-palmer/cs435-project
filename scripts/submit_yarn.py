"""Submit to the caller's Hadoop/YARN cluster using its own client configuration."""
import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from urllib.parse import urlsplit

DEFAULTS = dict(queue='default', executors=2, executor_cores=2, executor_memory='2g',
                driver_memory='2g', minimum_worker_hosts=2, spark_submit='spark-submit',
                python=None, hadoop_conf_dir=None, yarn_conf_dir=None, filesystem=None,
                event_log_dir=None)


def distributed_path(value, filesystem=None):
    parsed = urlsplit(value)
    if parsed.scheme:
        if parsed.scheme not in ('hdfs', 'viewfs') or not parsed.path.startswith('/'):
            raise ValueError('Use an absolute HDFS/viewfs path or URI: ' + value)
        return value
    if not value.startswith('/'):
        raise ValueError('Use an absolute path in your distributed filesystem: ' + value)
    return filesystem.rstrip('/') + value if filesystem else value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage', choices=['hourly', 'benchmark'])
    parser.add_argument('--input', required=True, help='Your HDFS interval directory (hourly) or aligned directory (benchmark)')
    parser.add_argument('--output', required=True, help='New directory in your distributed filesystem')
    parser.add_argument('--bundle', type=Path, required=True, help='Output of package_yarn_job.py')
    parser.add_argument('--cluster-config', type=Path, help='Optional personal JSON profile; CLI settings override the profile')
    for name in ['queue', 'executor-memory', 'driver-memory', 'spark-submit', 'event-log-dir']:
        parser.add_argument('--' + name)
    for name in ['executors', 'executor-cores', 'minimum-worker-hosts']:
        parser.add_argument('--' + name, type=int)
    parser.add_argument('--python', help='Python 3.10+ executable at the same path on driver and every worker; default: this interpreter')
    parser.add_argument('--hadoop-conf-dir', help='Your cluster client XML directory; otherwise inherit HADOOP_CONF_DIR')
    parser.add_argument('--yarn-conf-dir', help='Your cluster YARN XML directory; otherwise inherit YARN_CONF_DIR')
    parser.add_argument('--filesystem', help='Optional default filesystem override, e.g. hdfs://your-namenode:8020 or hdfs://your-nameservice')
    parser.add_argument('--dry-run', action='store_true', help='Print configuration and command without submitting a job')
    args = parser.parse_args()
    settings = dict(DEFAULTS)
    if args.cluster_config:
        try:
            profile = json.loads(args.cluster_config.read_text())
        except (OSError, ValueError) as error:
            parser.error('Cannot read cluster profile: ' + str(error))
        if not isinstance(profile, dict) or set(profile) - set(DEFAULTS):
            parser.error('Profile must be an object with supported keys: ' + ', '.join(DEFAULTS))
        settings.update({key: value for key, value in profile.items() if value is not None})
    settings.update({key: getattr(args, key) for key in DEFAULTS if getattr(args, key) is not None})
    settings['python'] = settings['python'] or sys.executable
    for key in ['executors', 'executor_cores', 'minimum_worker_hosts']:
        if type(settings[key]) is not int or settings[key] < 1:
            parser.error(key + ' must be a positive integer')
    for key in set(DEFAULTS) - {'executors', 'executor_cores', 'minimum_worker_hosts'}:
        if settings[key] is not None and (not isinstance(settings[key], str) or not settings[key].strip()):
            parser.error(key + ' must be a nonempty string or null')
    environment = os.environ.copy()
    for key, variable in [('hadoop_conf_dir', 'HADOOP_CONF_DIR'), ('yarn_conf_dir', 'YARN_CONF_DIR')]:
        value = settings[key] or environment.get(variable)
        if value:
            path = Path(os.path.expandvars(value)).expanduser().resolve()
            if not path.is_dir(): parser.error(variable + ' is not a directory: ' + str(path))
            environment[variable] = str(path)
    filesystem = settings['filesystem']
    if filesystem:
        parsed = urlsplit(filesystem)
        if parsed.scheme not in ('hdfs', 'viewfs') or not parsed.netloc or parsed.path not in ('', '/') or parsed.query or parsed.fragment:
            parser.error('--filesystem must be an HDFS/viewfs authority URI, without a data path')
    try:
        input_path = distributed_path(args.input, filesystem)
        output_path = distributed_path(args.output, filesystem)
    except ValueError as error:
        parser.error(str(error))
    repo = Path(__file__).resolve().parents[1]
    source_revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    archive = args.bundle.resolve() / 'solaropt-code.zip'
    manifest = args.bundle.resolve() / 'source_manifest.json'
    if not archive.is_file() or not manifest.is_file(): parser.error('Build the source bundle first')
    command = [settings['spark_submit'], '--master', 'yarn', '--deploy-mode', 'cluster', '--queue', settings['queue'],
               '--num-executors', str(settings['executors']), '--executor-cores', str(settings['executor_cores']),
               '--executor-memory', settings['executor_memory'], '--driver-memory', settings['driver_memory']]
    configuration = {'spark.dynamicAllocation.enabled': 'false', 'spark.sql.shuffle.partitions': '16',
                     'spark.pyspark.python': settings['python'], 'spark.pyspark.driver.python': settings['python'],
                     'spark.yarn.appMasterEnv.PYSPARK_PYTHON': settings['python'],
                     'spark.executorEnv.PYSPARK_PYTHON': settings['python'],
                     'spark.yarn.appMasterEnv.SOLAR_SOURCE_REVISION': source_revision}
    if filesystem: configuration['spark.hadoop.fs.defaultFS'] = filesystem
    if settings['event_log_dir']:
        try: configuration['spark.eventLog.dir'] = distributed_path(settings['event_log_dir'], filesystem)
        except ValueError as error: parser.error(str(error))
        configuration['spark.eventLog.enabled'] = 'true'
    for key, value in configuration.items(): command += ['--conf', key + '=' + value]
    command += ['--py-files', str(archive), '--files', str(manifest)]
    if args.stage == 'hourly':
        command += [str(repo / 'scripts/build_model_features.py'), input_path, output_path, '--runtime-output', output_path + '-runtime.json']
    else:
        command += [str(repo / 'scripts/cluster_benchmark.py'), '--input', input_path, '--output', output_path,
                    '--minimum-worker-hosts', str(settings['minimum_worker_hosts']), '--source-revision', source_revision]
    print('HADOOP_CONF_DIR:', environment.get('HADOOP_CONF_DIR', '(inherited Spark/Hadoop defaults)'), flush=True)
    print('YARN_CONF_DIR:', environment.get('YARN_CONF_DIR', '(inherited Spark/Hadoop defaults)'), flush=True)
    print('YARN driver and worker Python:', settings['python'], flush=True)
    print('Command:', shlex.join(command), flush=True)
    if args.dry_run:
        print('Dry run: no job submitted; remote connectivity and worker Python not tested.', flush=True)
        return
    print('Submitting to your configured YARN cluster; retain application ID and logs.', flush=True)
    subprocess.run(command, check=True, env=environment)


if __name__ == '__main__':
    main()
