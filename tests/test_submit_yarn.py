import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from scripts import submit_yarn


class YarnPythonTest(unittest.TestCase):
    def test_both_stages_pin_driver_and_workers_with_default_or_override(self):
        for stage in ('hourly', 'benchmark'):
            for executable in (None, '/usr/local/python/3.13.5/bin/python3'):
                with self.subTest(stage=stage, executable=executable), tempfile.TemporaryDirectory() as directory:
                    bundle = Path(directory)
                    for name in ('solaropt-code.zip', 'source_manifest.json'):
                        (bundle / name).touch()
                    arguments = ['submit_yarn.py', stage, '--input', '/input', '--output', '/output', '--bundle', directory]
                    if executable:
                        arguments += ['--python', executable]
                    with patch.object(sys, 'argv', arguments), patch.object(submit_yarn.subprocess, 'check_output', return_value='revision\n'), patch.object(submit_yarn.subprocess, 'run') as run, contextlib.redirect_stdout(io.StringIO()):
                        submit_yarn.main()
                    command = run.call_args.args[0]
                    configuration = [command[i + 1] for i, value in enumerate(command) if value == '--conf']
                    for key in ('spark.pyspark.python', 'spark.pyspark.driver.python', 'spark.yarn.appMasterEnv.PYSPARK_PYTHON', 'spark.executorEnv.PYSPARK_PYTHON'):
                        self.assertIn(key + '=' + (executable or sys.executable), configuration)
                    self.assertEqual(command[command.index('--master') + 1], 'yarn')
                    self.assertEqual(command[command.index('--deploy-mode') + 1], 'cluster')
                    run.assert_called_once()
                    self.assertTrue(run.call_args.kwargs["check"])
                    self.assertIn("env", run.call_args.kwargs)

    def test_personal_profile_routes_filesystem_and_conf_with_cli_override(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            for name in ['solaropt-code.zip', 'source_manifest.json']: (base / name).touch()
            conf = base / 'my-hadoop'; conf.mkdir()
            yarn = base / 'my-yarn'; yarn.mkdir()
            profile = base / 'cluster.json'
            profile.write_text(json.dumps(dict(hadoop_conf_dir=str(conf), yarn_conf_dir=str(yarn), filesystem='hdfs://teammate-namenode:9020', queue='team-queue', executors=3, executor_cores=1, executor_memory='3g', driver_memory='1g', python='/shared/python/bin/python3')))
            argv = ['submit_yarn.py', 'hourly', '--input', '/user/teammate/intervals', '--output', '/user/teammate/hourly', '--bundle', directory, '--cluster-config', str(profile), '--executors', '4']
            with patch.object(sys, 'argv', argv), patch.object(submit_yarn.subprocess, 'check_output', return_value='revision'), patch.object(submit_yarn.subprocess, 'run') as run, contextlib.redirect_stdout(io.StringIO()): submit_yarn.main()
            command = run.call_args.args[0]
            self.assertEqual(command[command.index('--num-executors') + 1], '4')
            self.assertEqual(command[command.index('--queue') + 1], 'team-queue')
            self.assertIn('spark.hadoop.fs.defaultFS=hdfs://teammate-namenode:9020', command)
            self.assertIn('hdfs://teammate-namenode:9020/user/teammate/hourly-runtime.json', command)
            self.assertEqual(run.call_args.kwargs['env']['HADOOP_CONF_DIR'], str(conf.resolve()))
            self.assertEqual(run.call_args.kwargs['env']['YARN_CONF_DIR'], str(yarn.resolve()))

    def test_dry_run_preserves_existing_cluster_environment_without_submission(self):
        with tempfile.TemporaryDirectory() as directory:
            for name in ['solaropt-code.zip', 'source_manifest.json']: (Path(directory) / name).touch()
            argv = ['submit_yarn.py', 'hourly', '--input', '/in', '--output', '/out', '--bundle', directory, '--dry-run']
            output = io.StringIO()
            with patch.dict(os.environ, {'HADOOP_CONF_DIR': directory}), patch.object(sys, 'argv', argv), patch.object(submit_yarn.subprocess, 'check_output', return_value='revision'), patch.object(submit_yarn.subprocess, 'run') as run, contextlib.redirect_stdout(output): submit_yarn.main()
            run.assert_not_called()
            self.assertIn(directory, output.getvalue())
            self.assertNotIn('cs.colostate.edu', output.getvalue())

    def test_distributed_paths_preserve_explicit_authority_and_reject_local_paths(self):
        self.assertEqual(submit_yarn.distributed_path('viewfs://team/data', 'hdfs://other:8020'), 'viewfs://team/data')
        self.assertEqual(submit_yarn.distributed_path('/user/me/data'), '/user/me/data')
        for value in ['relative/path', 'file:///tmp/data']:
            with self.assertRaises(ValueError): submit_yarn.distributed_path(value)


if __name__ == '__main__':
    unittest.main()
