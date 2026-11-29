import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from scripts.ingest_cluster_evidence import validate_bundle


class ClusterEvidenceTest(unittest.TestCase):
    def fixture(self, base):
        root = base / 'class-cluster'
        run = root / 'rf-scaling-python313'
        (run / 'measurements').mkdir(parents=True)
        source = base / 'yarn-source'; source.mkdir()
        code = b'print("fixture")\n'
        with zipfile.ZipFile(source / 'solaropt-code.zip', 'w') as archive:
            archive.writestr('scripts/job.py', code); archive.writestr('job.py', code)
        manifest = dict(git_head='revision', worktree_changes=[], source_files=[dict(path='scripts/job.py', sha256=hashlib.sha256(code).hexdigest())], code_zip_sha256=hashlib.sha256((source / 'solaropt-code.zip').read_bytes()).hexdigest())
        for path in [root / 'source_manifest.json', source / 'source_manifest.json']:
            path.write_text(json.dumps(manifest))
        hourly = dict(git_head='revision', environment=dict(master='yarn', python='3.13.5'), configuration=dict(rows=5019480, buildings=573, output='/hourly'), phases_seconds=dict(processing_seconds=23.6))
        (root / 'hourly-success-runtime.json').write_text(json.dumps(hourly))
        for filename, application in [('rf-success-status.txt', 'application-test'), ('hourly-success-status.txt', 'application_1790359980575_0002')]:
            (root / filename).write_text('Application-Id : ' + application + '\nFinal-State : SUCCEEDED\n')
        records = []
        for size in [50, 150, 300, 573]:
            for repeat in [1, 2, 3]:
                count = size * 7 * 24
                row = dict(model='rf', repeat=repeat, buildings=size, training_targets=size * 31 * 24, test_targets=count, processing_seconds=float(repeat), training_seconds=float(repeat * 2), prediction_seconds=float(repeat / 10), prediction_checksum=123., partitions=16, workers=[dict(host='a' if i % 2 else 'b', partition=i, pid=i + 1, rows=count // 16 + (i < count % 16)) for i in range(16)])
                records.append(row)
                (run / 'measurements' / f'r{repeat}-n{size}.json').write_text(json.dumps(row))
        evidence = dict(master='yarn', status='passed', source_revision='revision', settings=dict(seed=42, rf_trees=50, rf_depth=8, repeats=3, sizes=[50, 150, 300, 573]), input='/hourly', measurements=records, observed_worker_hosts=['a', 'b'], application_id='application-test', spark_version='4.1.1', resource_configuration={}, default_parallelism=4)
        (run / 'evidence.json').write_text(json.dumps(evidence))
        for part in ['metadata', 'data', 'treesMetadata']:
            path = run / 'rf-573-model' / part; path.mkdir(parents=True); (path / 'part-00000').touch()
        return run, evidence

    def test_verified_repeats_recalculate_medians_and_iqr(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory); self.fixture(base)
            result, records = validate_bundle(base)
            self.assertEqual(result['status'], 'passed')
            self.assertEqual(len(records), 12)
            self.assertEqual(result['summaries'][0]['training_seconds_median'], 4.)
            self.assertEqual(result['summaries'][0]['training_seconds_iqr'], 2.)

    def test_other_run_names_application_ids_and_worker_hosts_are_portable(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory); run, evidence = self.fixture(base)
            run = run.rename(run.parent / 'teammate-rf')
            evidence['application_id'] = 'application_teammate_9001'
            evidence['observed_worker_hosts'] = ['teammate-worker-a', 'teammate-worker-b']
            for row in evidence['measurements']:
                for worker in row['workers']: worker['host'] = 'teammate-worker-a' if worker['host'] == 'a' else 'teammate-worker-b'
                (run / 'measurements' / f'r{row["repeat"]}-n{row["buildings"]}.json').write_text(json.dumps(row))
            (run / 'evidence.json').write_text(json.dumps(evidence))
            root = run.parent
            (root / 'rf-success-status.txt').write_text('Application-Id : application_teammate_9001\nFinal-State : SUCCEEDED')
            (root / 'hourly-success-status.txt').write_text('Application-Id : application_teammate_9000\nFinal-State : SUCCEEDED')
            result, _ = validate_bundle(base)
            self.assertEqual(result['preprocessing_application_id'], 'application_teammate_9000')
            self.assertEqual(result['observed_worker_hosts'], ['teammate-worker-a', 'teammate-worker-b'])
            (root / 'second-run/measurements').mkdir(parents=True)
            (root / 'second-run/evidence.json').write_text('{}')
            with self.assertRaisesRegex(ValueError, 'select it'): validate_bundle(base)
            self.assertEqual(validate_bundle(base, run_name='teammate-rf')[0]['application_id'], 'application_teammate_9001')

    def test_corrupt_package_and_incomplete_worker_coverage_are_rejected(self):
        for corruption in ['source', 'rows', 'duplicate']:
            with self.subTest(corruption=corruption), tempfile.TemporaryDirectory() as directory:
                base = Path(directory); run, evidence = self.fixture(base)
                if corruption == 'source':
                    (base / 'yarn-source/solaropt-code.zip').write_bytes(b'changed')
                else:
                    if corruption == 'rows': evidence['measurements'][0]['workers'][0]['rows'] += 1
                    else: evidence['measurements'][-1] = evidence['measurements'][0]
                    (run / 'evidence.json').write_text(json.dumps(evidence))
                    if corruption == 'rows': (run / 'measurements/r1-n50.json').write_text(json.dumps(evidence['measurements'][0]))
                with self.assertRaises(ValueError): validate_bundle(base)


if __name__ == '__main__':
    unittest.main()
