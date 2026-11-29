"""Validate transferred class YARN evidence and publish reproducible summaries."""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import re
import statistics
import subprocess
import zipfile

PHASES = ('processing_seconds', 'training_seconds', 'prediction_seconds')


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def percentile(values, fraction):
    values = sorted(values)
    position = (len(values) - 1) * fraction
    lower = int(position)
    return values[lower] + (values[min(lower + 1, len(values) - 1)] - values[lower]) * (position - lower)


def benchmark_directory(bundle, run_name=None):
    root = Path(bundle) / 'class-cluster'
    if run_name:
        run = root / run_name
        if run.parent.resolve() != root.resolve():
            raise ValueError('Run name must be a single directory inside class-cluster')
        return run
    candidates = [p.parent for p in root.glob('*/evidence.json') if (p.parent / 'measurements').is_dir()]
    if len(candidates) != 1:
        raise ValueError('Expected one benchmark directory; select it with --run-name')
    return candidates[0]


def scheduler_application(status_file):
    status = status_file.read_text()
    matched = re.search(r'^\s*Application-Id\s*:\s*(\S+)', status, re.MULTILINE)
    if not matched or not re.search(r'Final-State\s*:\s*SUCCEEDED', status):
        raise ValueError('Scheduler did not report an application ID and success: ' + status_file.name)
    return matched.group(1)


def validate_bundle(bundle, repo=None, run_name=None):
    bundle = Path(bundle)
    root = bundle / 'class-cluster'
    run = benchmark_directory(bundle, run_name)
    evidence = json.loads((run / 'evidence.json').read_text())
    hourly = json.loads((root / 'hourly-success-runtime.json').read_text())
    manifest = json.loads((bundle / 'yarn-source/source_manifest.json').read_text())
    if json.loads((root / 'source_manifest.json').read_text()) != manifest:
        raise ValueError('Source manifest copies disagree')
    archive = bundle / 'yarn-source/solaropt-code.zip'
    if sha256(archive) != manifest['code_zip_sha256']:
        raise ValueError('Source ZIP hash mismatch')
    if evidence['source_revision'] != manifest['git_head'] or hourly['git_head'] != manifest['git_head'] or manifest['worktree_changes']:
        raise ValueError('Source revision or clean source state mismatch')
    with zipfile.ZipFile(archive) as zipped:
        for entry in manifest['source_files']:
            for name in (entry['path'], Path(entry['path']).name):
                if hashlib.sha256(zipped.read(name)).hexdigest() != entry['sha256']:
                    raise ValueError('Packaged source hash mismatch: ' + name)
            if repo:
                committed = subprocess.check_output(['git', 'show', manifest['git_head'] + ':' + entry['path']], cwd=repo)
                if hashlib.sha256(committed).hexdigest() != entry['sha256']:
                    raise ValueError('Packaged source differs from committed revision: ' + entry['path'])
    if evidence['master'] != 'yarn' or evidence['status'] != 'passed' or hourly['environment']['master'] != 'yarn':
        raise ValueError('Expected successful YARN execution')
    expected_settings = dict(seed=42, rf_trees=50, rf_depth=8, repeats=3, sizes=[50, 150, 300, 573])
    if evidence['settings'] != expected_settings:
        raise ValueError('Unexpected benchmark protocol')
    if hourly['configuration']['rows'] != 5019480 or hourly['configuration']['buildings'] != 573 or evidence['input'] != hourly['configuration']['output']:
        raise ValueError('Hourly coverage or benchmark input mismatch')
    benchmark_id = scheduler_application(root / 'rf-success-status.txt')
    preprocessing_id = scheduler_application(root / 'hourly-success-status.txt')
    if benchmark_id != evidence['application_id']:
        raise ValueError('Benchmark scheduler application ID differs from evidence')
    recorded_hourly_id = hourly['environment'].get('application_id')
    if recorded_hourly_id and recorded_hourly_id != preprocessing_id:
        raise ValueError('Preprocessing scheduler application ID differs from runtime')
    records = evidence['measurements']
    expected = {(r, n) for r in (1, 2, 3) for n in (50, 150, 300, 573)}
    if len(records) != 12 or {(r['repeat'], r['buildings']) for r in records} != expected:
        raise ValueError('Missing or duplicated measured repeat')
    if len(list((run / 'measurements').glob('*.json'))) != 12:
        raise ValueError('Unexpected standalone measurement file count')
    hosts = set()
    for row in records:
        standalone = json.loads((run / 'measurements' / f'r{row["repeat"]}-n{row["buildings"]}.json').read_text())
        if standalone != row:
            raise ValueError('Standalone measurement differs from evidence')
        if row['model'] != 'rf' or row['training_targets'] != row['buildings'] * 31 * 24 or row['test_targets'] != row['buildings'] * 7 * 24:
            raise ValueError('Benchmark target coverage mismatch')
        if any(not math.isfinite(row[p]) or row[p] <= 0 for p in PHASES) or not math.isfinite(row['prediction_checksum']):
            raise ValueError('Invalid measured time or prediction checksum')
        workers = row['workers']
        if row['partitions'] != 16 or len(workers) != 16 or {w['partition'] for w in workers} != set(range(16)) or any(w['rows'] < 0 for w in workers) or sum(w['rows'] for w in workers) != row['test_targets']:
            raise ValueError('Worker rows or partitions do not cover predictions')
        hosts.update(w['host'] for w in workers if w['rows'])
    if len(hosts) < 2 or sorted(hosts) != sorted(evidence['observed_worker_hosts']):
        raise ValueError('Insufficient or inconsistent observed task-worker hosts')
    model = run / 'rf-573-model'
    for part in ('metadata', 'data', 'treesMetadata'):
        if not any(p.is_file() and p.name.startswith('part-') for p in (model / part).glob('*')):
            raise ValueError('Retained fitted model incomplete: ' + part)
    summaries = []
    for size in (50, 150, 300, 573):
        selected = [r for r in records if r['buildings'] == size]
        summary = dict(model='rf', buildings=size, repeats=3)
        for phase in PHASES:
            values = [r[phase] for r in selected]
            summary.update({phase + '_median': statistics.median(values), phase + '_min': min(values), phase + '_max': max(values), phase + '_iqr': percentile(values, .75) - percentile(values, .25)})
        summaries.append(summary)
    result = dict(status='passed', application_id=evidence['application_id'], preprocessing_application_id=preprocessing_id, source_revision=manifest['git_head'], source_files_verified=len(manifest['source_files']), committed_source_verified=bool(repo), source_zip_sha256=manifest['code_zip_sha256'], spark_version=evidence['spark_version'], python_version=hourly['environment']['python'].split()[0], preprocessing_seconds=hourly['phases_seconds']['processing_seconds'], hourly_rows=5019480, buildings=573, measurements=12, observed_worker_hosts=sorted(hosts), resources=evidence['resource_configuration'], default_parallelism=evidence['default_parallelism'], settings=evidence['settings'], input=evidence['input'], summaries=summaries, limits=['Observed distinct worker hostnames; independent physical topology inventory not supplied.', 'Scheduler aggregate resource usage retained; requested executor settings are not a time-resolved allocation trace.', 'Log aggregation disabled; submission logs and scheduler success records retained, successful driver/executor logs not supplied.', ('Hourly runtime code_sha256 is empty; external source ZIP and manifest are independently verified against the committed revision.' if not hourly.get('code_sha256') else 'Hourly runtime source map retained; source ZIP/manifest are independently verified.'), 'No HDFS content checksum inventory supplied; input path and hourly row/profile counts are retained.', 'Different Spark/Python versions and hardware from local reference; no controlled speedup claim.', 'Distributed RF benchmark only; TensorFlow training remains local CPU.'])
    return result, records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bundle', type=Path, required=True, help='Directory containing class-cluster/ and yarn-source/')
    parser.add_argument('--output', type=Path, default=Path('results/cluster/class-yarn-v1'))
    parser.add_argument('--run-name', help='Benchmark directory inside class-cluster; auto-detected if exactly one exists')
    args = parser.parse_args()
    result, records = validate_bundle(args.bundle, Path(__file__).resolve().parents[1], args.run_name)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / 'verification.json').write_text(json.dumps(result, indent=2) + '\n')
    for filename, rows in [('summary.csv', result['summaries']), ('measurements.csv', [{k: v for k, v in r.items() if k != 'workers'} for r in records])]:
        with (args.output / filename).open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0])); writer.writeheader(); writer.writerows(rows)
    for filename, value in [('evidence.json', json.loads((benchmark_directory(args.bundle, args.run_name) / 'evidence.json').read_text())), ('source_manifest.json', json.loads((args.bundle / 'yarn-source/source_manifest.json').read_text()))]:
        (args.output / filename).write_text(json.dumps(value, indent=2) + '\n')
    files = [dict(path=str(p.relative_to(args.bundle)), bytes=p.stat().st_size, sha256=sha256(p)) for p in sorted(args.bundle.rglob('*')) if p.is_file()]
    (args.output / 'bundle_manifest.json').write_text(json.dumps(files, indent=2) + '\n')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
