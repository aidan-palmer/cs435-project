"""Archive a completed study, prepared data and exact source without its venv."""
import argparse
from datetime import datetime,timezone
import hashlib
import io
import json
from pathlib import Path
import tarfile

if __package__:
    from .reproduction_bundle import digest
else:
    from reproduction_bundle import digest


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--study-root',type=Path,default=Path('outputs/final-study-v1'))
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();repo=Path(__file__).resolve().parents[1];root=args.study_root.resolve()
    if not (root/'reproduction_status.json').exists():parser.error('Complete the end-to-end reproduction before exporting')
    if args.output.exists():parser.error('Choose a new archive filename')
    files=set()
    for directory in ['scripts','tests','docs','configs','reporting']:
        files.update(p for p in (repo/directory).rglob('*') if p.is_file() and '__pycache__' not in p.parts)
    files.update(p for p in [repo/'README.md',repo/'.gitignore',repo/'requirements-forecasting.txt',repo/'requirements-forecasting.lock.txt'] if p.is_file())
    for directory in [root,repo/'data/processed',repo/'reproduction-artifacts']:
        files.update(p for p in directory.rglob('*') if p.is_file() and '__pycache__' not in p.parts
            and '.matplotlib' not in p.parts and p.suffix not in ['.tar','.gz'] and not p.name.endswith('.tar.sha256'))
    for directory in ['data/raw/resstock','data/raw/pvwatts/cache']:
        files.update(p for p in (repo/directory).glob('*') if p.is_file() and p.suffix in ['.csv','.json'])
    files={p for p in files if p.resolve()!=args.output.resolve()}
    manifest=dict(created_at_utc=datetime.now(timezone.utc).isoformat(),kind='completed-study-evidence-v2',
        note='Prepared data, fitted models, forecasts, results, exact source and execution records. Not a fresh-training input bundle. Raw interval sources are supplied separately in frozen-inputs.tar; no virtual environment or platform-specific wheels included.',
        files=[dict(path='project/'+str(p.relative_to(repo)),bytes=p.stat().st_size,sha256=digest(p)) for p in sorted(files)])
    args.output.parent.mkdir(parents=True,exist_ok=True)
    with tarfile.open(args.output,'x:gz',compresslevel=3) as archive:
        for p in sorted(files):archive.add(p,arcname='project/'+str(p.relative_to(repo)),recursive=False)
        data=json.dumps(manifest,indent=2).encode();info=tarfile.TarInfo('evidence_manifest.json');info.size=len(data);archive.addfile(info,io.BytesIO(data))
    args.output.with_suffix(args.output.suffix+'.sha256').write_text(digest(args.output)+'  '+args.output.name+'\n')
    print('Archived',len(files),'files in',args.output)


if __name__=='__main__':main()
