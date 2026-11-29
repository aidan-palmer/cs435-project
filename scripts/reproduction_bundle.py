"""Export/import a hashed input archive for an independent study checkout."""
import argparse
from datetime import datetime,timezone
import hashlib
import io
import json
from pathlib import Path,PurePosixPath
import tarfile


def digest(path):
    result=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):result.update(chunk)
    return result.hexdigest()


def export_inputs(raw,metadata,cache,output):
    if output.exists():raise ValueError('Choose a new archive path')
    paths=[(p,'data/raw/resstock/intervals/'+p.name) for p in sorted(raw.glob('*.parquet'))]
    if len(paths)!=573:raise ValueError('Expected the frozen 573-building input snapshot')
    paths.append((metadata,'data/raw/resstock/metadata.csv'))
    solar=sorted(cache.glob('*.json'))
    if len(solar)!=4:raise ValueError('Expected four cached PVWatts responses')
    paths += [(p,'data/raw/pvwatts/cache/'+p.name) for p in solar]
    manifest=dict(created_at_utc=datetime.now(timezone.utc).isoformat(),kind='frozen-input-bundle-v1',
        provenance='Verified local interval-source snapshot and key-free PVWatts cache; original source references in docs/DATA.md. Import is a bundle acquisition, not a new independent public-source download.',
        files=[dict(path=name,bytes=path.stat().st_size,sha256=digest(path)) for path,name in paths])
    output.parent.mkdir(parents=True,exist_ok=True)
    with tarfile.open(output,'x') as archive:
        for path,name in paths:archive.add(path,arcname=name,recursive=False)
        data=json.dumps(manifest,indent=2).encode();info=tarfile.TarInfo('input_manifest.json');info.size=len(data)
        archive.addfile(info,io.BytesIO(data))
    output.with_suffix(output.suffix+'.sha256').write_text(digest(output)+'  '+output.name+'\n')
    return manifest


def import_inputs(archive_path,repo,expected_sha256):
    if digest(archive_path)!=expected_sha256:raise ValueError('Input archive hash mismatch')
    with tarfile.open(archive_path,'r:') as archive:
        manifest=json.load(archive.extractfile('input_manifest.json'))
        members={m.name:m for m in archive.getmembers()}
        if len(members)!=len(manifest['files'])+1:raise ValueError('Unexpected archive members')
        for row in manifest['files']:
            name=PurePosixPath(row['path'])
            if name.is_absolute() or '..' in name.parts or name.parts[:2]!=('data','raw'):
                raise ValueError('Unsafe input archive path')
            member=members.get(str(name))
            if member is None or not member.isfile() or member.size!=row['bytes']:raise ValueError('Invalid input archive member')
            target=repo.joinpath(*name.parts)
            if target.exists() and (not target.is_file() or digest(target)!=row['sha256']):
                raise ValueError('Input destination differs from archive: '+str(target))
        for row in manifest['files']:
            target=repo/row['path'];target.parent.mkdir(parents=True,exist_ok=True)
            if target.exists():continue  # Identical checked-in PV cache is already acquired.
            with archive.extractfile(row['path']) as source,target.open('xb') as output:
                for chunk in iter(lambda:source.read(1024*1024),b''):output.write(chunk)
            if digest(target)!=row['sha256']:raise ValueError('Imported input hash mismatch')
    record=dict(acquired_at_utc=datetime.now(timezone.utc).isoformat(),archive_sha256=expected_sha256,
        acquisition='Transferred and verified frozen source-input bundle; no prepared data or models imported',manifest=manifest)
    path=repo/'reproduction-artifacts/input_acquisition.json';path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(record,indent=2));return record


def main():
    parser=argparse.ArgumentParser(description=__doc__);sub=parser.add_subparsers(dest='command',required=True)
    export=sub.add_parser('export');export.add_argument('--raw',type=Path,required=True)
    export.add_argument('--metadata',type=Path,required=True);export.add_argument('--pv-cache',type=Path,required=True)
    export.add_argument('--output',type=Path,required=True)
    unpack=sub.add_parser('import');unpack.add_argument('archive',type=Path)
    checksum=unpack.add_mutually_exclusive_group(required=True);checksum.add_argument('--sha256');checksum.add_argument('--sha256-file',type=Path)
    unpack.add_argument('--repo',type=Path,default=Path(__file__).resolve().parents[1])
    args=parser.parse_args()
    result=export_inputs(args.raw,args.metadata,args.pv_cache,args.output) if args.command=='export' else import_inputs(args.archive,args.repo,args.sha256 or args.sha256_file.read_text().split()[0])
    print('Verified',len(result.get('manifest',result)['files']),'input files')


if __name__=='__main__':main()
