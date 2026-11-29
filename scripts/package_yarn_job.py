"""Build a small Python source bundle for submission from the class SSH server."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import zipfile


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();repo=Path(__file__).resolve().parents[1]
    args.output.mkdir(parents=True,exist_ok=False);manifest=[]
    with zipfile.ZipFile(args.output/'solaropt-code.zip','w',zipfile.ZIP_DEFLATED) as archive:
        archive.writestr('scripts/__init__.py','')
        for path in sorted((repo/'scripts').glob('*.py')):
            archive.write(path,'scripts/'+path.name);archive.write(path,path.name)
            manifest.append(dict(path='scripts/'+path.name,sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    (args.output/'source_manifest.json').write_text(json.dumps(dict(git_head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=repo,text=True).strip(),
        worktree_changes=subprocess.check_output(['git','status','--short'],cwd=repo,text=True).splitlines(),
        source_files=manifest,code_zip_sha256=hashlib.sha256((args.output/'solaropt-code.zip').read_bytes()).hexdigest()),indent=2))
    print('Prepared',args.output)


if __name__=='__main__':main()
