"""Resolve current study artifacts while preserving historical run paths."""
from pathlib import Path


def metadata_path(repo):
    local=Path(repo)/'data/raw/resstock/metadata.csv'
    return local if local.is_file() else Path(repo).parent/'DATA_for_project/CO_baseline_metadata_and_annual_results.csv'


def runtime_path(repo,root,name):
    current=Path(root)/'runtime'/(name+'.json')
    if current.is_file():return current
    legacy={'aligned-hourly':'aligned-hourly-2018-v1','sequences':'final-sequence-preparation-v1',
            'time_alignment_audit':'time_alignment_audit'}.get(name,'final-'+name+'-v1')
    return Path(repo)/'results/performance'/(legacy+'.json')
