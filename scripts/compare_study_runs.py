"""Compare independent fitted-run predictions without pooling them as replicates."""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reference',type=Path,required=True);parser.add_argument('--current',type=Path,required=True)
    parser.add_argument('--reference-context',type=Path);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();checks=[];keys=['building_id','target_timestamp']
    for name in ['rf-demand','rf-temperature','rf-housing','lstm-demand','lstm-temperature','lstm-context']:
        reference=args.reference_context if name=='lstm-context' and args.reference_context else args.reference/name
        current=args.current/name
        if not reference.is_dir() or not current.is_dir():continue
        suffix='predictions.parquet' if name.startswith('lstm') else 'predictions'
        a=pd.read_parquet(reference/suffix);b=pd.read_parquet(current/suffix)
        for frame in [a,b]:
            frame.building_id=frame.building_id.astype(str);frame.target_timestamp=pd.to_datetime(frame.target_timestamp,utc=True)
        matched=a.merge(b,on=keys,validate='one_to_one',suffixes=('_reference','_current'))
        if len(matched)!=len(a) or len(matched)!=len(b):raise ValueError('Prediction keys differ '+name)
        actual=float((matched.actual_kwh_reference-matched.actual_kwh_current).abs().max())
        if actual>1e-8:raise ValueError('Held-out actuals differ '+name)
        difference=float((matched.predicted_kwh_reference-matched.predicted_kwh_current).abs().max())
        checks.append(dict(model=name,targets=len(matched),max_absolute_prediction_difference_kwh=difference,
                           status='identical predictions' if difference==0 else 'numerical differences recorded'))
    result=dict(status='comparison completed',models=checks,
        interpretation='Fresh training and saved-model replay are distinct checks. These seeded runs are not pooled as independent statistical replicates.')
    args.output.parent.mkdir(parents=True,exist_ok=True);args.output.write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))


if __name__=='__main__':main()
