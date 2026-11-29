"""Known static housing and future calendar inputs for the context LSTM.

Only floor area and heating fuel are read from metadata. Encoding statistics and
fuel vocabulary use training-building IDs; target consumption is never read.
"""
from datetime import timedelta
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd


def fit_context(metadata, training_ids):
    ids=set(map(str,training_ids))
    frame=pd.read_csv(metadata,dtype=str,usecols=['bldg_id','upgrade','in.sqft','in.heating_fuel'])
    frame=frame[frame.upgrade.eq('0')].copy()
    if frame.bldg_id.duplicated().any():raise ValueError('Duplicate baseline housing metadata')
    frame=frame.set_index('bldg_id')
    if not ids or not ids.issubset(frame.index):raise ValueError('Missing training housing metadata')
    areas=pd.to_numeric(frame['in.sqft'],errors='coerce')
    if not np.isfinite(areas).all() or (areas<=0).any():raise ValueError('Invalid floor area')
    fuel=frame['in.heating_fuel'].fillna('Unknown')
    vocabulary=sorted(set(fuel.loc[sorted(ids)]))
    mean=float(areas.loc[sorted(ids)].mean());std=float(areas.loc[sorted(ids)].std(ddof=0))
    if std<1e-12:std=1.
    # Unknown fuel has a dedicated final slot; category discovery is train-only.
    lookup={}
    for building in frame.index:
        values=[float((areas.loc[building]-mean)/std)]+[float(fuel.loc[building]==v) for v in vocabulary]
        values.append(float(fuel.loc[building] not in vocabulary));lookup[str(building)]=values
    return dict(fields=['in.sqft','in.heating_fuel'],floor_area_mean=mean,floor_area_std=std,
        fuel_vocabulary=vocabulary,static_features=['floor_area_standardized']+
        ['fuel_'+v for v in vocabulary]+['fuel_unseen'],static_by_building=lookup,
        calendar_features=['hour_sin','hour_cos','weekday_sin','weekday_cos','year_sin','year_cos'],
        calendar_clock='UTC target hour starts; deterministic future dates known at issue',
        metadata_sha256=hashlib.sha256(Path(metadata).read_bytes()).hexdigest(),
        training_buildings=sorted(ids),fit_scope='Floor-area normalization and fuel vocabulary fit on training buildings only; annual outcomes excluded')


def calendar_values(issued_at):
    values=[]
    for horizon in range(1,25):
        stamp=issued_at+timedelta(hours=horizon)
        # Calendar is known in advance; use a smooth within-year phase.
        year_days=366 if stamp.year%4==0 and (stamp.year%100!=0 or stamp.year%400==0) else 365
        phases=[2*np.pi*stamp.hour/24,2*np.pi*stamp.weekday()/7,
                2*np.pi*(stamp.timetuple().tm_yday-1+stamp.hour/24)/year_days]
        values.append([value for phase in phases for value in (np.sin(phase),np.cos(phase))])
    return np.asarray(values,dtype=np.float32)


def attach_context(history, record, context):
    building=str(record['building_id'])
    if building not in context['static_by_building']:raise ValueError('Missing housing metadata for '+building)
    return dict(history=history,
        housing=np.asarray(context['static_by_building'][building],dtype=np.float32),
        target_calendar=calendar_values(record['forecast_issued_at']))


def stack_inputs(encoded):
    if isinstance(encoded[0],dict):
        return {name:np.stack([row[name] for row in encoded]) for name in encoded[0]}
    return np.stack(encoded)
