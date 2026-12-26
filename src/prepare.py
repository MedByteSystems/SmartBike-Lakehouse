from common import MODE,DATA,RUN,write_json
from generate_demo import generate
from pathlib import Path
import csv,json
if (RUN/'batch_ready.json').exists():raise SystemExit('Training already prepared. For retraining stop stream and remove batch_ready.json; see README.')
if MODE=='demo' and not list(DATA.glob('*.csv')):generate(DATA/'trips.csv')
files=list(DATA.glob('*.csv'))
if not files:raise SystemExit('No CSV. Run download_data.py on host or copy CSV into data/real.')
for p in files:
    with p.open(encoding='utf-8-sig') as f:
        h=next(csv.reader(f));assert {'ride_id','started_at','ended_at','start_station_id','end_station_id'}.issubset(h),p
write_json('input_manifest.json',{'mode':MODE,'files':[{'name':p.name,'bytes':p.stat().st_size} for p in files]})

from catalog import CATALOG
write_json("catalog.json",[dict(table=t,source=s,schema=c,role=r,retention=p,owner="SmartBike binôme",mode=MODE) for t,s,c,r,p in CATALOG])
