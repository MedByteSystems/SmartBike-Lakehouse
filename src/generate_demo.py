"""Synthetic training data, explicitly labelled; reproducible without Internet."""
import csv, random, math, argparse
from pathlib import Path
from datetime import datetime,timedelta
ROOT=Path(__file__).resolve().parents[1]
STATIONS=[{'station_id':f'DEMO-{i:02d}','name':f'Station démo {i:02d}','lat':40.72+(i//4)*.009,'lon':-73.99+(i%4)*.009,'capacity':30} for i in range(1,13)]
def generate(target,days=35,seed=42):
    rng=random.Random(seed); target=Path(target);target.parent.mkdir(parents=True,exist_ok=True)
    fields=['ride_id','rideable_type','started_at','ended_at','start_station_name','start_station_id','end_station_name','end_station_id','start_lat','start_lng','end_lat','end_lng','member_casual']; count=0
    start=datetime(2024,1,1)
    with target.open('w',newline='',encoding='utf-8') as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
        for day in range(days):
            for slot in range(48):
                h=slot/2; rush=math.exp(-((h-8)/2)**2)+math.exp(-((h-17.5)/2.5)**2)
                for i,s in enumerate(STATIONS):
                    direction=1.8 if ((i<6 and h<12) or (i>=6 and h>=12)) else .7
                    n=max(0,round((2+5*rush*direction)*(0.8 if (start+timedelta(days=day)).weekday()>=5 else 1)+rng.gauss(0,1.4)))
                    for _ in range(n):
                        other=rng.choice(STATIONS[6:] if i<6 else STATIONS[:6]); a=start+timedelta(days=day,minutes=30*slot+rng.randrange(30),seconds=rng.randrange(60));b=a+timedelta(minutes=rng.randint(6,24));count+=1
                        w.writerow(dict(ride_id=f'SYN-{count:08d}',rideable_type='classic_bike',started_at=a,ended_at=b,start_station_name=s['name'],start_station_id=s['station_id'],end_station_name=other['name'],end_station_id=other['station_id'],start_lat=s['lat'],start_lng=s['lon'],end_lat=other['lat'],end_lng=other['lon'],member_casual='synthetic'))
    return count
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--days',type=int,default=35);p.add_argument('--output',default=str(ROOT/'data/demo/trips.csv'));a=p.parse_args();print(f'SYNTHETIC rows: {generate(a.output,a.days)}')
