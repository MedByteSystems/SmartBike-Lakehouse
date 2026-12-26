"""Actually measured reference on included synthetic data, not Spark MLlib."""
import csv, json, math, collections
from datetime import datetime,timedelta,date
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
counts=collections.Counter();stations=set();days=set();total=0
with (ROOT/'data/demo/trips.csv').open(encoding='utf-8') as f:
    for row in csv.DictReader(f):
        total+=1
        for idcol,tcol,sign in [('start_station_id','started_at',-1),('end_station_id','ended_at',1)]:
            t=datetime.fromisoformat(row[tcol]);station=row[idcol];day=t.date();slot=t.hour*2+t.minute//30;stations.add(station);days.add(day);counts[(station,day,slot)]+=sign
first,last=min(days),max(days);cut=first+timedelta(days=int(((last-first).days+1)*.8));start=first+timedelta(days=1);end=last-timedelta(days=1)
train=collections.defaultdict(list);test=[]
for n in range((end-start).days+1):
    day=start+timedelta(days=n)
    for station in sorted(stations):
        for slot in range(48):
            val=counts[(station,day,slot)];key=(station,slot,day.weekday()>=5)
            if day<cut:train[key].append(val)
            else:test.append((key,val))
means={k:sum(v)/len(v) for k,v in train.items()};err=[y-means.get(k,0) for k,y in test]
result={'mode':'synthetic demo','method':'Python standard library historical mean, NOT Spark MLlib','trips':total,'stations':len(stations),'cutoff':str(cut),'train_rows':sum(map(len,train.values())),'test_rows':len(test),'mae':sum(map(abs,err))/len(err),'rmse':math.sqrt(sum(e*e for e in err)/len(err))}
(ROOT/'docs/baseline_demo.json').write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
