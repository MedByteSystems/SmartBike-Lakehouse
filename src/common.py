"""Shared paths and deterministic helpers; no external dependencies."""
import os, json, math, tempfile, time
from pathlib import Path
ROOT=Path(os.getenv('SMARTBIKE_ROOT', '/app'))
MODE=os.getenv('SMARTBIKE_MODE','demo')
if MODE not in ('demo','real'): raise ValueError('SMARTBIKE_MODE must be demo or real')
RUN=ROOT/'runtime'/MODE
RUN.mkdir(parents=True, exist_ok=True)
DATA=ROOT/'data'/MODE
LAKE=RUN/'lake'
def write_json(name, obj):
    path=RUN/name; path.parent.mkdir(parents=True,exist_ok=True)
    fd, tmp=tempfile.mkstemp(dir=path.parent)
    with os.fdopen(fd,'w',encoding='utf-8') as f: json.dump(obj,f,ensure_ascii=False,indent=2,default=str)
    os.replace(tmp,path)
def read_json(name,default=None):
    try: return json.loads((RUN/name).read_text(encoding='utf-8'))
    except FileNotFoundError: return default
def distance(a,b):
    if any(x is None for x in (a.get('lat'),a.get('lon'),b.get('lat'),b.get('lon'))): return float('inf')
    p,q=math.radians(a['lat']),math.radians(b['lat']); d=q-p; l=math.radians(b['lon']-a['lon'])
    return 6371*2*math.asin(min(1,math.sqrt(math.sin(d/2)**2+math.cos(p)*math.cos(q)*math.sin(l/2)**2)))
def recommend(rows):
    """Heuristic, not optimal routing: no donor below reserve, no receiver overflow."""
    donors=[];targets=[];result=[]
    for r in rows:
        if not r.get('active',True): continue
        cap=int(r['capacity']);current=int(r['bikes']);docks=int(r['docks']);f=r.get('forecast')
        forecast=float(current if f is None else f)
        reserve=max(3,math.ceil(cap*.45));desired=max(3,math.ceil(cap*.3))
        surplus=max(0,min(current-reserve,math.floor(forecast)-reserve))
        saturated=docks<=2 or cap-forecast<=2
        shortage=current<=2 or forecast<=2
        # Receivers need real docking space now and predicted space.
        free=max(0,min(docks,math.floor(cap-forecast)))
        need=max(0,min(free,math.ceil(desired-min(current,forecast)))) if shortage else 0
        if not shortage and surplus: donors.append([r,surplus,saturated])
        if need: targets.append([r,need,True])
        elif not saturated and not shortage and current<reserve and free: targets.append([r,min(free,reserve-current),False])
    targets.sort(key=lambda x:(not x[2],x[0]['bikes']))
    for r,need,urgent in targets:
        for d in sorted(donors,key=lambda x:(not x[2],distance(x[0],r))):
            if d[0]['station_id']==r['station_id'] or (not urgent and not d[2]):continue
            n=min(need,d[1])
            if n<=0:continue
            km=distance(d[0],r);result.append({'from':d[0]['station_id'],'to':r['station_id'],'bikes':n,'km':round(km,2) if math.isfinite(km) else None})
            d[1]-=n;need-=n
            if not need:break
    return result
