"""GBFS -> MySQL append-only snapshots -> Debezium/Kafka. No silent fallback."""
import hashlib, json, time, os
from datetime import datetime, timezone
import pymysql, requests
from common import MODE,RUN,write_json,read_json
from generate_demo import STATIONS
BASE='https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json'
DB='smartbike'; TABLE=f'snapshots_{MODE}'; PREFIX='smartbike'; NAME=f'smartbike-{MODE}'
def connect_db():
    return pymysql.connect(host='mysql',user='root',password=os.environ['MYSQL_ROOT_PASSWORD'],autocommit=True,charset='utf8mb4')
def setup():
    while True:
        try:
            with connect_db() as c, c.cursor() as cur:
                cur.execute('CREATE DATABASE IF NOT EXISTS smartbike')
                cur.execute(f'''CREATE TABLE IF NOT EXISTS smartbike.{TABLE} (snapshot_id VARCHAR(64) PRIMARY KEY, station_id VARCHAR(128) NOT NULL, observed_at BIGINT NOT NULL, payload LONGTEXT NOT NULL)''')
                cur.execute("GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%'")
            cfg={'connector.class':'io.debezium.connector.mysql.MySqlConnector','database.hostname':'mysql','database.port':'3306','database.user':'debezium','database.password':'dbz','database.server.id':'184055' if MODE=='demo' else '184056','topic.prefix':PREFIX,'database.include.list':DB,'table.include.list':f'{DB}.{TABLE}','schema.history.internal.kafka.bootstrap.servers':'kafka:9092','schema.history.internal.kafka.topic':f'schema-history-{MODE}','key.converter':'org.apache.kafka.connect.json.JsonConverter','key.converter.schemas.enable':'false','value.converter':'org.apache.kafka.connect.json.JsonConverter','value.converter.schemas.enable':'false','snapshot.mode':'initial','include.schema.changes':'false'}
            r=requests.get(f'http://connect:8083/connectors/{NAME}/config',timeout=20)
            if r.status_code==404 or (r.ok and any(str(r.json().get(k))!=str(v) for k,v in cfg.items())):
                r=requests.put(f'http://connect:8083/connectors/{NAME}/config',json=cfg,timeout=20);r.raise_for_status()
            else:r.raise_for_status()
            r=requests.get(f'http://connect:8083/connectors/{NAME}/status',timeout=10);r.raise_for_status();status=r.json()
            if status['connector']['state']!='RUNNING' or not status['tasks'] or any(t['state']!='RUNNING' for t in status['tasks']): raise RuntimeError(str(status))
            write_json('connector.json',status);return
        except Exception as e: print('Waiting for CDC:',e,flush=True);time.sleep(8)
def real_rows():
    discovery=requests.get(BASE,timeout=20);discovery.raise_for_status();feeds=discovery.json()['data']; feeds=feeds.get('en',next(iter(feeds.values())))['feeds']; urls={f['name']:f['url'] for f in feeds}
    def fetch(name):
        r=requests.get(urls[name],timeout=20);r.raise_for_status();return r.json()
    info=fetch('station_information'); status=fetch('station_status'); stations={str(x['station_id']):x for x in info['data']['stations']}
    now=int(time.time()); out=[]
    for s in status['data']['stations']:
        i=stations.get(str(s['station_id']),{}); b=s.get('num_bikes_available');d=s.get('num_docks_available')
        if b is None or d is None: continue
        out.append(dict(station_id=str(i.get('short_name') or s['station_id']),name=i.get('name',str(s['station_id'])),lat=i.get('lat'),lon=i.get('lon'),capacity=int(b)+int(d),bikes=b,docks=d,observed_at=int(s.get('last_reported') or status.get('last_updated') or now),active=bool(s.get('is_renting',1) and s.get('is_returning',1) and s.get('is_installed',1)),mode=MODE,raw={'status':s,'information':i}))
    return out

def demo_rows():
    now=int(time.time());scenario=read_json('scenario.json',{'enabled':True});out=[]
    for idx,s in enumerate(STATIONS):
        b=12+(idx*7+now//60)%12
        if scenario.get('enabled',True):
            if idx==0: b=1
            if idx==1: b=29
            if idx==2: b=25
        out.append(dict(**s,bikes=b,docks=s['capacity']-b,observed_at=now,active=True,mode=MODE,raw={'synthetic':True,'scenario':scenario.get('enabled',True)}))
    return out

def run():
    setup()
    while True:
        try:
            rows=demo_rows() if MODE=='demo' else real_rows(); vals=[]
            for s in rows:
                key=hashlib.sha256(f"{MODE}|{s['station_id']}|{s['observed_at']}".encode()).hexdigest();vals.append((key,s['station_id'],s['observed_at'],json.dumps(s,ensure_ascii=False)))
            with connect_db() as c,c.cursor() as cur:
                cur.executemany(f'INSERT IGNORE INTO smartbike.{TABLE} VALUES (%s,%s,%s,%s)',vals); inserted=cur.rowcount
            write_json('collector.json',{'mode':MODE,'last_poll':time.time(),'rows_received':len(vals),'inserted':inserted,'error':None}); print(MODE,'polled',len(vals),'inserted',inserted,flush=True)
        except Exception as e:
            write_json('collector.json',{'mode':MODE,'last_poll':time.time(),'error':str(e)});print(e,flush=True)
        time.sleep(max(15,int(os.getenv('POLL_SECONDS','30'))))
if __name__=='__main__':run()
