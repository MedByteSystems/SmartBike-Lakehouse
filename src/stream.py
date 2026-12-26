"""Continuous CDC micro-batches, Delta idempotence, Gold batch/stream reconciliation."""
import os,time,math
from datetime import datetime,timezone,timedelta
from zoneinfo import ZoneInfo
from common import MODE,RUN,write_json,read_json,recommend
from sparkutil import session,merge,load,save,quality
from pyspark.sql import functions as F,types as T,Window

TOPIC=f'smartbike.smartbike.snapshots_{MODE}'
CDC=T.StructType([T.StructField('op',T.StringType()),T.StructField('after',T.StructType([T.StructField('snapshot_id',T.StringType()),T.StructField('station_id',T.StringType()),T.StructField('observed_at',T.LongType()),T.StructField('payload',T.StringType())]))])
PAYLOAD=T.StructType([T.StructField('name',T.StringType()),T.StructField('lat',T.DoubleType()),T.StructField('lon',T.DoubleType()),T.StructField('capacity',T.IntegerType()),T.StructField('bikes',T.IntegerType()),T.StructField('docks',T.IntegerType()),T.StructField('active',T.BooleanType()),T.StructField('mode',T.StringType())])
OUT=T.StructType([T.StructField('station_id',T.StringType()),T.StructField('name',T.StringType()),T.StructField('lat',T.DoubleType()),T.StructField('lon',T.DoubleType()),T.StructField('capacity',T.IntegerType()),T.StructField('bikes',T.IntegerType()),T.StructField('docks',T.IntegerType()),T.StructField('observed_at',T.LongType()),T.StructField('active',T.BooleanType()),T.StructField('net_prediction',T.DoubleType()),T.StructField('forecast',T.DoubleType()),T.StructField('risk',T.StringType()),T.StructField('age_seconds',T.LongType()),T.StructField('mode',T.StringType())])
TRANSFERS='from_station string,to_station string,bikes int,km double'
def project(profile,station,epoch):
    dt=datetime.fromtimestamp(epoch,timezone.utc).astimezone(ZoneInfo('America/New_York'));slot=dt.hour*2+dt.minute//30;fraction=(dt.minute%30+dt.second/60)/30
    nxt=dt+timedelta(minutes=30);slot2=nxt.hour*2+nxt.minute//30
    a=profile.get((station,slot,int(dt.weekday()>=5)));b=profile.get((station,slot2,int(nxt.weekday()>=5)))
    if a is None or b is None:return None
    return float((1-fraction)*a+fraction*b)
def run():
    while not (RUN/'batch_ready.json').exists():print('Waiting for Airflow historical training',flush=True);time.sleep(5)
    s=session('SmartBike CDC streaming',kafka=True)
    profile={(r.station_id,int(r.slot),int(r.weekend)):float(r.net_prediction) for r in load(s,'gold/profiles').collect()}
    def handle(df,batch_id):
        if df.isEmpty():return
        t=time.time();raw=df.select('topic','partition','offset',F.col('timestamp').alias('kafka_timestamp'),F.col('key').cast('string').alias('raw_key'),F.col('value').cast('string').alias('raw_value')).withColumn('_ingested_at',F.current_timestamp()).withColumn('_source',F.lit('MySQL/Debezium/'+MODE)).cache()
        try:
            n=raw.count();merge(s,raw,'bronze/station_cdc',['topic','partition','offset'])
            p=raw.withColumn('event',F.from_json('raw_value',CDC)).where(F.col('event.op').isin('c','r')).select('event.after.*','topic','partition','offset','_ingested_at','_source').withColumn('p',F.from_json('payload',PAYLOAD)).select('snapshot_id','station_id','observed_at','p.*','payload','topic','partition','offset','_ingested_at','_source').cache()
            if p.isEmpty():return
            rules=[('expect_column_values_to_not_be_null',{'column':'station_id'}),('expect_column_values_to_be_between',{'column':'bikes','min_value':0,'max_value':10000}),('expect_column_values_to_be_between',{'column':'docks','min_value':0,'max_value':10000}),('expect_column_values_to_be_between',{'column':'capacity','min_value':1,'max_value':10000}),('expect_column_values_to_be_in_set',{'column':'mode','value_set':[MODE]})]
            checks=quality(p,rules)
            ok=F.coalesce(F.col('snapshot_id').isNotNull() & (F.length('station_id')>0) & (F.col('observed_at')>0) & (F.col('observed_at')<=F.unix_timestamp()+120) & F.col('bikes').between(0,10000) & F.col('docks').between(0,10000) & F.col('capacity').between(1,10000) & (F.col('capacity')==F.col('bikes')+F.col('docks')) & (F.col('mode')==MODE) & F.col('active').isNotNull(),F.lit(False))
            bad=p.where(~ok);good=p.where(ok).dropDuplicates(['snapshot_id']);good_n=good.count();bad_n=bad.count()
            merge(s,bad,'quarantine/station_cdc',['topic','partition','offset']);merge(s,good,'silver/station_snapshots',['snapshot_id']);p.unpersist()
            write_json('quality_live.json',{'batch_id':batch_id,'accepted':good_n,'rejected':bad_n,'expectations':checks})
            if not good_n:return
            latest=load(s,'silver/station_snapshots').withColumn('rn',F.row_number().over(Window.partitionBy('station_id').orderBy(F.desc('observed_at'),F.desc('offset')))).where('rn=1').drop('rn')
            now=int(time.time()); rows=[]
            for r in latest.select('station_id','name','lat','lon','capacity','bikes','docks','observed_at','active','mode').collect():
                d=r.asDict();age=max(0,now-d['observed_at']);d['age_seconds']=age;d['active']=bool(d['active'] and age<=180)
                net=project(profile,d['station_id'],d['observed_at']);d['net_prediction']=net
                d['forecast']=None if net is None else float(max(0,min(d['capacity'],d['bikes']+net)))
                if not d['active']:risk='INACTIVE / OBSOLETE'
                elif d['bikes']<=2:risk='RUPTURE'
                elif d['docks']<=2:risk='SATURATION'
                elif d['forecast'] is None:risk='NON COUVERT ML'
                elif d['forecast']<=2:risk='RUPTURE'
                elif d['capacity']-d['forecast']<=2:risk='SATURATION'
                else:risk='NORMAL'
                d['risk']=risk;rows.append(d)
            transfers=recommend(rows);save(s.createDataFrame(rows,OUT),'gold/station_decisions')
            save(s.createDataFrame([(x['from'],x['to'],x['bikes'],x['km']) for x in transfers],TRANSFERS),'gold/transfers')
            write_json('decision.json',{'mode':MODE,'generated_at':time.time(),'rows':rows,'transfers':transfers,'batch_id':batch_id})
            # Totals count distinct Kafka offsets in the Delta transaction log, not in-memory counters.
            total=load(s,'bronze/station_cdc').count()
            write_json('metrics.json',{'last_success':time.time(),'batch_id':batch_id,'batch_rows':n,'bronze_total':total,'accepted':good_n,'rejected':bad_n,'duration_seconds':time.time()-t,'stations':len(rows),'at_risk':sum(r['risk'] in ('RUPTURE','SATURATION') for r in rows),'ml_covered':sum(r['forecast'] is not None for r in rows),'transfer_bikes':sum(x['bikes'] for x in transfers)})
            print('Published batch',batch_id,'stations',len(rows),flush=True)
        finally:raw.unpersist()
    query=(s.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:9092').option('subscribe',TOPIC).option('startingOffsets','earliest').option('failOnDataLoss','true').option('maxOffsetsPerTrigger','20000').load().writeStream.foreachBatch(handle).option('checkpointLocation',str(RUN/'checkpoints/station_cdc')).trigger(processingTime='30 seconds').start())
    query.awaitTermination()
if __name__=='__main__':run()
