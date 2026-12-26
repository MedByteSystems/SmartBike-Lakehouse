"""Lambda batch path: raw trips, validated trips, OLAP, temporal ML and inference profiles."""
import os, math, time
from datetime import timedelta
from common import MODE,RUN,DATA,write_json
from sparkutil import session,save,load,quality
from pyspark.sql import functions as F, Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
import mlflow, mlflow.spark

def enrich(d):
    return d.withColumn('sin_slot',F.sin(2*math.pi*F.col('slot')/48)).withColumn('cos_slot',F.cos(2*math.pi*F.col('slot')/48))
def run():
    s=session('SmartBike batch')
    try:
        if not list(DATA.glob('*.csv')): raise RuntimeError(f'No CSV in {DATA}; read README')
        raw=s.read.option('header',True).option('mode','PERMISSIVE').csv(str(DATA/'*.csv')).withColumn('_source',F.input_file_name()).withColumn('_ingested_at',F.current_timestamp()).withColumn('data_mode',F.lit(MODE))
        required={'ride_id','started_at','ended_at','start_station_id','end_station_id'}
        if not required.issubset(raw.columns): raise ValueError(f'Missing columns {required-set(raw.columns)}')
        save(raw,'bronze/trips');raw=load(s,'bronze/trips')
        typed=raw.select('ride_id',F.trim('start_station_id').alias('start_station_id'),F.trim('end_station_id').alias('end_station_id'),F.to_timestamp('started_at').alias('started_at'),F.to_timestamp('ended_at').alias('ended_at'),'_source','_ingested_at','data_mode').withColumn('duration_minutes',(F.unix_timestamp('ended_at')-F.unix_timestamp('started_at'))/60)
        rules=[('expect_column_values_to_not_be_null',{'column':c}) for c in ['ride_id','started_at','ended_at','start_station_id','end_station_id']]+[('expect_column_values_to_be_between',{'column':'duration_minutes','min_value':0.1,'max_value':1440})]
        checks=quality(typed,rules)
        valid=F.coalesce(F.col('ride_id').isNotNull() & (F.length('ride_id')>0) & (F.length('start_station_id')>0) & (F.length('end_station_id')>0) & F.col('duration_minutes').between(.1,1440),F.lit(False))
        save(typed.where(~valid),'quarantine/trips');save(typed.where(valid).dropDuplicates(['ride_id']),'silver/trips')
        clean=load(s,'silver/trips'); raw_n=raw.count(); good_n=clean.count(); write_json('quality_batch.json',{'input':raw_n,'accepted_unique':good_n,'rejected_or_duplicate':raw_n-good_n,'expectations':checks})
        events=clean.select(F.col('start_station_id').alias('station_id'),F.col('started_at').alias('event_time'),F.lit(1).alias('departures'),F.lit(0).alias('arrivals')).unionByName(clean.select(F.col('end_station_id').alias('station_id'),F.col('ended_at').alias('event_time'),F.lit(0).alias('departures'),F.lit(1).alias('arrivals'))).withColumn('day',F.to_date('event_time')).withColumn('slot',F.hour('event_time')*2+F.floor(F.minute('event_time')/30))
        events.createOrReplaceTempView('events')
        cube=s.sql('SELECT station_id, day, grouping_id(station_id, day) AS level, sum(departures) AS departures, sum(arrivals) AS arrivals, sum(arrivals)-sum(departures) AS net FROM events GROUP BY CUBE(station_id, day)')
        save(cube,'gold/cube');write_json('daily.json',[r.asDict() for r in load(s,'gold/cube').where('level=2').orderBy('day').collect()])
        bounds=events.agg(F.min('day'),F.max('day')).first(); first,last=bounds[0],bounds[1];days=(last-first).days+1
        if days<8: raise ValueError('At least 8 historical days needed')
        cutoff=first+timedelta(days=int(days*.8)); end=last-timedelta(days=1); start=first+timedelta(days=1)
        stations=events.where(F.col('day')<F.lit(cutoff)).groupBy('station_id').agg(F.sum(F.col('departures')+F.col('arrivals')).alias('activity')).orderBy(F.desc('activity'),F.asc('station_id')).limit(int(os.getenv('MAX_STATIONS','60'))).select('station_id').cache()
        dates=s.range((end-start).days+1).select(F.date_add(F.lit(start),F.col('id').cast('int')).alias('day'))
        slots=s.range(48).select(F.col('id').cast('int').alias('slot'))
        counts=events.join(stations,'station_id').groupBy('station_id','day','slot').agg(F.sum('departures').alias('departures'),F.sum('arrivals').alias('arrivals'))
        dense=stations.crossJoin(dates).crossJoin(slots).join(counts,['station_id','day','slot'],'left').fillna(0,['departures','arrivals']).withColumn('weekend',F.dayofweek('day').isin(1,7).cast('int')).withColumn('label',(F.col('arrivals')-F.col('departures')).cast('double'))
        train0=dense.where(F.col('day')<F.lit(cutoff)).cache()
        station_avg=train0.groupBy('station_id').agg(F.avg('label').alias('station_mean'))
        prof=train0.groupBy('station_id','slot','weekend').agg(F.avg('label').alias('historical_mean'))
        def features(d): return enrich(d.join(station_avg,'station_id','left').join(prof,['station_id','slot','weekend'],'left').fillna(0,['station_mean','historical_mean']))
        train=features(train0).cache();test=features(dense.where(F.col('day')>=F.lit(cutoff))).cache();ntrain=train.count();ntest=test.count()
        if not ntrain or not ntest: raise RuntimeError('Empty train/test')
        cols=['sin_slot','cos_slot','weekend','station_mean','historical_mean']
        estimator=Pipeline(stages=[VectorAssembler(inputCols=cols,outputCol='features'),RandomForestRegressor(labelCol='label',numTrees=24,maxDepth=7,seed=42)])
        mlflow.set_tracking_uri(os.getenv('MLFLOW_TRACKING_URI','http://mlflow:5000'));mlflow.set_experiment(f'SmartBike-{MODE}')
        with mlflow.start_run() as run:
            model=estimator.fit(train);pred=model.transform(test)
            mae=RegressionEvaluator(labelCol='label',predictionCol='prediction',metricName='mae').evaluate(pred);rmse=RegressionEvaluator(labelCol='label',predictionCol='prediction',metricName='rmse').evaluate(pred)
            baseline=pred.select(F.avg(F.abs(F.col('label')-F.col('historical_mean')))).first()[0]
            metrics={'mode':MODE,'run_id':run.info.run_id,'mae':mae,'rmse':rmse,'baseline_mae':baseline,'train_rows':ntrain,'test_rows':ntest,'cutoff':str(cutoff),'historical_trips':good_n,'features':cols,'station_count':stations.count(),'generated_at':time.time()}
            mlflow.log_params({'mode':MODE,'model':'RandomForestRegressor','cutoff':str(cutoff),'numTrees':24,'maxDepth':7,'features':','.join(cols)})
            mlflow.log_metrics({k:metrics[k] for k in ['mae','rmse','baseline_mae','train_rows','test_rows','historical_trips']})
            model.write().overwrite().save(str(RUN/'model')); mlflow.log_artifact(str(RUN/'model'/'metadata'/'part-00000'),artifact_path='spark-model-metadata') if (RUN/'model'/'metadata'/'part-00000').exists() else None
            # Log actual serialized Spark model as MLflow artifacts (local Spark save directory).
            mlflow.log_artifacts(str(RUN/'model'),artifact_path='spark-model')
            save(train.select('station_id','day','slot','weekend','label',*['station_mean','historical_mean','sin_slot','cos_slot']),'gold/features_train')
            save(pred.select('station_id','day','slot','label','prediction','historical_mean'),'gold/evaluation')
            grid=stations.crossJoin(slots).crossJoin(s.range(2).select(F.col('id').cast('int').alias('weekend')))
            forecast=model.transform(features(grid)).select('station_id','slot','weekend',F.col('prediction').alias('net_prediction'))
            save(forecast,'gold/profiles');write_json('profiles.json',[r.asDict() for r in load(s,'gold/profiles').collect()]);write_json('ml_metrics.json',metrics)
        write_json('batch_ready.json',{'mode':MODE,'timestamp':time.time()});print(metrics,flush=True)
    finally:s.stop()
if __name__=='__main__':run()
