import os
from common import LAKE,RUN
from pyspark.sql import SparkSession,functions as F
from delta.tables import DeltaTable

def session(name, kafka=False):
    packages='io.delta:delta-spark_2.12:3.2.1'
    if kafka: packages+=',org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3'
    return (SparkSession.builder.master('local[2]').appName(name)
        .config('spark.jars.packages',packages).config('spark.jars.ivy','/home/airflow/.ivy2')
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.sql.shuffle.partitions','8').config('spark.default.parallelism','4')
        .config('spark.sql.session.timeZone','UTC').config('spark.sql.ansi.enabled','false')
        .config('spark.databricks.delta.snapshotPartitions','2').config('spark.databricks.delta.properties.defaults.enableDeletionVectors','false')
        .config('spark.ui.enabled','false').config('spark.driver.memory','1g').getOrCreate())
def path(name):return str(LAKE/name)
def save(df,name):
    df.write.format('delta').mode('overwrite').option('overwriteSchema','true').save(path(name))
def load(s,name):return s.read.format('delta').load(path(name))
def merge(s,df,name,keys):
    if df.isEmpty():return
    if DeltaTable.isDeltaTable(s,path(name)):
        (DeltaTable.forPath(s,path(name)).alias('t').merge(df.alias('s'),' AND '.join(f't.{k}=s.{k}' for k in keys)).whenNotMatchedInsertAll().execute())
    else: df.write.format('delta').mode('append').save(path(name))
def quality(df,rules):
    """GE 0.18 SparkDFDataset checks before Silver. Row quarantine uses corresponding Spark predicates."""
    from great_expectations.dataset import SparkDFDataset
    ds=SparkDFDataset(df)
    results=[]
    for method,kwargs in rules:
        r=getattr(ds,method)(**kwargs,result_format='SUMMARY')
        results.append({'expectation':method,'kwargs':kwargs,'success':bool(r['success']),'result':dict(r['result'])})
    return results
