from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor
from airflow.operators.python import PythonOperator
import os,json,time
from pathlib import Path
MODE=os.getenv('SMARTBIKE_MODE','demo');RUN=Path('/app/runtime')/MODE

def ready():
    try:
        d=json.loads((RUN/'decision.json').read_text());return bool(d['rows']) and time.time()-d['generated_at']<300
    except (FileNotFoundError,ValueError,KeyError):return False

def verify():
    for name in ['quality_batch.json','ml_metrics.json','decision.json','metrics.json']:
        assert (RUN/name).is_file(),f'Missing {name}'
    assert ready(),'Streaming data is stale'
    print('Verified training, quality, Gold decision and monitoring publications.')
with DAG('smartbike_end_to_end',start_date=datetime(2024,1,1),schedule=None,catchup=False,max_active_runs=1,default_args={'retries':0},tags=['smartbike']) as dag:
    prepare=BashOperator(task_id='prepare_data',bash_command='python /app/src/prepare.py')
    batch=BashOperator(task_id='bronze_silver_gold_train_mlflow',bash_command='python /app/src/batch.py',execution_timeout=timedelta(minutes=45))
    wait=PythonSensor(task_id='wait_for_cdc_gold_dashboard',python_callable=ready,poke_interval=15,timeout=900,mode='reschedule')
    check=PythonOperator(task_id='verify_delivery',python_callable=verify)
    prepare >> batch >> wait >> check
with DAG('smartbike_monitoring',start_date=datetime(2024,1,1),schedule=None,catchup=False,tags=['smartbike']) as health:
    PythonOperator(task_id='verify_pipeline',python_callable=verify)
