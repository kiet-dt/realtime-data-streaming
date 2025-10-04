import json
import logging
import sys
import uuid
import time
import requests
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from kafka import KafkaProducer

default_args = {
    'owner': 'tuankiet',
    'start_date': datetime(2025, 2, 9),
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

def get_data():
    res = requests.get("https://randomuser.me/api/")
    res = res.json()
    res = res["results"][0]

    return res

def format_data(res):
    data = {}

    location = res['location']
    data['user_id'] = str(uuid.uuid4())
    data['first_name'] = res['name']['first']
    data['last_name'] = res['name']['last']
    data['gender'] = res['gender']
    data['address'] = f"{str(location['street']['number'])} {location['street']['name']}, " \
                  f"{location['city']}, {location['state']}, {location['country']}"
    data['postcode'] = location['postcode']
    data['email'] = res['email']
    data['username'] = res['login']['username']
    data['phone'] = res['phone']
    data['picture'] = res['picture']['medium']

    return data

def stream_data():


    producer = KafkaProducer(bootstrap_servers=['broker:29092'], max_block_ms=5000)

    curr_time = datetime.now()
    while (datetime.now() - curr_time).seconds < 60:
        try:
            res = get_data()
            data = format_data(res)

            producer.send('user_created', json.dumps(data).encode('utf-8'))
        except Exception as e:
            logging.error(e)
            continue
        # print(json.dumps(data, indent=3))
with DAG(
    dag_id='user_automation',
    default_args=default_args,
    schedule_interval='@daily',
    description='Daily user automation',
    catchup=False
) as dag:
    streaming_task = PythonOperator(
        task_id='stream_data_from_api',
        python_callable=stream_data,
    )

    streaming_task