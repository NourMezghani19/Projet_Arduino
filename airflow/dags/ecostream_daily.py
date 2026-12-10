"""DAG quotidien : qualité -> agrégation -> évaluation -> rapport."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import ecostream_tasks as t

with DAG("ecostream_daily", start_date=datetime(2026, 12, 1), schedule="@daily",
         catchup=False, max_active_runs=1,
         default_args={"retries": 1, "retry_delay": timedelta(seconds=30)}) as dag:
    steps = [PythonOperator(task_id=name, python_callable=function,
                            op_kwargs={"ds": "{{ ds }}"})
             for name, function in [("controle_qualite", t.quality),
                                    ("agregation_station", t.aggregate),
                                    ("evaluation_modele", t.evaluate),
                                    ("rapport", t.report)]]
    steps[0] >> steps[1] >> steps[2] >> steps[3]
