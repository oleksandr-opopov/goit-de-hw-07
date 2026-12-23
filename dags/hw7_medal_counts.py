"""goit-de-hw-07: count medals of a random type and check the result is fresh.

create_table -> pick_medal -> pick_medal_task -> count_{bronze|silver|gold}
             -> generate_delay -> check_for_correctness

Trigger with config {"delay_seconds": 35} to see the sensor fail.
"""
import random
import time
from datetime import datetime

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule

MYSQL_CONN_ID = "goit_mysql_db"
SCHEMA = "oleksandr_popov"
TABLE = f"{SCHEMA}.medal_counts"
SOURCE = "olympic_dataset.athlete_event_results"
MEDALS = ["Bronze", "Silver", "Gold"]
MAX_AGE_SECONDS = 30


def pick_medal():
    medal = random.choice(MEDALS)
    print(f"Picked medal: {medal}")
    return medal  # pushed to XCom


def pick_medal_task(ti):
    medal = ti.xcom_pull(task_ids="pick_medal")
    return f"count_{medal.lower()}"


def generate_delay(seconds):
    print(f"Sleeping {seconds} s")
    time.sleep(int(seconds))


with DAG(
    dag_id="oleksandr_popov_hw7_medal_counts",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    params={"delay_seconds": 5},
    tags=["oleksandr_popov", "goit-de-hw-07"],
) as dag:
    # 1. Table
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=MYSQL_CONN_ID,
        sql=[
            f"CREATE DATABASE IF NOT EXISTS {SCHEMA}",
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                medal_type VARCHAR(10) NOT NULL,
                count INT NOT NULL,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """,
        ],
    )

    # 2. Random value
    pick = PythonOperator(task_id="pick_medal", python_callable=pick_medal)

    # 3. Branch
    branch = BranchPythonOperator(task_id="pick_medal_task", python_callable=pick_medal_task)

    # 4. One counting task per medal
    count_tasks = [
        SQLExecuteQueryOperator(
            task_id=f"count_{medal.lower()}",
            conn_id=MYSQL_CONN_ID,
            sql=f"""
                INSERT INTO {TABLE} (medal_type, count, created_at)
                SELECT '{medal}', COUNT(*), NOW()
                FROM {SOURCE}
                WHERE medal = '{medal}'
            """,
        )
        for medal in MEDALS
    ]

    # 5. Delay; the two unpicked branches are skipped, so one success is enough
    delay = PythonOperator(
        task_id="generate_delay",
        python_callable=generate_delay,
        op_kwargs={"seconds": "{{ params.delay_seconds }}"},
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # 6. Newest row must be at most 30 s old; age only grows, so fail at once instead of poking
    check = SqlSensor(
        task_id="check_for_correctness",
        conn_id=MYSQL_CONN_ID,
        sql=f"SELECT TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) FROM {TABLE}",
        success=lambda age: age is not None and age <= MAX_AGE_SECONDS,
        failure=lambda age: age is None or age > MAX_AGE_SECONDS,
        poke_interval=5,
        timeout=60,
        mode="poke",
    )

    create_table >> pick >> branch >> count_tasks >> delay >> check
