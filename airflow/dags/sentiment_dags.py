from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

SUBMIT = "docker exec spark bash /opt/jobs/submit.sh"

with DAG(
    "sentiment_gold_refresh",
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    max_active_runs=1,
    catchup=False,
    tags=["sentiment"],
) as refresh:

    quality = BashOperator(
        task_id="quality_check",
        bash_command=f"{SUBMIT} quality_check.py",
    )

    gold = BashOperator(
        task_id="gold_aggregate",
        bash_command=f"{SUBMIT} gold_aggregate.py",
    )

    words = BashOperator(
        task_id="top_words",
        bash_command=f"{SUBMIT} top_words.py",
    )

    history = BashOperator(
        task_id="incremental_report",
        bash_command=f"{SUBMIT} incremental_report.py",
    )

    quality >> gold >> words >> history


with DAG(
    "sentiment_retrain_weekly",
    start_date=datetime(2026, 1, 1),
    schedule="@weekly",
    catchup=False,
    tags=["sentiment", "ml"],
) as weekly:

    train = BashOperator(
        task_id="train_model",
        bash_command=f"{SUBMIT} train_model.py",
    )

    reload_stream = BashOperator(
        task_id="reload_streaming",
        bash_command="docker restart spark-silver",
    )

    archive = BashOperator(
        task_id="archive_bronze",
        bash_command=f"{SUBMIT} archive_bronze.py",
    )

    train >> reload_stream >> archive

