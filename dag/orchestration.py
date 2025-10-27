from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from dotenv import load_dotenv
import os
import logging

load_dotenv()

spark_job_run_script = os.getenv("SPARK_JOB_RUN_SCRIPT")
kafka_start_script = os.getenv("KAFKA_START_SCRIPT")
job_script = os.getenv("JOB_SCRIPT")

default_args = {
    'owner': 'admin',
    'start_date': datetime(2025, 10, 18),
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

with DAG(
    dag_id='spark_streaming_controller',
    default_args=default_args,
    schedule ='*/1 * * * *',  # every 5 mins
    catchup=False,
    description="Controller DAG for continuous Kafka → Spark Streaming → Monitoring workflow",
) as dag:

    # Ensure Kafka producer is running
    start_kafka_server = BashOperator(
    task_id='start_kafka_server',
    bash_command="""
    if ! pgrep -f kafka.Kafka > /dev/null; then
      echo "Kafka server not running. Starting Kafka..."
      bash {kafka_start_script} > /tmp/kafka_server.log 2>&1 &
      echo "Kafka server started."
    else
      echo "Kafka server already running."
    fi
    """
)
    


    # Ensure Spark Streaming job is running
    start_spark_stream = BashOperator(
    task_id='start_spark_streaming_job',
    bash_command="""
    if ! pgrep -f checkout_attribution_ss.py > /dev/null; then
      echo "Spark Streaming job not running. Starting now..."
      bash {spark_job_run_script} > /tmp/spark_streaming.log 2>&1 &
      echo "Spark Streaming job started successfully."
    else
      echo "Spark Streaming job already running."
    fi
    """,
)


    # Monitor job health
    monitor_stream = BashOperator(
        task_id='monitor_streaming_job',
        bash_command="""
        if pgrep -f {spark_job} > /dev/null; then
          echo "Spark Streaming job is running fine."
        else
          echo "Spark job stopped. Triggering restart..."
          exit 1
        fi
        """,
    )

    start_kafka_server >> start_spark_stream >> monitor_stream