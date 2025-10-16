from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'mariomi',
    'depends_on_past': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=1)
}

with DAG(
    dag_id='flights_pipeline_dag',
    default_args=default_args,
    description='Run flights pipeline: producer -> spark -> postgres -> streamlit',
    schedule_interval=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['flights','demo']
) as dag:

    produce = BashOperator(
        task_id='produce_fake_flights',
        bash_command='python /opt/airflow/scripts/producer.py --count 200'
    )

    run_spark = BashOperator(
        task_id='run_spark_stream',
        bash_command='spark-submit --master local[2] /opt/airflow/scripts/spark_stream.py'
    )

    verify_pg = BashOperator(
        task_id='verify_postgres',
        bash_command='python /opt/airflow/scripts/verify_postgres.py'
    )

    start_streamlit = BashOperator(
        task_id='start_streamlit',
        bash_command='nohup streamlit run /opt/airflow/scripts/streamlit_app.py --server.port 8501 > /opt/airflow/logs/streamlit.log 2>&1 & sleep 2'
    )

    produce >> run_spark >> verify_pg >> start_streamlit
