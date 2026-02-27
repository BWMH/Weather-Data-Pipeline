from airflow.sdk import dag, task, Asset
from airflow.providers.standard.operators.bash import BashOperator
from pendulum import datetime

snowflake_raw_asset = Asset("snowflake://WEATHER.RAW.WEATHER_RAW")
@dag(
    dag_id="weather_dbt_transform",
    schedule=[snowflake_raw_asset],
    catchup=False,
    tags=['weather', 'dbt', 'transform']
)
def weather_dbt_transform():
    
    run_dbt_bronze = BashOperator(
        task_id='run_dbt_bronze',
        bash_command='cd /opt/airflow/dbt/weather_db_project && dbt run --select bronze',
        env={
            'DBT_PROFILES_DIR': '/opt/airflow/dbt/weather_db_project',
            'PATH': '/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin' 
        }
    )
    
    run_dbt_bronze

weather_dbt_transform()