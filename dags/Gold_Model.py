from airflow.sdk import dag, task, Asset
from airflow.providers.standard.operators.bash import BashOperator
from pendulum import datetime

silver_asset = Asset("snowflake://WEATHER.SILVER.WEATHER_OBSERVATIONS")
@dag(
    dag_id="weather_dbt_transform_gold",
    schedule=[silver_asset],
    catchup=False,
    tags=['weather', 'dbt', 'transform', 'gold']
)
def weather_dbt_transform_gold():
    
    run_dbt_gold = BashOperator(
        task_id='run_dbt_gold_fact',
        bash_command='cd /opt/airflow/dbt/weather_db_project && dbt build --select gold',
        env={
            'DBT_PROFILES_DIR': '/opt/airflow/dbt/weather_db_project',
            'PATH': '/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin' 
        }
    )

    run_dbt_gold

weather_dbt_transform_gold()