from airflow.sdk import dag, task, Asset
from airflow.providers.standard.operators.bash import BashOperator
from pendulum import datetime

bronze_asset = Asset("snowflake://WEATHER.BRONZE.WEATHER_OBSERVATIONS")
silver_asset = Asset("snowflake://WEATHER.SILVER.WEATHER_OBSERVATIONS")
@dag(
    dag_id="weather_dbt_transform_silver",
    schedule=[bronze_asset],
    catchup=False,
    tags=['weather', 'dbt', 'transform', 'silver']
)
def weather_dbt_transform_silver():
    
    run_dbt_silver = BashOperator(
        task_id='run_dbt_silver',
        bash_command='cd /opt/airflow/dbt/weather_db_project && dbt build --select silver',
        env={
            'DBT_PROFILES_DIR': '/opt/airflow/dbt/weather_db_project',
            'PATH': '/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin' 
        },
        outlets=[silver_asset]
    )
    
    run_dbt_silver

weather_dbt_transform_silver()