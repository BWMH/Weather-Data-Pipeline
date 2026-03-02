from airflow.sdk import dag, Asset
from airflow.providers.standard.operators.bash import BashOperator

snowflake_raw_asset = Asset("snowflake://WEATHER.RAW.WEATHER_RAW")

@dag(
    dag_id="weather_source_freshness_check",
    schedule=[snowflake_raw_asset],
    catchup=False,
    tags=['weather', 'dbt', 'transform','raw']
)
def weather_source_freshness_check():

    check_freshness = BashOperator(
        task_id='check_source_freshness',
        bash_command='cd /opt/airflow/dbt/weather_db_project && dbt source freshness',
        env={
            'DBT_PROFILES_DIR': '/opt/airflow/dbt/weather_db_project',
            'PATH': '/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin'
        }
    )


    check_freshness 
weather_source_freshness_check()