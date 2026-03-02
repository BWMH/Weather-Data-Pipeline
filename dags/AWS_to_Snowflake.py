from airflow.sdk import dag, task, Asset
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from pendulum import datetime
from datetime import timedelta

snowflake_raw_asset = Asset("snowflake://WEATHER.RAW.WEATHER_RAW")
@dag(
    dag_id="weather_s3_to_snowflake",
    start_date=datetime(2026, 2, 19, tz="UTC"),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    tags=['weather', 'snowflake']
)
def weather_s3_to_snowflake():
    
    @task(outlets=[snowflake_raw_asset])
    def load_to_snowflake(**context):
        ds_nodash = (context['logical_date'] - timedelta(days=1)).strftime('%Y%m%d')
        
        hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        
        sql = f"""
        COPY INTO WEATHER.RAW.WEATHER_RAW (raw_json, file_name)
        FROM (
            SELECT 
                $1 AS raw_json,
                METADATA$FILENAME AS file_name
            FROM @WEATHER.RAW.WEATHER_S3_STAGE
        )
        PATTERN = '.*date={ds_nodash}/.*\\.json'
        FILE_FORMAT = (TYPE = 'JSON')
        ON_ERROR = 'CONTINUE'
        FORCE = FALSE;
        """
        
        hook.run(sql, autocommit=True)
        print(f"✅ Loaded data for {ds_nodash}")
        return f"Success: {ds_nodash}"
    
    load_to_snowflake()

weather_s3_to_snowflake()