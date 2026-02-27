import boto3
from pendulum import datetime
import json
import requests
import os
from airflow.sdk import dag, task
CITIES = [
            "London,GB",
            "New York,US",
            "Los Angeles,US",
            "Victoria,HK",
            "Tokyo,JP",
            "New Taipei City,TW",
            "Sydney,AU",
            "Singapore,SG",
            "Dubai,AE",
            "Berlin,DE",
            "Toronto,CA"
        ]
@dag(
            dag_id = "weather_api_to_s3",
            start_date = datetime(year=2026, month=2, day=19, tz="America/Los_Angeles"),
            schedule = "@hourly",
            end_date = datetime(year=2026, month=3, day=31, tz="America/Los_Angeles"),
            is_paused_upon_creation=False,
            catchup = False,
            tags=['weather', 'aws'],
            default_args={
                'retries': 3,             
                'retry_delay': 300,        
            }
)
def API_to_AWS_Dag():
    @task.python
    def get_credentials():
        return {
            'OPENWEATHER_API_KEY': os.getenv("OPENWEATHER_API_KEY"),
            'BUCKET': os.getenv("S3_BUCKET"),
            'REGION': os.getenv("AWS_REGION")
        }
    @task.python
    def upload_weather_to_s3(creds: dict, **context):
        s3_client = boto3.client('s3', region_name=creds['REGION'])
        url = "http://api.openweathermap.org/data/2.5/weather"
        
        # Use logical_date (execution time) for filenames to allow backfilling
        logical_date = context['logical_date']
        date_str = logical_date.strftime('%Y%m%d')
        timestamp = logical_date.strftime("%H%M%S")

        for city in CITIES:
            params = {
                'q': city,
                'appid': creds['OPENWEATHER_API_KEY'],
                'units': 'metric'
            }
            
            try:
                response = requests.get(url, params=params)
                response.raise_for_status()
                weather_json = response.json()

                city_folder = city.split(',')[0].replace(" ", "_")
                file_key = f"source/weather/date={date_str}/city={city_folder}/{timestamp}.json"

                s3_client.put_object(
                    Bucket=creds['BUCKET'],
                    Key=file_key,
                    Body=json.dumps(weather_json),
                    ContentType='application/json'
                )
                print(f"Uploaded {city} to {file_key}")

            except Exception as e:
                print(f"Failed {city}: {e}")
    creds = get_credentials()
    upload_weather_to_s3(creds)

API_to_AWS_Dag()