from dotenv import load_dotenv
import os
import logging
import boto3
from botocore.exceptions import ClientError
from datetime import datetime
import json
import requests

# Load environment variables from .env file
load_dotenv()

# Get credentials from environment
OPEN_WEATHER_API_KEY = os.getenv('OPEN_WEATHER_API_KEY')
S3_BUCKET = os.getenv('S3_BUCKET')
AWS_REGION = os.getenv('AWS_REGION')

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

def fetch_and_upload_weather():
    s3_client = boto3.client(
        's3',
        region_name=AWS_REGION
    )

    url = "http://api.openweathermap.org/data/2.5/weather"
    
    now_utc = datetime.now(datetime.UTC)
    timestamp = now_utc.strftime("%Y%m%d_%H%M%S")
    date_str = now_utc.strftime('%Y%m%d')

    for city in CITIES:
        params = {
            'q': city,
            'appid': OPEN_WEATHER_API_KEY,
            'units': 'metric'
        }
        
        try:
            # 1. Fetch data
            response = requests.get(url, params=params)
            response.raise_for_status() # Raise error for bad status codes
            data = response.json()

            # 2. Prepare S3 Path (organized by city and date)
            
            
            city_folder = city.split(',')[0].replace(" ", "_")
            file_key = f"source/weather/{date_str}/{city_folder}/{timestamp}.json"

            # 3. Upload to S3
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=file_key,
                Body=json.dumps(data),
                ContentType='application/json'
            )
            print(f"Successfully uploaded {city} to {file_key}")

        except Exception as e:
            print(f"Failed to process {city}: {e}")

fetch_and_upload_weather()