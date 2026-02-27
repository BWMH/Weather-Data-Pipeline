select
  *
from {{ source('raw', 'WEATHER_RAW') }}
limit 1
