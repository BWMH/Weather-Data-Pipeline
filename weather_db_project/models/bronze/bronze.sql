{{
    config(
        materialized='incremental',
        unique_key='observation_id',
        schema='bronze'
    )
}}


SELECT
    -- Generate unique ID
    {{ dbt_utils.generate_surrogate_key(['raw_json:id', 'raw_json:dt']) }} AS observation_id,
    -- Location info
    raw_json:id::INT AS city_id,
    raw_json:name::STRING AS city_name,
    raw_json:coord.lat::FLOAT AS latitude,
    raw_json:coord.lon::FLOAT AS longitude,
    raw_json:sys.country::STRING AS country_code,
    raw_json:timezone::INT AS timezone_offset,
    
    -- Timestamp
    raw_json:dt::INT AS observation_unix_time,
    TO_TIMESTAMP(raw_json:dt::INT) AS observation_timestamp,
    
    -- Temperature (main)
    raw_json:main.temp::FLOAT AS temperature,
    raw_json:main.feels_like::FLOAT AS feels_like,
    raw_json:main.temp_min::FLOAT AS temp_min,
    raw_json:main.temp_max::FLOAT AS temp_max,
    raw_json:main.pressure::INT AS pressure,
    raw_json:main.humidity::INT AS humidity,
    raw_json:main.sea_level::INT AS sea_level_pressure,
    raw_json:main.grnd_level::INT AS ground_level_pressure,
    
    -- Visibility
    raw_json:visibility::INT AS visibility,
    
    -- Wind
    raw_json:wind.speed::FLOAT AS wind_speed,
    raw_json:wind.deg::INT AS wind_direction,
    raw_json:wind.gust::FLOAT AS wind_gust,
    
    -- Clouds
    raw_json:clouds.all::INT AS cloudiness,
    
    -- Weather condition (first element of array)
    raw_json:weather[0].id::INT AS weather_condition_id,
    raw_json:weather[0].main::STRING AS weather_main,
    raw_json:weather[0].description::STRING AS weather_description,
    raw_json:weather[0].icon::STRING AS weather_icon,
    
    -- Rain (optional - may be null)
    raw_json:rain."1h"::FLOAT AS rain_1h,
    
    -- Snow (optional - may be null)
    raw_json:snow."1h"::FLOAT AS snow_1h,
    
    -- Sun times
    raw_json:sys.sunrise::INT AS sunrise_unix,
    raw_json:sys.sunset::INT AS sunset_unix,
    TO_TIMESTAMP(raw_json:sys.sunrise::INT) AS sunrise_time,
    TO_TIMESTAMP(raw_json:sys.sunset::INT) AS sunset_time,
    
    -- Metadata
    file_name,
    loaded_at,
    CURRENT_TIMESTAMP() AS transformed_at

FROM {{ source('raw', 'WEATHER_RAW') }}

{% if is_incremental() %}

where loaded_at > (select coalesce(max(loaded_at),'1900-01-01') from {{ this }} )

{% endif %}