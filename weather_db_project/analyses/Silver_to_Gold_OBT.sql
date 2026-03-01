SELECT
    CITY_ID,
    CITY_NAME,
    COUNTRY_CODE,
    OBSERVATION_DATE,
    AVG(TEMP_CELSIUS)       AS avg_temp_celsius,
    MAX(TEMP_CELSIUS)       AS max_temp_celsius,
    MIN(TEMP_CELSIUS)       AS min_temp_celsius,
    AVG(HUMIDITY)           AS avg_humidity,
    AVG(WIND_SPEED)         AS avg_wind_speed,
    SUM(RAIN_1H)         AS total_rain_mm,
    SUM(SNOW_1H)         AS total_snow_mm,
    COUNT(*)                AS observation_count
FROM {{ ref('silver') }}
GROUP BY 1, 2, 3, 4
ORDER BY 1, 4