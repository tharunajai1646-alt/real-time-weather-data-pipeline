select
    id as weather_record_id,
    location_name,
    region,
    country,
    COALESCE(observed_at, date::timestamp) as observed_at,
    date as observed_on,
    temperature as temperature_c,
    humidity as humidity_percent,
    wind_speed as wind_speed_kph,
    condition_text,
    cloud as cloud_cover
from {{ source('weather', 'raw_weather_data') }}
where humidity between 0 and 100
  and wind_speed >= 0
