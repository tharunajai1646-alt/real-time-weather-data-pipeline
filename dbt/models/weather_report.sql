{{ config(materialized='table') }}

select
    location_name,
    region,
    country,
    observed_on,
    count(*) as observation_count,
    max(observed_at) as latest_observation_at,
    round(avg(temperature_c)::numeric, 2) as average_temperature_c,
    min(temperature_c) as minimum_temperature_c,
    max(temperature_c) as maximum_temperature_c,
    round(avg(humidity_percent)::numeric, 2) as average_humidity_percent,
    round(avg(wind_speed_kph)::numeric, 2) as average_wind_speed_kph,
    round(avg(cloud_cover)::numeric, 2) as average_cloud_cover
from {{ ref('staging') }}
group by location_name, region, country, observed_on
