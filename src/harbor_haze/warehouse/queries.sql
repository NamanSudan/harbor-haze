-- Example queries for the report and the demo. Open a shell with `make warehouse-psql` and paste them
-- in one at a time.

-- 1. Coverage: how much PM2.5 data do we have per monitor and year?
SELECT s.site_id, t.year, COUNT(*) AS hourly_rows,
       ROUND(AVG(f.value)::numeric, 2) AS mean_pm25
FROM fact_air_quality f
JOIN dim_parameter p ON p.parameter_key = f.parameter_key AND p.param = 'pm25'
JOIN dim_station s   ON s.station_key = f.station_key
JOIN dim_time t      ON t.time_key = f.time_key
GROUP BY s.site_id, t.year
ORDER BY s.site_id, t.year;

-- 2. Daily pattern: average PM2.5 by local hour of day.
SELECT t.hour_local, ROUND(AVG(f.value)::numeric, 2) AS mean_pm25, COUNT(*) AS n
FROM fact_air_quality f
JOIN dim_parameter p ON p.parameter_key = f.parameter_key AND p.param = 'pm25'
JOIN dim_time t      ON t.time_key = f.time_key
GROUP BY t.hour_local
ORDER BY t.hour_local;

-- 3. Smoke effect: PM2.5 on smoke-density days (NULL = no HMS file, i.e. unknown).
SELECT sm.smoke_density, COUNT(*) AS n, ROUND(AVG(f.value)::numeric, 2) AS mean_pm25
FROM fact_air_quality f
JOIN dim_parameter p ON p.parameter_key = f.parameter_key AND p.param = 'pm25'
LEFT JOIN dim_smoke sm ON sm.date_key = f.smoke_key
GROUP BY sm.smoke_density
ORDER BY sm.smoke_density NULLS LAST;

-- 4. Ship signal: PM2.5 by cargo + tanker vessel-cells near the monitor. Counts are summed over 0.02-degree
--    cells, so a moving ship can count more than once: an activity index, not a headcount (see query 5).
SELECT CASE WHEN v.vessel_key IS NULL THEN '0 (no ship rows)'
            WHEN v.n_cargo + v.n_tanker = 0 THEN '0 cargo/tanker'
            WHEN v.n_cargo + v.n_tanker < 50 THEN '1-49'
            WHEN v.n_cargo + v.n_tanker < 200 THEN '50-199'
            ELSE '200+' END AS cargo_tanker_vessel_cells,
       COUNT(*) AS n, ROUND(AVG(f.value)::numeric, 2) AS mean_pm25
FROM fact_air_quality f
JOIN dim_parameter p ON p.parameter_key = f.parameter_key AND p.param = 'pm25'
LEFT JOIN fact_vessel_activity_hourly v ON v.vessel_key = f.vessel_key
GROUP BY 1
ORDER BY MIN(COALESCE(v.n_cargo + v.n_tanker, 0));

-- 5. The two windows side by side (anchorage queue in fall 2021 vs after it ended in fall 2024).
-- NOTE: PM2.5 at 06-037-4009 exists only in 2024 and at 06-037-4004 (about 0.4 km away) only in 2021, so the two
-- years compare different monitors at what is effectively one Long Beach location. Hence the grouping by site.
-- Anchored ships come from the bay-wide table (each vessel once per hour), and AIS-outage hours are excluded.
SELECT s.site_id, t.year,
       ROUND(AVG(f.value)::numeric, 2)                        AS mean_pm25,
       ROUND(AVG(b.n_cargo_tanker_anchored)::numeric, 1)      AS mean_anchored_cargo_tanker_bay,
       COUNT(*)                                               AS n
FROM fact_air_quality f
JOIN dim_parameter p ON p.parameter_key = f.parameter_key AND p.param = 'pm25'
JOIN dim_station s   ON s.station_key = f.station_key
JOIN dim_time t      ON t.time_key = f.time_key
JOIN fact_bay_activity_hourly b ON b.time_key = f.time_key AND b.low_coverage = false
GROUP BY s.site_id, t.year
ORDER BY s.site_id, t.year;

-- 6. Data quality: how many fact rows have a weather / vessel / smoke link?
SELECT COUNT(*)                                        AS fact_rows,
       ROUND(100.0 * COUNT(weather_key) / COUNT(*), 1) AS pct_with_weather,
       ROUND(100.0 * COUNT(vessel_key)  / COUNT(*), 1) AS pct_with_vessel_row,
       ROUND(100.0 * COUNT(smoke_key)   / COUNT(*), 1) AS pct_with_smoke_day
FROM fact_air_quality;

-- 7. Data quality: negative or implausible readings.
SELECT p.param, COUNT(*) FILTER (WHERE f.value < 0)   AS negative,
                COUNT(*) FILTER (WHERE f.value > 500) AS above_500,
                COUNT(*) FILTER (WHERE f.value IS NULL) AS null_value
FROM fact_air_quality f
JOIN dim_parameter p ON p.parameter_key = f.parameter_key
GROUP BY p.param;

-- 8. The hourly modeling view: one row per hour, none missing, and what is usable for the NO2 question.
SELECT COUNT(*)                                                         AS hours,
       COUNT(*) FILTER (WHERE low_coverage)                             AS low_coverage_hours,
       COUNT(*) FILTER (WHERE no2_lb_4009 IS NOT NULL)                  AS no2_4009_hours,
       COUNT(*) FILTER (WHERE no2_lb_4009 IS NOT NULL AND low_coverage = false
                        AND site_wind_direction IS NOT NULL)            AS usable_with_monitor_wind,
       COUNT(*) FILTER (WHERE no2_lb_4009 IS NOT NULL AND low_coverage = false
                        AND lgb_wind_direction IS NOT NULL)             AS usable_with_airport_wind
FROM v_hourly_model;
