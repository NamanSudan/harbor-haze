-- Two model views.
--   v_hourly_model  one row per UTC hour (every hour of the study window), the outcomes side by side:
--                   NO2 at Long Beach (4009) and Compton (1302), PM2.5 at the two Long Beach monitors,
--                   bay-wide ship counts, and wind from both the airport (LGB) and the monitor (4009).
--   v_pm25_model    one row per PM2.5 reading with everything joined on (monitor-level ship counts).
-- Ship counts are NULL, not 0, in hours without AIS data (bay low_coverage): an outage is not "no ships".
-- A model should drop those rows or treat the NULLs as missing.

CREATE OR REPLACE VIEW v_hourly_model AS
WITH aq AS (
  SELECT f.time_key,
         MAX(f.value) FILTER (WHERE s.site_id = '06-037-4009' AND p.param = 'no2')  AS no2_lb_4009,
         MAX(f.value) FILTER (WHERE s.site_id = '06-037-1302' AND p.param = 'no2')  AS no2_compton_1302,
         MAX(f.value) FILTER (WHERE s.site_id = '06-037-4009' AND p.param = 'pm25') AS pm25_lb_4009,
         MAX(f.value) FILTER (WHERE s.site_id = '06-037-4004' AND p.param = 'pm25') AS pm25_lb_4004
  FROM fact_air_quality f
  JOIN dim_station s   ON s.station_key = f.station_key
  JOIN dim_parameter p ON p.parameter_key = f.parameter_key
  GROUP BY f.time_key),
sw AS (  -- wind measured at the Long Beach NO2 monitor (knots)
  SELECT w.time_key, w.wind_direction, w.wind_speed_knots
  FROM fact_site_wind_hourly w
  JOIN dim_station s ON s.station_key = w.station_key
  WHERE s.site_id = '06-037-4009')
SELECT t.time_key, t.ts_utc, t.ts_local, t.hour_local, t.dow_local, t.is_weekend_local,
       aq.no2_lb_4009, aq.no2_compton_1302, aq.pm25_lb_4009, aq.pm25_lb_4004,
       CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE b.n_cargo_tanker_anchored END AS n_cargo_tanker_anchored,
       b.n_pings AS bay_n_pings,
       b.low_coverage,
       w.wind_speed     AS lgb_wind_speed_ms,
       w.wind_direction AS lgb_wind_direction,
       w.wind_calm      AS lgb_wind_calm,
       w.wind_u, w.wind_v,
       sw.wind_direction   AS site_wind_direction,
       sw.wind_speed_knots AS site_wind_speed_knots
FROM dim_time t
LEFT JOIN aq                          ON aq.time_key = t.time_key
LEFT JOIN fact_bay_activity_hourly b  ON b.time_key = t.time_key
LEFT JOIN fact_weather_hourly w       ON w.time_key = t.time_key AND w.wx_station = 'LGB'
LEFT JOIN sw                          ON sw.time_key = t.time_key;

-- One flat row per PM2.5 reading. The modeling step can read this view (or its export) instead of
-- re-joining the star. Monitor-level ship counts sum 0.02-degree cells, so a moving ship can count twice:
-- use the bay_* columns (each vessel once per hour) for headcounts.
CREATE OR REPLACE VIEW v_pm25_model AS
SELECT
    t.ts_utc,
    t.ts_local,
    t.hour_local,
    t.dow_local,
    t.is_weekend_local,
    s.site_id,
    f.value                                   AS pm25,
    f.n_poc,
    w.temperature,
    w.relative_humidity,
    w.wind_speed,
    w.wind_direction,
    w.wind_calm,
    w.wind_u,
    w.wind_v,
    sw.wind_direction                         AS site_wind_direction,
    sw.wind_speed_knots                       AS site_wind_speed_knots,
    w.precipitation,
    sm.smoke_density,
    (v.vessel_key IS NOT NULL)                AS has_vessel_row,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_pings, 0) END AS n_pings,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_vessels, 0) END AS n_vessels,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_stationary, 0) END AS n_stationary,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_underway, 0) END AS n_underway,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_cargo, 0) END AS n_cargo,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_tanker, 0) END AS n_tanker,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_passenger, 0) END AS n_passenger,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_tug, 0) END AS n_tug,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_cargo_tanker, 0) END AS n_cargo_tanker,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_cargo_tanker_stationary, 0) END AS n_cargo_tanker_stationary,
    CASE WHEN b.low_coverage IS NOT FALSE THEN NULL ELSE COALESCE(v.n_cargo_tanker_anchored, 0) END AS n_cargo_tanker_anchored,
    v.mean_sog,
    v.mean_sog_underway,
    CASE WHEN b.low_coverage THEN NULL ELSE b.n_vessels END AS bay_n_vessels,
    CASE WHEN b.low_coverage THEN NULL ELSE b.n_cargo_tanker END AS bay_n_cargo_tanker,
    CASE WHEN b.low_coverage THEN NULL ELSE b.n_cargo_tanker_stationary END AS bay_n_cargo_tanker_stationary,
    CASE WHEN b.low_coverage THEN NULL ELSE b.n_cargo_tanker_anchored END AS bay_n_cargo_tanker_anchored,
    b.low_coverage                            AS bay_low_coverage
FROM fact_air_quality f
JOIN dim_parameter p                       ON p.parameter_key = f.parameter_key AND p.param = 'pm25'
JOIN dim_time t                            ON t.time_key = f.time_key
JOIN dim_station s                         ON s.station_key = f.station_key
LEFT JOIN fact_weather_hourly w            ON w.weather_key = f.weather_key
LEFT JOIN dim_smoke sm                     ON sm.date_key = f.smoke_key
LEFT JOIN fact_vessel_activity_hourly v    ON v.vessel_key = f.vessel_key
LEFT JOIN fact_bay_activity_hourly b       ON b.time_key = f.time_key
LEFT JOIN fact_site_wind_hourly sw         ON sw.station_key = f.station_key AND sw.time_key = f.time_key;
