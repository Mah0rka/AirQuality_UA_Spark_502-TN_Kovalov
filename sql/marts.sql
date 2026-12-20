-- Вітрини (data marts) поверх зірки: те, що бачить аналітик або BI-інструмент.

-- добові середні: з ними порівнюємо добові рекомендації ВООЗ 2021
CREATE OR REPLACE VIEW dwh.mart_city_daily AS
SELECT c.city_name, d.full_date, d.year, d.month, d.season, d.is_heating_season,
       AVG(f.pm2_5) AS pm25_avg, MAX(f.pm2_5) AS pm25_max,
       AVG(f.pm10)  AS pm10_avg, AVG(f.no2) AS no2_avg,
       COUNT(*) AS hours
FROM dwh.fact_air_quality_hourly f
JOIN dwh.dim_city c ON c.city_key = f.city_key
JOIN dwh.dim_date d ON d.date_key = f.date_key
GROUP BY c.city_name, d.full_date, d.year, d.month, d.season, d.is_heating_season;

-- місто x сезон: головний звіт роботи
CREATE OR REPLACE VIEW dwh.mart_city_season AS
SELECT city_name, season,
       ROUND(AVG(pm25_avg)::numeric, 1) AS pm25_avg,
       ROUND(AVG(pm10_avg)::numeric, 1) AS pm10_avg,
       ROUND(AVG(no2_avg)::numeric, 1)  AS no2_avg,
       ROUND(MAX(pm25_max)::numeric, 1) AS pm25_max_hour,
       COUNT(*) AS days,
       SUM(CASE WHEN pm25_avg > 15 THEN 1 ELSE 0 END) AS days_pm25_over_who,
       ROUND(100.0 * SUM(CASE WHEN pm25_avg > 15 THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_days_over_who
FROM dwh.mart_city_daily
GROUP BY city_name, season;

-- місто x місяць (для теплової карти)
CREATE OR REPLACE VIEW dwh.mart_city_month AS
SELECT city_name, month, ROUND(AVG(pm25_avg)::numeric, 1) AS pm25_avg, ROUND(AVG(no2_avg)::numeric, 1) AS no2_avg
FROM dwh.mart_city_daily
GROUP BY city_name, month;

-- середньорічні значення проти річних рекомендацій ВООЗ (5 / 15 / 10 мкг/м3)
CREATE OR REPLACE VIEW dwh.mart_city_year AS
SELECT c.city_name, d.year,
       ROUND(AVG(f.pm2_5)::numeric, 1) AS pm25_avg,
       ROUND(AVG(f.pm10)::numeric, 1)  AS pm10_avg,
       ROUND(AVG(f.no2)::numeric, 1)   AS no2_avg
FROM dwh.fact_air_quality_hourly f
JOIN dwh.dim_city c ON c.city_key = f.city_key
JOIN dwh.dim_date d ON d.date_key = f.date_key
GROUP BY c.city_name, d.year;

-- добовий профіль NO2 (транспорт: ранкові та вечірні піки)
CREATE OR REPLACE VIEW dwh.mart_hourly_profile AS
SELECT c.city_name, t.hour, t.is_rush_hour,
       ROUND(AVG(f.no2)::numeric, 1) AS no2_avg, ROUND(AVG(f.pm2_5)::numeric, 1) AS pm25_avg
FROM dwh.fact_air_quality_hourly f
JOIN dwh.dim_city c ON c.city_key = f.city_key
JOIN dwh.dim_time t ON t.time_key = f.time_key
GROUP BY c.city_name, t.hour, t.is_rush_hour;
