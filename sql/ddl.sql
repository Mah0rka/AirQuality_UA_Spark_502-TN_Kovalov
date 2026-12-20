-- DWH якості повітря: схема "зірка" (Kimball). Факт - погодинний вимір у місті.
DROP SCHEMA IF EXISTS dwh CASCADE;
CREATE SCHEMA dwh;

CREATE TABLE dwh.dim_city (
    city_key     SMALLINT PRIMARY KEY,
    city_id      VARCHAR(20) NOT NULL UNIQUE,
    city_name    VARCHAR(50) NOT NULL,
    oblast       VARCHAR(50) NOT NULL,
    region       VARCHAR(20) NOT NULL,
    latitude     NUMERIC(8,4) NOT NULL,
    longitude    NUMERIC(8,4) NOT NULL,
    grid_lat     NUMERIC(8,4),
    grid_lon     NUMERIC(8,4),
    elevation_m  NUMERIC(6,1)
);

CREATE TABLE dwh.dim_date (
    date_key          INTEGER PRIMARY KEY,          -- YYYYMMDD
    full_date         DATE NOT NULL UNIQUE,
    year              SMALLINT NOT NULL,
    quarter           SMALLINT NOT NULL,
    month             SMALLINT NOT NULL,
    month_name        VARCHAR(12) NOT NULL,
    day_of_month      SMALLINT NOT NULL,
    day_of_week       SMALLINT NOT NULL,            -- 1 = понеділок
    day_name          VARCHAR(12) NOT NULL,
    is_weekend        BOOLEAN NOT NULL,
    season            VARCHAR(10) NOT NULL,         -- зима / весна / літо / осінь
    is_heating_season BOOLEAN NOT NULL              -- 15.10 - 15.04
);

CREATE TABLE dwh.dim_time (
    time_key     SMALLINT PRIMARY KEY,              -- година 0-23 за київським часом
    hour         SMALLINT NOT NULL,
    part_of_day  VARCHAR(10) NOT NULL,
    is_rush_hour BOOLEAN NOT NULL                   -- 7-9 і 17-19
);

CREATE TABLE dwh.fact_air_quality_hourly (
    city_key      SMALLINT NOT NULL REFERENCES dwh.dim_city,
    ts_utc        TIMESTAMP NOT NULL,
    date_key      INTEGER  NOT NULL REFERENCES dwh.dim_date,
    time_key      SMALLINT NOT NULL REFERENCES dwh.dim_time,
    pm2_5         NUMERIC(7,2),
    pm10          NUMERIC(7,2),
    no2           NUMERIC(7,2),
    temp_c        NUMERIC(5,1),
    rh_pct        NUMERIC(5,1),
    precip_mm     NUMERIC(6,2),
    pressure_hpa  NUMERIC(6,1),
    wind_kmh      NUMERIC(5,1),
    wind_dir_deg  NUMERIC(5,1),
    cloud_pct     NUMERIC(5,1),
    blh_m         NUMERIC(7,1),
    is_imputed    BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (city_key, ts_utc)                  -- UTC, бо при переході на літній/зимовий час
);                                                  -- місцеві години повторюються або зникають
CREATE INDEX ix_fact_aq_date ON dwh.fact_air_quality_hourly (date_key);
CREATE INDEX ix_fact_aq_city_date ON dwh.fact_air_quality_hourly (city_key, date_key);

-- результати ML-підсистеми
CREATE TABLE dwh.fact_pm25_forecast (
    city_key       SMALLINT NOT NULL REFERENCES dwh.dim_city,
    target_ts_utc  TIMESTAMP NOT NULL,              -- година, на яку прогноз
    date_key       INTEGER  NOT NULL REFERENCES dwh.dim_date,
    time_key       SMALLINT NOT NULL REFERENCES dwh.dim_time,
    horizon_h      SMALLINT NOT NULL,
    pm25_pred      NUMERIC(7,2) NOT NULL,
    pm25_actual    NUMERIC(7,2),
    model_name     VARCHAR(60) NOT NULL,
    model_version  VARCHAR(10) NOT NULL,
    created_at     TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (city_key, target_ts_utc, model_name, model_version)
);

CREATE TABLE dwh.fact_pollution_spike (
    city_key       SMALLINT NOT NULL REFERENCES dwh.dim_city,
    ts_utc         TIMESTAMP NOT NULL,
    date_key       INTEGER  NOT NULL REFERENCES dwh.dim_date,
    time_key       SMALLINT NOT NULL REFERENCES dwh.dim_time,
    pm2_5          NUMERIC(7,2) NOT NULL,
    robust_score   NUMERIC(8,2),
    iforest_score  NUMERIC(8,4),
    is_spike_stat  BOOLEAN NOT NULL,
    is_spike_ml    BOOLEAN NOT NULL,
    episode_id     INTEGER,
    PRIMARY KEY (city_key, ts_utc)
);
