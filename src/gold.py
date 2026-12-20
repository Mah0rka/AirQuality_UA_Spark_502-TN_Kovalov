"""Load: Silver -> Gold (схема "зірка" у Parquet) і завантаження в DWH PostgreSQL."""
from pyspark.sql import functions as F

from src.common import GOLD, JDBC_PROPS, JDBC_URL, ROOT, SETTINGS, SILVER, run_sql_file

MONTHS = ["січень", "лютий", "березень", "квітень", "травень", "червень",
          "липень", "серпень", "вересень", "жовтень", "листопад", "грудень"]
DAYS = ["понеділок", "вівторок", "середа", "четвер", "пʼятниця", "субота", "неділя"]
MEASURES = ["pm2_5", "pm10", "no2", "temp_c", "rh_pct", "precip_mm", "pressure_hpa",
            "wind_kmh", "wind_dir_deg", "cloud_pct", "blh_m"]


def arr(values):
    return F.array(*[F.lit(v) for v in values])


def dim_city(spark):
    rows = [(i + 1, c["city_id"], c["name"], c["oblast"], c["region"], c["lat"], c["lon"])
            for i, c in enumerate(SETTINGS["cities"])]
    cities = spark.createDataFrame(rows, "city_key short, city_id string, city_name string, oblast string, "
                                         "region string, latitude double, longitude double")
    geo = spark.read.parquet(str(SILVER / "city_geo"))
    return cities.join(geo, "city_id", "left")


def dim_date(spark, silver):
    b = silver.agg(F.min(F.to_date("ts_local")).alias("d0"), F.max(F.to_date("ts_local")).alias("d1"))
    d = b.select(F.explode(F.sequence("d0", "d1")).alias("full_date"))
    m, md = F.month("full_date"), F.month("full_date") * 100 + F.dayofmonth("full_date")
    dow = F.dayofweek("full_date")                      # у Spark 1 = неділя
    dow_mon = F.when(dow == 1, 7).otherwise(dow - 1)    # робимо 1 = понеділок
    return d.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").cast("short").alias("year"),
        F.quarter("full_date").cast("short").alias("quarter"),
        m.cast("short").alias("month"),
        F.element_at(arr(MONTHS), m).alias("month_name"),
        F.dayofmonth("full_date").cast("short").alias("day_of_month"),
        dow_mon.cast("short").alias("day_of_week"),
        F.element_at(arr(DAYS), dow_mon).alias("day_name"),
        (dow_mon >= 6).alias("is_weekend"),
        F.when(m.isin(12, 1, 2), "зима").when(m.isin(3, 4, 5), "весна")
         .when(m.isin(6, 7, 8), "літо").otherwise("осінь").alias("season"),
        ((md >= 1015) | (md <= 415)).alias("is_heating_season"),
    )


def dim_time(spark):
    h = spark.range(24).select(F.col("id").cast("short").alias("hour"))
    return h.select(
        F.col("hour").alias("time_key"), "hour",
        F.when(F.col("hour") < 6, "ніч").when(F.col("hour") < 12, "ранок")
         .when(F.col("hour") < 18, "день").otherwise("вечір").alias("part_of_day"),
        F.col("hour").isin(7, 8, 9, 17, 18, 19).alias("is_rush_hour"),
    )


def fact(silver, cities):
    imputed = F.col("pm2_5_imputed") | F.col("pm10_imputed") | F.col("no2_imputed")
    return (silver.join(cities.select("city_id", "city_key"), "city_id")
            .select("city_key", "ts_utc",
                    F.date_format("ts_local", "yyyyMMdd").cast("int").alias("date_key"),
                    F.hour("ts_local").cast("short").alias("time_key"),
                    *[F.round(c, 2).alias(c) for c in MEASURES],
                    F.coalesce(imputed, F.lit(False)).alias("is_imputed")))


def write_jdbc(df, table):
    (df.write.mode("append").option("batchsize", 10000)
     .jdbc(JDBC_URL, f"dwh.{table}", properties=JDBC_PROPS))


def run(spark, load_dwh=True):
    silver = spark.read.parquet(str(SILVER / "air_hourly"))
    tables = {"dim_city": dim_city(spark), "dim_date": dim_date(spark, silver), "dim_time": dim_time(spark)}
    tables["fact_air_quality_hourly"] = fact(silver, tables["dim_city"])
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(str(GOLD / name))
    gold = {name: spark.read.parquet(str(GOLD / name)) for name in tables}
    for name, df in gold.items():
        print(f"gold.{name}: {df.count()} рядків")
    if load_dwh:
        run_sql_file(ROOT / "sql" / "ddl.sql")          # таблиці з ключами створює DDL, Spark лише дописує
        for name in ["dim_city", "dim_date", "dim_time", "fact_air_quality_hourly"]:
            write_jdbc(gold[name], name)
            print(f"dwh.{name} завантажено")
        run_sql_file(ROOT / "sql" / "marts.sql")
