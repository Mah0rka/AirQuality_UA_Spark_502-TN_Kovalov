"""Feature Engineering: таблиця ознак для прогнозу PM2.5 на 24 години вперед (шар Gold, "feature store").

Один рядок = місто + момент прогнозу t. Ціль - PM2.5 у момент t+24 год.
Ознаки беруться лише з того, що відомо в момент t (лаги, ковзні статистики), плюс погода на
годину t+24. Погоду на завтра в реальній роботі дає прогноз погоди; тут замість нього - архів ERA5
(припущення "ідеального прогнозу погоди", про нього сказано в тексті роботи).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common import GOLD

H = 24                      # горизонт прогнозу, год
LAGS = [1, 2, 3, 6, 12, 24]


def run(spark):
    fact = spark.read.parquet(str(GOLD / "fact_air_quality_hourly"))
    city = spark.read.parquet(str(GOLD / "dim_city")).select("city_key", "city_id")
    date = spark.read.parquet(str(GOLD / "dim_date")).select("date_key", "is_heating_season", "is_weekend")
    df = fact.join(city, "city_key")
    w = Window.partitionBy("city_key").orderBy("ts_utc")
    roll = lambda n: w.rowsBetween(-(n - 1), 0)      # noqa: E731  останні n годин, включно з t

    feats = df.select(
        "city_key", "city_id", "ts_utc",
        F.col("pm2_5").alias("pm25_t"),
        *[F.lag("pm2_5", k).over(w).alias(f"pm25_lag{k}") for k in LAGS],
        F.avg("pm2_5").over(roll(6)).alias("pm25_mean6"),
        F.avg("pm2_5").over(roll(24)).alias("pm25_mean24"),
        F.stddev("pm2_5").over(roll(24)).alias("pm25_std24"),
        F.max("pm2_5").over(roll(24)).alias("pm25_max24"),
        F.col("pm10").alias("pm10_t"), F.col("no2").alias("no2_t"),
        F.avg("no2").over(roll(24)).alias("no2_mean24"),
        F.col("wind_kmh").alias("wind_t"), F.col("temp_c").alias("temp_t"), F.col("rh_pct").alias("rh_t"),
        (F.col("pressure_hpa") - F.lag("pressure_hpa", 24).over(w)).alias("pressure_change24"),
        F.sum("precip_mm").over(roll(24)).alias("precip_sum24"),
        # погода в цільову годину t+24
        F.lead("wind_kmh", H).over(w).alias("wind_tgt"),
        F.lead("temp_c", H).over(w).alias("temp_tgt"),
        F.lead("rh_pct", H).over(w).alias("rh_tgt"),
        F.lead("precip_mm", H).over(w).alias("precip_tgt"),
        F.lead("pressure_hpa", H).over(w).alias("pressure_tgt"),
        F.lead("cloud_pct", H).over(w).alias("cloud_tgt"),
        F.sin(F.radians(F.lead("wind_dir_deg", H).over(w))).alias("wind_dir_sin_tgt"),
        F.cos(F.radians(F.lead("wind_dir_deg", H).over(w))).alias("wind_dir_cos_tgt"),
        F.lead("ts_utc", H).over(w).alias("target_ts_utc"),
        F.lead("date_key", H).over(w).alias("target_date_key"),
        F.lead("time_key", H).over(w).alias("target_hour"),
        F.lead("pm2_5", H).over(w).alias("label"),
    )
    # календар цільової години; годину і місяць кодуємо синусом/косинусом, щоб 23 і 0 були поруч
    t_local = F.from_utc_timestamp("target_ts_utc", "Europe/Kyiv")
    feats = (feats
             .withColumn("hour_sin", F.sin(2 * 3.14159265 * F.col("target_hour") / 24))
             .withColumn("hour_cos", F.cos(2 * 3.14159265 * F.col("target_hour") / 24))
             .withColumn("month_sin", F.sin(2 * 3.14159265 * F.month(t_local) / 12))
             .withColumn("month_cos", F.cos(2 * 3.14159265 * F.month(t_local) / 12))
             .withColumn("target_year", F.year(t_local))
             .join(date.withColumnRenamed("date_key", "target_date_key"), "target_date_key", "left")
             .withColumn("is_heating", F.col("is_heating_season").cast("double"))
             .withColumn("is_weekend_tgt", F.col("is_weekend").cast("double"))
             .drop("is_heating_season", "is_weekend")
             .dropna())                                   # краї рядів без лагів або без цілі
    feats.write.mode("overwrite").partitionBy("target_year").parquet(str(GOLD / "features_pm25_h24"))
    saved = spark.read.parquet(str(GOLD / "features_pm25_h24"))
    print("рядків ознак:", saved.count())
    saved.groupBy("target_year").count().orderBy("target_year").show()
