"""Transform: Bronze -> Silver. Розгортання масивів API в рядки, очищення і об'єднання з погодою.

Що робимо з даними:
1) кожен JSON (масиви time / pm2_5 / ...) перетворюємо на погодинні рядки;
2) прибираємо дублікати (city_id, ts_utc) - файли сусідніх років перекриваються на 1 день;
3) будуємо повну погодинну сітку, щоб пропущені години стали видимими;
4) від'ємні та фізично неможливі значення вважаємо пропусками;
5) короткі пропуски (до 3 годин) заповнюємо лінійною інтерполяцією, довші лишаємо порожніми;
6) приєднуємо погоду і рахуємо місцевий час (Europe/Kyiv).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common import BRONZE, DOCS, SETTINGS, SILVER, save_json

TZ = SETTINGS["timezone"]
AQ_COLS = {"pm2_5": "pm2_5", "pm10": "pm10", "nitrogen_dioxide": "no2"}
WX_COLS = {"temperature_2m": "temp_c", "relative_humidity_2m": "rh_pct", "precipitation": "precip_mm",
           "surface_pressure": "pressure_hpa", "wind_speed_10m": "wind_kmh", "wind_direction_10m": "wind_dir_deg",
           "cloud_cover": "cloud_pct", "boundary_layer_height": "blh_m"}
# межі правдоподібних значень (мкг/м3, °C, % ...); все, що поза ними, - помилка джерела
LIMITS = {"pm2_5": (0, 1000), "pm10": (0, 2000), "no2": (0, 1000), "temp_c": (-50, 50), "rh_pct": (0, 100),
          "precip_mm": (0, 200), "pressure_hpa": (850, 1100), "wind_kmh": (0, 250), "wind_dir_deg": (0, 360),
          "cloud_pct": (0, 100), "blh_m": (0, 6000)}
MAX_GAP_H = 3


def read_bronze(spark, source, cols):
    """JSON-масиви -> рядки (city_id, ts_utc, значення...)."""
    df = (spark.read.option("multiLine", True).json(str(BRONZE / source))
          .withColumn("_file", F.col("_metadata.file_path"))
          .withColumn("_file_time", F.col("_metadata.file_modification_time")))
    rows = df.select(
        "city", "_file", "_file_time", "latitude", "longitude", "elevation",
        F.posexplode("hourly.time").alias("pos", "time"),
        *[F.col(f"hourly.{c}").alias(c) for c in cols],
    )
    return rows.select(
        F.col("city").alias("city_id"), "_file", "_file_time", "latitude", "longitude", "elevation",
        F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm").alias("ts_utc"),
        *[F.element_at(F.col(c), F.col("pos") + 1).cast("double").alias(alias) for c, alias in cols.items()],
    )


def dedup(df):
    """Лишаємо один рядок на (місто, годину): з найновішого файлу."""
    w = Window.partitionBy("city_id", "ts_utc").orderBy(F.col("_file_time").desc(), F.col("_file").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def full_grid(spark, df):
    """Повна погодинна сітка від першої до останньої години кожного міста."""
    bounds = df.groupBy("city_id").agg(F.min("ts_utc").alias("t0"), F.max("ts_utc").alias("t1"))
    grid = bounds.select("city_id", F.explode(F.sequence("t0", "t1", F.expr("interval 1 hour"))).alias("ts_utc"))
    return grid.join(df, ["city_id", "ts_utc"], "left")


def invalid_to_null(df, cols):
    for c in cols:
        lo, hi = LIMITS[c]
        bad = (F.col(c) < lo) | (F.col(c) > hi)
        df = df.withColumn(f"{c}_invalid", F.coalesce(bad, F.lit(False))) \
               .withColumn(c, F.when(bad, None).otherwise(F.col(c)))
    return df


def interpolate(df, cols, max_gap=MAX_GAP_H):
    """Лінійна інтерполяція пропусків довжиною до max_gap годин усередині кожного міста."""
    # "наступне відоме значення" беремо вікном у зворотному порядку: рамка, що росте від початку,
    # рахується за один прохід, а рамка "до кінця розділу" - квадратично повільно
    w_prev = Window.partitionBy("city_id").orderBy("ts_utc").rowsBetween(Window.unboundedPreceding, -1)
    w_next = Window.partitionBy("city_id").orderBy(F.col("ts_utc").desc()).rowsBetween(Window.unboundedPreceding, -1)
    t = F.col("ts_utc").cast("long")
    for c in cols:
        val_t = F.when(F.col(c).isNotNull(), t)
        prev_v, prev_t = F.last(c, True).over(w_prev), F.last(val_t, True).over(w_prev)
        next_v, next_t = F.last(c, True).over(w_next), F.last(val_t, True).over(w_next)
        gap_h = (next_t - prev_t) / 3600 - 1                     # скільки годин поспіль бракує
        interp = prev_v + (next_v - prev_v) * (t - prev_t) / (next_t - prev_t)
        can_fill = F.col(c).isNull() & prev_v.isNotNull() & next_v.isNotNull() & (gap_h <= max_gap)
        df = (df.withColumn(f"{c}_imputed", can_fill)
                .withColumn(c, F.when(can_fill, F.round(interp, 2)).otherwise(F.col(c))))
    return df


def profile(df, cols, name):
    """Кількість рядків, пропусків і дублікатів - для звіту про якість."""
    agg = [F.count("*").alias("rows"), F.countDistinct("city_id", "ts_utc").alias("unique_keys")]
    agg += [F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in cols]
    agg += [F.sum(((F.col(c) < LIMITS[c][0]) | (F.col(c) > LIMITS[c][1])).cast("int")).alias(f"out_of_range_{c}")
            for c in cols]
    r = df.agg(*agg).first().asDict()
    r["duplicates"] = r["rows"] - r["unique_keys"]
    r["stage"] = name
    return r


def run(spark):
    aq_cols, wx_cols = list(AQ_COLS.values()), list(WX_COLS.values())
    aq_raw = read_bronze(spark, "air_quality", AQ_COLS).cache()
    wx_raw = read_bronze(spark, "weather", WX_COLS).cache()
    stats = {"bronze_air": profile(aq_raw, aq_cols, "bronze_air"),
             "bronze_weather": profile(wx_raw, wx_cols, "bronze_weather")}

    # координати вузла сітки CAMS і висота - для виміру "місто"
    geo = (aq_raw.groupBy("city_id")
           .agg(F.first("latitude").alias("grid_lat"), F.first("longitude").alias("grid_lon"),
                F.first("elevation").alias("elevation_m")))
    geo.write.mode("overwrite").parquet(str(SILVER / "city_geo"))

    aq = invalid_to_null(full_grid(spark, dedup(aq_raw)), aq_cols)
    wx = invalid_to_null(full_grid(spark, dedup(wx_raw)), wx_cols)
    gaps_before = aq.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in aq_cols]).first().asDict()
    aq = interpolate(aq, aq_cols)
    wx = interpolate(wx, wx_cols)

    keep_aq = ["city_id", "ts_utc"] + aq_cols + [f"{c}_imputed" for c in aq_cols] + [f"{c}_invalid" for c in aq_cols]
    keep_wx = ["city_id", "ts_utc"] + wx_cols
    df = (aq.select(*keep_aq).join(wx.select(*keep_wx), ["city_id", "ts_utc"], "left")
          .withColumn("ts_local", F.from_utc_timestamp("ts_utc", TZ))
          .withColumn("year", F.year("ts_local"))
          .withColumn("pm25_gt_pm10", F.col("pm2_5") > F.col("pm10")))
    p = SETTINGS["period"]
    df = df.filter(F.col("year").between(p["start_year"], p["end_year"]))   # рівно 3 роки за київським часом

    df.write.mode("overwrite").partitionBy("city_id", "year").parquet(str(SILVER / "air_hourly"))
    silver = spark.read.parquet(str(SILVER / "air_hourly"))
    stats["silver"] = profile(silver, aq_cols + wx_cols, "silver")
    stats["silver"]["nulls_before_interpolation"] = gaps_before
    stats["silver"]["imputed"] = silver.agg(
        *[F.sum(F.col(f"{c}_imputed").cast("int")).alias(c) for c in aq_cols]).first().asDict()
    stats["silver"]["pm25_gt_pm10"] = silver.filter("pm25_gt_pm10").count()
    stats["silver"]["weather_missing"] = silver.filter("temp_c is null").count()
    save_json(stats, DOCS / "etl_stats.json")
    for k, v in stats.items():
        print(k, {kk: vv for kk, vv in v.items() if not str(kk).startswith("out_of_range")})
    aq_raw.unpersist(); wx_raw.unpersist()
