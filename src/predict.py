"""Інтеграція моделі з даними (inference pipeline): модель-чемпіон із реєстру MLflow ->
прогноз для періоду -> таблиця dwh.fact_pm25_forecast, поруч із фактичними значеннями."""
import mlflow
import mlflow.spark
import pandas as pd
from mlflow import MlflowClient
from pyspark.sql import functions as F

from src.common import DOCS, GOLD, JDBC_PROPS, JDBC_URL, pg_connect

MODEL_NAME = "pm25_forecast_24h"


def run(spark, year=2025):
    client = MlflowClient()
    mv = client.get_model_version_by_alias(MODEL_NAME, "champion")
    model = mlflow.spark.load_model(f"models:/{MODEL_NAME}@champion")
    print(f"модель {MODEL_NAME} v{mv.version} ({mv.tags.get('algorithm')})")

    feats = spark.read.parquet(str(GOLD / "features_pm25_h24")).filter(F.col("target_year") == year)
    pred = model.transform(feats).select(
        F.col("city_key").cast("short").alias("city_key"),
        "target_ts_utc",
        F.col("target_date_key").cast("int").alias("date_key"),
        F.col("target_hour").cast("short").alias("time_key"),
        F.lit(24).cast("short").alias("horizon_h"),
        F.round(F.greatest(F.col("prediction"), F.lit(0.0)), 2).alias("pm25_pred"),
        F.round("label", 2).alias("pm25_actual"),
        F.lit(MODEL_NAME).alias("model_name"),
        F.lit(str(mv.version)).alias("model_version"),
    )
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM dwh.fact_pm25_forecast WHERE model_name = %s AND model_version = %s",
                    (MODEL_NAME, str(mv.version)))
    pred.write.mode("append").jdbc(JDBC_URL, "dwh.fact_pm25_forecast", properties=JDBC_PROPS)

    # звіт прямо з DWH: якість прогнозу за містами і сезонами
    sql = """
        SELECT c.city_name, d.season, COUNT(*) AS hours,
               ROUND(AVG(ABS(f.pm25_pred - f.pm25_actual))::numeric, 2) AS mae,
               ROUND(AVG(f.pm25_actual)::numeric, 1) AS pm25_avg
        FROM dwh.fact_pm25_forecast f
        JOIN dwh.dim_city c ON c.city_key = f.city_key
        JOIN dwh.dim_date d ON d.date_key = f.date_key
        WHERE f.model_version = %s
        GROUP BY c.city_name, d.season ORDER BY c.city_name, d.season"""
    with pg_connect() as conn:
        rep = pd.read_sql(sql, conn, params=(str(mv.version),))
    rep.to_csv(DOCS / "reports" / "forecast_quality_city_season.csv", index=False)
    print(rep.to_string(index=False))
