"""Виявлення аномальних сплесків PM2.5 двома способами і запис у DWH.

1) Статистичний (Spark): робастна z-оцінка відносно попереднього тижня в тому ж місті
   z = (x - медіана_7д) / (IQR_7д / 1.349). Сплеск, якщо z > 3.5 і PM2.5 > 25 мкг/м3
   (25 - проміжна ціль ВООЗ IT-4 для добової PM2.5; так відсікаємо "сплески" з 3 до 8 мкг/м3).
2) ML (scikit-learn Isolation Forest): ознаки форми ряду (рівень, прирости, відношення до медіани,
   PM2.5/PM10, NO2). Навчання на 2023-2024, частка аномалій 1 %. Модель - у реєстр MLflow.
Сусідні аномальні години (розрив до 2 год) об'єднуються в епізоди.
"""
import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from pyspark.sql import Window
from pyspark.sql import functions as F
from sklearn.ensemble import IsolationForest

from src.common import DOCS, GOLD, log_model, JDBC_PROPS, JDBC_URL, pg_connect, save_json
from src.plotstyle import ACCENT, BLUE, GRAY, TEXT, TEXT2, plt, save

Z_MAX, ABS_MIN, CONTAMINATION = 3.5, 25.0, 0.01
ML_FEATURES = ["pm2_5", "d1", "d3", "ratio_med", "pm_ratio", "no2"]


def stat_scores(spark):
    fact = spark.read.parquet(str(GOLD / "fact_air_quality_hourly"))
    city = spark.read.parquet(str(GOLD / "dim_city")).select("city_key", "city_id", "city_name")
    w = Window.partitionBy("city_key").orderBy("ts_utc")
    week = w.rowsBetween(-168, -1)                       # попередні 7 діб, без поточної години
    df = (fact.join(city, "city_key")
          .withColumn("med7", F.percentile_approx("pm2_5", 0.5, 1000).over(week))
          .withColumn("q1", F.percentile_approx("pm2_5", 0.25, 1000).over(week))
          .withColumn("q3", F.percentile_approx("pm2_5", 0.75, 1000).over(week))
          .withColumn("robust_score", (F.col("pm2_5") - F.col("med7")) /
                      F.greatest((F.col("q3") - F.col("q1")) / 1.349, F.lit(0.5)))
          .withColumn("d1", F.col("pm2_5") - F.lag("pm2_5", 1).over(w))
          .withColumn("d3", F.col("pm2_5") - F.lag("pm2_5", 3).over(w))
          .withColumn("ratio_med", F.col("pm2_5") / F.greatest(F.col("med7"), F.lit(1.0)))
          .withColumn("pm_ratio", F.col("pm2_5") / F.greatest(F.col("pm10"), F.lit(0.1)))
          .withColumn("is_spike_stat", (F.col("robust_score") > Z_MAX) & (F.col("pm2_5") > ABS_MIN))
          .dropna(subset=["med7", "d3"]))
    return df.select("city_key", "city_id", "city_name", "ts_utc", "date_key", "time_key",
                     "pm2_5", "pm10", "no2", "robust_score", *[c for c in ML_FEATURES if c not in ("pm2_5", "no2")],
                     "is_spike_stat").toPandas()


def episodes(df, flag):
    """Номер епізоду для кожної аномальної години: нова серія, якщо розрив > 2 год або інше місто."""
    s = df[df[flag]].sort_values(["city_key", "ts_utc"]).copy()
    gap = s.groupby("city_key")["ts_utc"].diff().dt.total_seconds().div(3600)
    s["episode_id"] = ((gap.isna()) | (gap > 2)).cumsum()
    return s


def run(spark):
    pdf = stat_scores(spark)
    pdf["ts_utc"] = pd.to_datetime(pdf["ts_utc"])
    pdf["year"] = pdf["ts_utc"].dt.year
    X = pdf[ML_FEATURES].astype(float).values
    train_mask = pdf["year"] <= 2024

    mlflow.set_experiment("pm25_spike_detection")
    with mlflow.start_run(run_name="isolation_forest") as run:
        params = {"n_estimators": 200, "contamination": CONTAMINATION, "max_samples": 4096, "random_state": 42}
        model = IsolationForest(**params).fit(X[train_mask])
        pdf["iforest_score"] = -model.score_samples(X)                 # більше = аномальніше
        pdf["is_spike_ml"] = (model.predict(X) == -1) & (pdf["pm2_5"] > ABS_MIN)
        st, ml = pdf["is_spike_stat"], pdf["is_spike_ml"]
        both, either = int((st & ml).sum()), int((st | ml).sum())
        m = {"hours": len(pdf), "spikes_stat": int(st.sum()), "spikes_ml": int(ml.sum()),
             "spikes_both": both, "jaccard": round(both / either, 3) if either else 0.0}
        mlflow.log_params({**params, "features": ",".join(ML_FEATURES), "z_max": Z_MAX, "abs_min": ABS_MIN})
        mlflow.log_metrics(m)
        info = log_model(mlflow.sklearn, model, input_example=X[:5])
    mv = mlflow.register_model(info.model_uri, "pm25_spike_detector")
    MlflowClient().set_registered_model_alias("pm25_spike_detector", "champion", mv.version)
    print("сплески:", m, "версія детектора", mv.version)

    # епізоди за об'єднаним правилом: годину вважаємо сплеском, якщо її позначили обидва методи
    pdf["is_spike"] = pdf["is_spike_stat"] & pdf["is_spike_ml"]
    ep = episodes(pdf, "is_spike")
    summary = (ep.groupby(["episode_id", "city_name"])
               .agg(start=("ts_utc", "min"), end=("ts_utc", "max"), hours=("ts_utc", "count"),
                    pm25_max=("pm2_5", "max"), score_max=("robust_score", "max"))
               .reset_index().sort_values("pm25_max", ascending=False))
    summary["start"] = summary["start"].dt.tz_localize("UTC").dt.tz_convert("Europe/Kyiv").dt.strftime("%Y-%m-%d %H:%M")
    summary["end"] = summary["end"].dt.tz_localize("UTC").dt.tz_convert("Europe/Kyiv").dt.strftime("%Y-%m-%d %H:%M")
    summary.round(1).to_csv(DOCS / "reports" / "spike_episodes.csv", index=False)
    by_city = (pdf.groupby("city_name")[["is_spike_stat", "is_spike_ml", "is_spike"]].sum()
               .join(summary.groupby("city_name").size().rename("episodes")).fillna(0).astype(int))
    by_city.to_csv(DOCS / "reports" / "spikes_by_city.csv")
    save_json({**m, "episodes": int(len(summary))}, DOCS / "spikes.json")
    print(by_city.to_string()); print(summary.head(10).to_string(index=False))

    # у DWH пишемо всі години, позначені хоча б одним методом
    out = pdf[pdf["is_spike_stat"] | pdf["is_spike_ml"]].copy()
    out = out.merge(ep[["city_key", "ts_utc", "episode_id"]], on=["city_key", "ts_utc"], how="left")
    cols = ["city_key", "ts_utc", "date_key", "time_key", "pm2_5", "robust_score", "iforest_score",
            "is_spike_stat", "is_spike_ml", "episode_id"]
    sdf = spark.createDataFrame(out[cols].astype({"episode_id": "Int64"}).replace({np.nan: None}))
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE dwh.fact_pollution_spike")
    (sdf.withColumn("city_key", F.col("city_key").cast("short")).withColumn("time_key", F.col("time_key").cast("short"))
     .withColumn("date_key", F.col("date_key").cast("int")).withColumn("episode_id", F.col("episode_id").cast("int"))
     .write.mode("append").jdbc(JDBC_URL, "dwh.fact_pollution_spike", properties=JDBC_PROPS))
    print("dwh.fact_pollution_spike:", len(out), "рядків")

    # графік: місяць із найбільшим епізодом
    top = summary.iloc[0]
    city = top["city_name"]
    t0 = pd.Timestamp(top["start"]) - pd.Timedelta(days=10)
    t1 = pd.Timestamp(top["end"]) + pd.Timedelta(days=10)
    d = pdf[pdf["city_name"] == city].copy()
    d["t"] = d["ts_utc"].dt.tz_localize("UTC").dt.tz_convert("Europe/Kyiv").dt.tz_localize(None)
    d = d[(d["t"] >= t0) & (d["t"] <= t1)]
    fig, ax = plt.subplots(figsize=(10, 3.4))
    ax.plot(d["t"], d["pm2_5"], color=BLUE, lw=1.4, label="PM2.5")
    s = d[d["is_spike"]]
    ax.scatter(s["t"], s["pm2_5"], s=22, color=ACCENT, zorder=3, edgecolor="white", linewidth=0.8,
               label="сплеск (обидва методи)")
    o = d[(d["is_spike_stat"] | d["is_spike_ml"]) & ~d["is_spike"]]
    ax.scatter(o["t"], o["pm2_5"], s=16, facecolor="white", edgecolor=GRAY, linewidth=1.2, zorder=3,
               label="позначив лише один метод")
    ax.axhline(ABS_MIN, color=GRAY, lw=1, ls="--")
    ax.set_ylabel("PM2.5, мкг/м³")
    ax.set_title(f"{city}: {t0:%d.%m} - {t1:%d.%m.%Y}", color=TEXT)
    ax.legend(frameon=False, loc="upper left")
    fig.autofmt_xdate()
    save(fig, DOCS / "figures" / "fig_spikes_example.png")
