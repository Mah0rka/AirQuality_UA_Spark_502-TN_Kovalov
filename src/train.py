"""Навчання моделей прогнозу PM2.5 на 24 год (Spark MLlib) з трекінгом і реєстрацією в MLflow.

Розбиття за часом, без перемішування:
  вибір налаштувань - навчання на 2023, перевірка на 2024 (validation);
  фінальна модель - навчання на 2023-2024, чесна оцінка на 2025 (test).
Найкраща за validation RMSE модель реєструється як pm25_forecast_24h з псевдонімом champion.
"""
import json

import mlflow
import mlflow.spark
import pandas as pd
from mlflow import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

from src.common import DOCS, GOLD, log_model, save_json
from src.plotstyle import BLUE, GRAY, TEXT, TEXT2, plt, save

EXPERIMENT = "pm25_forecast_24h"
MODEL_NAME = "pm25_forecast_24h"
NUM_FEATURES = [
    "pm25_t", "pm25_lag1", "pm25_lag2", "pm25_lag3", "pm25_lag6", "pm25_lag12", "pm25_lag24",
    "pm25_mean6", "pm25_mean24", "pm25_std24", "pm25_max24", "pm10_t", "no2_t", "no2_mean24",
    "wind_t", "temp_t", "rh_t", "pressure_change24", "precip_sum24",
    "wind_tgt", "temp_tgt", "rh_tgt", "precip_tgt", "pressure_tgt", "cloud_tgt", "wind_dir_sin_tgt",
    "wind_dir_cos_tgt", "hour_sin", "hour_cos", "month_sin", "month_cos", "is_heating", "is_weekend_tgt",
]
SEED = 42


def make_pipeline(estimator):
    city_ohe = OneHotEncoder(inputCols=["city_key"], outputCols=["city_vec"], dropLast=False)
    assembler = VectorAssembler(inputCols=NUM_FEATURES + ["city_vec"], outputCol="features")
    return Pipeline(stages=[city_ohe, assembler, estimator])


CANDIDATES = {
    "linear_regression": [
        {"regParam": 0.01, "elasticNetParam": 0.0},
        {"regParam": 0.1, "elasticNetParam": 0.5},
    ],
    "random_forest": [
        {"numTrees": 100, "maxDepth": 8},
        {"numTrees": 100, "maxDepth": 12},
    ],
    "gbt": [
        {"maxIter": 80, "maxDepth": 5, "stepSize": 0.1},
        {"maxIter": 150, "maxDepth": 6, "stepSize": 0.08},
    ],
}


def estimator(kind, params):
    common = {"featuresCol": "features", "labelCol": "label", "predictionCol": "prediction"}
    if kind == "linear_regression":
        return LinearRegression(maxIter=100, standardization=True, **common, **params)
    if kind == "random_forest":
        return RandomForestRegressor(seed=SEED, subsamplingRate=0.8, featureSubsetStrategy="onethird",
                                     **common, **params)
    return GBTRegressor(seed=SEED, subsamplingRate=0.8, **common, **params)


def metrics(pred, prefix):
    ev = lambda m: RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName=m)  # noqa: E731
    out = {f"{prefix}_{m}": round(ev(m).evaluate(pred), 4) for m in ("mae", "rmse", "r2")}
    high = pred.filter("label > 25")                        # години з високим забрудненням
    out[f"{prefix}_mae_high"] = round(ev("mae").evaluate(high), 4) if high.count() else None
    return out


def persistence(df, prefix):
    """Базова модель: через добу буде те саме, що зараз (PM2.5 у момент t)."""
    return metrics(df.withColumn("prediction", F.col("pm25_t")), prefix)


def per_city(pred):
    return (pred.groupBy("city_id")
            .agg(F.avg(F.abs(F.col("label") - F.col("prediction"))).alias("mae"),
                 F.sqrt(F.avg((F.col("label") - F.col("prediction")) ** 2)).alias("rmse"))
            .toPandas().round(2).sort_values("city_id"))


def importance_plot(model, path):
    est = model.stages[-1]
    names = NUM_FEATURES + [f"city_{i}" for i in range(len(est.featureImportances) - len(NUM_FEATURES))]
    imp = pd.Series(est.featureImportances.toArray(), index=names).sort_values(ascending=False).head(12)[::-1]
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.barh(imp.index, imp.values, color=BLUE, height=0.6)
    for y, v in enumerate(imp.values):
        ax.text(v + imp.max() * 0.01, y, f"{v:.3f}", va="center", fontsize=8.5, color=TEXT)
    ax.set_xlabel("Важливість ознаки (частка зменшення помилки в деревах)")
    ax.grid(axis="y", visible=False)
    save(fig, path)
    return imp[::-1]


def pred_plot(pred, city, month, path):
    d = (pred.filter((F.col("city_id") == city) & (F.month(F.from_utc_timestamp("target_ts_utc", "Europe/Kyiv")) == month))
         .select("target_ts_utc", "label", "prediction").orderBy("target_ts_utc").toPandas())
    d["t"] = pd.to_datetime(d["target_ts_utc"]).dt.tz_localize("UTC").dt.tz_convert("Europe/Kyiv")
    fig, ax = plt.subplots(figsize=(10, 3.4))
    ax.plot(d["t"], d["label"], color=GRAY, lw=1.6, label="фактичне значення")
    ax.plot(d["t"], d["prediction"], color=BLUE, lw=1.6, label="прогноз на 24 год")
    ax.set_ylabel("PM2.5, мкг/м³")
    ax.legend(frameon=False, loc="upper right")
    fig.autofmt_xdate()
    save(fig, path)


def run(spark):
    feats = spark.read.parquet(str(GOLD / "features_pm25_h24"))
    tr_a = feats.filter("target_year = 2023").cache()
    val = feats.filter("target_year = 2024").cache()
    tr_b = feats.filter("target_year <= 2024").cache()
    test = feats.filter("target_year = 2025").cache()
    print("train(2023):", tr_a.count(), "val(2024):", val.count(), "train(2023-24):", tr_b.count(), "test(2025):", test.count())

    mlflow.set_experiment(EXPERIMENT)
    results = []
    with mlflow.start_run(run_name="persistence_baseline"):
        m = {**persistence(val, "val"), **persistence(test, "test")}
        mlflow.log_param("model", "persistence")
        mlflow.log_metrics({k: v for k, v in m.items() if v is not None})
        results.append({"model": "persistence", "params": "-", **m})

    # 1) вибір налаштувань на validation
    best = {}
    for kind, grid in CANDIDATES.items():
        for params in grid:
            with mlflow.start_run(run_name=f"{kind}_tuning"):
                mlflow.set_tag("phase", "tuning")
                mlflow.log_params({"model": kind, **params, "train": "2023", "eval": "2024"})
                model = make_pipeline(estimator(kind, params)).fit(tr_a)
                m = metrics(model.transform(val), "val")
                mlflow.log_metrics({k: v for k, v in m.items() if v is not None})
                print(kind, params, m)
                if kind not in best or m["val_rmse"] < best[kind]["metrics"]["val_rmse"]:
                    best[kind] = {"params": params, "metrics": m}

    # 2) фінальні моделі: 2023-2024 -> оцінка на 2025, логування моделі
    final = {}
    for kind, b in best.items():
        with mlflow.start_run(run_name=f"{kind}_final") as run:
            mlflow.set_tag("phase", "final")
            mlflow.log_params({"model": kind, **b["params"], "train": "2023-2024", "eval": "2025",
                               "horizon_h": 24, "n_features": len(NUM_FEATURES)})
            model = make_pipeline(estimator(kind, b["params"])).fit(tr_b)
            pred = model.transform(test).cache()
            m = {**b["metrics"], **metrics(pred, "test")}
            mlflow.log_metrics({k: v for k, v in m.items() if v is not None})
            pc = per_city(pred)
            pc.to_csv(DOCS / "reports" / f"ml_{kind}_per_city.csv", index=False)
            mlflow.log_dict(json.loads(pc.to_json(orient="records")), "per_city_test.json")
            if kind != "linear_regression":
                imp = importance_plot(model, DOCS / "figures" / f"fig_importance_{kind}.png")
                mlflow.log_artifact(str(DOCS / "figures" / f"fig_importance_{kind}.png"))
                imp.to_csv(DOCS / "reports" / f"ml_{kind}_importance.csv", header=["importance"])
            info = log_model(mlflow.spark, model)
            final[kind] = {"run_id": run.info.run_id, "model_uri": info.model_uri, "metrics": m,
                           "params": b["params"], "pred": pred}
            results.append({"model": kind, "params": json.dumps(b["params"]), **m})
            print(kind, "final", m)

    # 3) реєстрація чемпіона (за validation RMSE, тест лише звітуємо)
    champ = min(final, key=lambda k: final[k]["metrics"]["val_rmse"])
    mv = mlflow.register_model(final[champ]["model_uri"], MODEL_NAME)
    client = MlflowClient()
    client.set_registered_model_alias(MODEL_NAME, "champion", mv.version)
    client.set_model_version_tag(MODEL_NAME, mv.version, "algorithm", champ)
    client.set_model_version_tag(MODEL_NAME, mv.version, "test_rmse", str(final[champ]["metrics"]["test_rmse"]))
    print(f"champion: {champ}, версія {mv.version}")

    pred_plot(final[champ]["pred"], "dnipro", 1, DOCS / "figures" / "fig_forecast_dnipro_jan2025.png")
    pd.DataFrame(results).to_csv(DOCS / "reports" / "ml_results.csv", index=False)
    save_json({"champion": champ, "version": mv.version, "results": results}, DOCS / "ml_results.json")
