"""Перевірки якості даних шару Silver (у стилі Great Expectations: правило -> факт -> пройдено чи ні).

Результат: docs/data_quality.json і таблиця docs/data_quality.csv. Якщо не пройшла критична перевірка,
конвеєр зупиняється, щоб погані дані не потрапили в сховище.
"""
import csv

from pyspark.sql import functions as F

from src.common import DOCS, SETTINGS, SILVER, save_json
from src.silver import LIMITS

CRITICAL = True


def run(spark):
    df = spark.read.parquet(str(SILVER / "air_hourly")).cache()
    n = df.count()
    p = SETTINGS["period"]
    years = range(p["start_year"], p["end_year"] + 1)
    hours_expected = sum(8784 if y % 4 == 0 else 8760 for y in years) * len(SETTINGS["cities"])
    checks = []

    def add(name, rule, value, ok, critical=False):
        checks.append({"check": name, "rule": rule, "value": value, "passed": bool(ok), "critical": critical})

    add("Повнота часового ряду", f"рядків = {hours_expected} (6 міст x 3 роки x години)", n, n == hours_expected, CRITICAL)
    dups = n - df.select("city_id", "ts_utc").distinct().count()
    add("Унікальність ключа", "дублікатів (city_id, ts_utc) = 0", dups, dups == 0, CRITICAL)
    for c in ["pm2_5", "pm10", "no2"]:
        nulls = df.filter(F.col(c).isNull()).count()
        add(f"Пропуски {c}", "частка пропусків < 1 %", f"{100 * nulls / n:.2f} %", nulls / n < 0.01, CRITICAL)
        lo, hi = LIMITS[c]
        bad = df.filter((F.col(c) < lo) | (F.col(c) > hi)).count()
        add(f"Діапазон {c}", f"{lo} <= {c} <= {hi} мкг/м3", bad, bad == 0, CRITICAL)
    gt = df.filter("pm25_gt_pm10").count()
    add("Узгодженість PM2.5 <= PM10", "частка порушень < 0,5 %", f"{gt} год. ({100 * gt / n:.2f} %)", gt / n < 0.005)
    wx = df.filter("temp_c is null").count()
    add("Покриття погодою", "кожна година має погоду", wx, wx == 0, CRITICAL)
    blh = df.filter("blh_m is null").count()
    blh_months = (df.filter("blh_m is null").select(F.date_format("ts_local", "yyyy-MM").alias("m"))
                  .distinct().orderBy("m").collect())
    add("Пропуски blh_m", "частка пропусків < 5 %",
        f"{100 * blh / n:.1f} % ({blh_months[0]['m']} - {blh_months[-1]['m']})" if blh else "0 %", blh / n < 0.05)
    hours_per_city = df.groupBy("city_id").count().collect()
    add("Рівномірність по містах", "у кожного міста однакова кількість годин",
        sorted({r["count"] for r in hours_per_city}), len({r["count"] for r in hours_per_city}) == 1)

    save_json(checks, DOCS / "data_quality.json")
    with open(DOCS / "data_quality.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(checks[0]))
        w.writeheader(); w.writerows(checks)
    for ch in checks:
        print(("OK  " if ch["passed"] else "FAIL"), ch["check"], "|", ch["value"])
    failed = [ch["check"] for ch in checks if ch["critical"] and not ch["passed"]]
    df.unpersist()
    if failed:
        raise RuntimeError(f"Критичні перевірки не пройдено: {failed}")
