"""Запуск конвеєра курсової роботи. Приклад: docker compose run --rm spark main.py extract silver gold
Кроки: extract, silver, quality, gold, reports, features, train, spikes, predict, all."""
import os
import sys
import time

STEPS = ["extract", "silver", "quality", "gold", "reports", "features", "train", "spikes", "predict"]


def main(argv):
    steps = STEPS if (not argv or argv == ["all"]) else argv
    unknown = [s for s in steps if s not in STEPS]
    if unknown:
        sys.exit(f"Невідомі кроки: {unknown}. Можна: {STEPS}")
    spark = None
    for step in steps:
        t0 = time.time()
        print(f"\n=== {step} ===")
        if step == "extract":
            from src import extract
            extract.run()
        else:
            if spark is None:
                from src.common import spark_session
                spark = spark_session()
            module = __import__(f"src.{step}", fromlist=["run"])
            module.run(spark)
        print(f"--- {step}: {time.time() - t0:.1f} с")
    if spark is not None:
        hold = int(os.environ.get("SPARK_UI_HOLD", "0"))   # щоб встигнути переглянути Spark UI
        if hold:
            print(f"Spark UI: http://localhost:4040 (ще {hold} с)")
            time.sleep(hold)
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
