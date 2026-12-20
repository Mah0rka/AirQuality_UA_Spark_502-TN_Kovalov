"""Спільне для всіх кроків: налаштування, шляхи озера даних, SparkSession, підключення до DWH."""
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SETTINGS = json.loads((ROOT / "config" / "settings.json").read_text(encoding="utf-8"))
LAKE = ROOT / SETTINGS["lake"]
BRONZE = LAKE / "bronze"      # сирі відповіді API як є
SILVER = LAKE / "silver"      # очищені погодинні дані
GOLD = LAKE / "gold"          # схема "зірка" і таблиця ознак для ML
DOCS = ROOT / "docs"

PG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "airdwh"),
    "user": os.getenv("PG_USER", "air"),
    "password": os.getenv("PG_PASSWORD", "air"),
}
JDBC_URL = f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}"
JDBC_PROPS = {"user": PG["user"], "password": PG["password"], "driver": "org.postgresql.Driver"}


def spark_session(app="airq"):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app)
            .master("local[*]")
            .config("spark.sql.session.timeZone", "UTC")      # усі ключі часу зберігаємо в UTC
            .config("spark.sql.shuffle.partitions", "12")
            .config("spark.sql.parquet.compression.codec", "snappy")
            .getOrCreate())


def pg_connect():
    import psycopg2
    return psycopg2.connect(**PG)


def run_sql_file(path):
    """Виконує SQL-файл у DWH (DDL, представлення)."""
    sql = Path(path).read_text(encoding="utf-8")
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(sql)


def save_json(obj, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def log_model(flavor, model, **kw):
    """Логує модель у поточний run MLflow. У нових версіях параметр зветься name, у старших - artifact_path."""
    try:
        return flavor.log_model(model, name="model", **kw)
    except TypeError:
        return flavor.log_model(model, artifact_path="model", **kw)
