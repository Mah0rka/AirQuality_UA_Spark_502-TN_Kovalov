"""Extract: погодинні дані з Open-Meteo (якість повітря CAMS Europe і погода ERA5) у шар Bronze.

Кожна відповідь API зберігається без змін як JSON-файл:
lake/bronze/<джерело>/city=<місто>/year=<рік>.json, а журнал завантажень - у lake/bronze/_manifest.json.
"""
import json
import time
from datetime import datetime, timezone

import requests

from src.common import BRONZE, SETTINGS, save_json


def fetch(url, params, tries=5):
    """GET з повторами: API іноді повертає 429/5xx, тоді чекаємо і пробуємо ще раз."""
    for attempt in range(1, tries + 1):
        resp = requests.get(url, params=params, timeout=60)
        if resp.status_code == 200:
            return resp
        wait = 5 * attempt
        print(f"  {resp.status_code} від API, повтор через {wait} с")
        time.sleep(wait)
    resp.raise_for_status()


def run(force=False):
    src = SETTINGS["sources"]
    years = range(SETTINGS["period"]["start_year"], SETTINGS["period"]["end_year"] + 1)
    manifest = []
    for city in SETTINGS["cities"]:
        for year in years:
            for name, cfg in (("air_quality", src["air_quality"]), ("weather", src["weather"])):
                out = BRONZE / name / f"city={city['city_id']}" / f"year={year}.json"
                if out.exists() and not force:
                    print(f"є вже: {out.relative_to(BRONZE)}")
                    continue
                params = {
                    "latitude": city["lat"], "longitude": city["lon"],
                    # з 31 грудня попереднього року: інакше перші години 1 січня за київським часом
                    # (UTC+2) випадають; перекриття файлів між роками прибираємо в Silver
                    "start_date": f"{year - 1}-12-31", "end_date": f"{year}-12-31",
                    "hourly": ",".join(cfg["hourly"]),
                    "timezone": "GMT",                  # беремо UTC, місцевий час рахуємо в Spark
                }
                if "domain" in cfg:
                    params["domains"] = cfg["domain"]
                resp = fetch(cfg["url"], params)
                data = resp.json()
                out.parent.mkdir(parents=True, exist_ok=True)
                out.write_text(json.dumps(data), encoding="utf-8")
                rows = len(data["hourly"]["time"])
                manifest.append({
                    "source": name, "city_id": city["city_id"], "year": year, "rows": rows,
                    "grid_lat": data.get("latitude"), "grid_lon": data.get("longitude"),
                    "elevation": data.get("elevation"),
                    "loaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "file": str(out.relative_to(BRONZE)),
                })
                print(f"{name:12s} {city['name']:8s} {year}: {rows} год.")
                time.sleep(1)                           # не навантажуємо безкоштовне API
    if manifest:
        old = []
        mf = BRONZE / "_manifest.json"
        if mf.exists():
            old = json.loads(mf.read_text(encoding="utf-8"))
        save_json(old + manifest, mf)
