"""Звіти щодо забруднення за містами та сезонами: SQL-запити до вітрин DWH -> CSV і графіки (docs/)."""
import warnings

import numpy as np
import pandas as pd

from src.common import DOCS, SETTINGS, pg_connect
from src.plotstyle import BLUE, BLUE_RAMP, GRAY, GRID, TEXT, TEXT2, plt, save

CITY_ORDER = [c["name"] for c in SETTINGS["cities"]]
SEASONS = ["зима", "весна", "літо", "осінь"]
WHO = SETTINGS["who_2021"]

QUERIES = {
    "city_season": "SELECT * FROM dwh.mart_city_season",
    "city_month": "SELECT * FROM dwh.mart_city_month",
    "city_year": "SELECT * FROM dwh.mart_city_year ORDER BY city_name, year",
    "hourly_profile": "SELECT * FROM dwh.mart_hourly_profile",
    "heating": """
        SELECT city_name, is_heating_season, ROUND(AVG(pm25_avg)::numeric, 1) AS pm25_avg,
               ROUND(AVG(no2_avg)::numeric, 1) AS no2_avg, COUNT(*) AS days
        FROM dwh.mart_city_daily GROUP BY city_name, is_heating_season""",
    "wind_bins": """
        SELECT LEAST(FLOOR(wind_kmh / 5) * 5, 35) AS wind_bin, ROUND(AVG(pm2_5)::numeric, 1) AS pm25_avg,
               COUNT(*) AS hours
        FROM dwh.fact_air_quality_hourly GROUP BY 1 ORDER BY 1""",
    "blh_bins": """
        SELECT LEAST(FLOOR(blh_m / 250) * 250, 2500) AS blh_bin, ROUND(AVG(pm2_5)::numeric, 1) AS pm25_avg,
               COUNT(*) AS hours
        FROM dwh.fact_air_quality_hourly WHERE blh_m IS NOT NULL GROUP BY 1 ORDER BY 1""",
    "who_days": """
        SELECT city_name, year, COUNT(*) AS days, SUM(CASE WHEN pm25_avg > 15 THEN 1 ELSE 0 END) AS pm25_days,
               SUM(CASE WHEN pm10_avg > 45 THEN 1 ELSE 0 END) AS pm10_days,
               SUM(CASE WHEN no2_avg > 25 THEN 1 ELSE 0 END) AS no2_days
        FROM dwh.mart_city_daily GROUP BY city_name, year ORDER BY city_name, year""",
}


def query_all():
    warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")
    out = {}
    with pg_connect() as conn:
        for name, sql in QUERIES.items():
            df = pd.read_sql(sql, conn)
            df.to_csv(DOCS / "reports" / f"{name}.csv", index=False, encoding="utf-8")
            out[name] = df
    return out


def heatmap_city_month(df):
    piv = df.pivot(index="city_name", columns="month", values="pm25_avg").loc[CITY_ORDER].astype(float)
    fig, ax = plt.subplots(figsize=(9, 3.6))
    from matplotlib.colors import LinearSegmentedColormap
    cmap = LinearSegmentedColormap.from_list("blue", BLUE_RAMP)
    im = ax.imshow(piv.values, cmap=cmap, aspect="auto")
    ax.set_xticks(range(12), ["січ", "лют", "бер", "кві", "тра", "чер", "лип", "сер", "вер", "жов", "лис", "гру"])
    ax.set_yticks(range(len(piv)), piv.index)
    ax.grid(False)
    vmax = np.nanmax(piv.values)
    for i in range(piv.shape[0]):
        for j in range(piv.shape[1]):
            v = piv.values[i, j]
            ax.text(j, i, f"{v:.1f}", ha="center", va="center", fontsize=8.5,
                    color="white" if v > vmax * 0.6 else TEXT)
    cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02)
    cb.set_label("PM2.5, мкг/м³", color=TEXT2)
    cb.outline.set_visible(False)
    save(fig, DOCS / "figures" / "fig_city_month_pm25.png")


def bars_city_season(df):
    fig, axes = plt.subplots(1, 4, figsize=(11, 3.2), sharex=True)
    xmax = df["pm25_avg"].astype(float).max() * 1.25
    for ax, season in zip(axes, SEASONS):
        d = df[df["season"] == season].set_index("city_name").loc[CITY_ORDER[::-1]]
        vals = d["pm25_avg"].astype(float)
        ax.barh(d.index, vals, color=BLUE, height=0.6)
        for y, v in enumerate(vals):
            ax.text(v + xmax * 0.02, y, f"{v:.1f}", va="center", fontsize=8.5, color=TEXT)
        ax.axvline(WHO["pm2_5_year"], color=GRAY, lw=1, ls="--")
        ax.set_title(season.capitalize(), color=TEXT)
        ax.set_xlim(0, xmax)
        ax.grid(axis="y", visible=False)
    fig.supxlabel("Середня концентрація PM2.5, мкг/м³; пунктир - річна рекомендація ВООЗ (5 мкг/м³)",
                  color=TEXT2, fontsize=10)
    fig.tight_layout()
    save(fig, DOCS / "figures" / "fig_city_season_pm25.png")


def no2_profile(df):
    fig, axes = plt.subplots(2, 3, figsize=(10, 5), sharex=True, sharey=True)
    for ax, city in zip(axes.flat, CITY_ORDER):
        d = df[df["city_name"] == city].sort_values("hour")
        for a, b in ((7, 9), (17, 19)):
            ax.axvspan(a - 0.5, b + 0.5, color=GRID, lw=0)
        ax.plot(d["hour"], d["no2_avg"].astype(float), color=BLUE)
        ax.set_title(city, color=TEXT)
        ax.set_xticks([0, 6, 12, 18, 23])
    fig.supxlabel("Година доби (київський час); сірим - години пік", color=TEXT2, fontsize=10)
    fig.supylabel("Середня концентрація NO₂, мкг/м³", color=TEXT2, fontsize=10)
    fig.tight_layout()
    save(fig, DOCS / "figures" / "fig_no2_hourly.png")


def weather_effect(wind, blh):
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.4), sharey=True)
    a1.plot(wind["wind_bin"].astype(float) + 2.5, wind["pm25_avg"].astype(float), color=BLUE, marker="o", ms=5)
    a1.set_xlabel("Швидкість вітру, км/год (середина інтервалу)")
    a1.set_ylabel("Середня PM2.5, мкг/м³")
    a2.plot(blh["blh_bin"].astype(float) + 125, blh["pm25_avg"].astype(float), color=BLUE, marker="o", ms=5)
    a2.set_xlabel("Висота шару перемішування, м")
    fig.tight_layout()
    save(fig, DOCS / "figures" / "fig_weather_pm25.png")


def run(spark=None):
    (DOCS / "reports").mkdir(parents=True, exist_ok=True)
    r = query_all()
    heatmap_city_month(r["city_month"])
    bars_city_season(r["city_season"])
    no2_profile(r["hourly_profile"])
    weather_effect(r["wind_bins"], r["blh_bins"])
    with pd.option_context("display.width", 200, "display.max_columns", 20):
        for name in ["city_season", "city_year", "heating", "who_days", "wind_bins", "blh_bins"]:
            print(f"\n{name}\n", r[name].to_string(index=False))
