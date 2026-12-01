"""Dagster assets: Elexon -> ClickHouse, with checks on every load."""
import json
from datetime import date

import pandas as pd
from dagster import (AssetCheckResult, AssetCheckSeverity, Definitions,
                     asset, asset_check, MetadataValue)

from . import elexon, store
from .elexon import RAW

START, END = date(2026, 8, 29), date(2026, 11, 30)


def _load(dataset, filt=None):
    rows = []
    for d in elexon.days(START, END):
        rows += json.loads((RAW / dataset / f"{d}.json").read_text()) if (RAW / dataset / f"{d}.json").exists() else elexon.published_on(dataset, d)
    df = pd.DataFrame(rows)
    return df if filt is None else df[filt(df)]


def _ts(s):
    return pd.to_datetime(s, utc=True)


@asset(group_name="ingest")
def wind_forecasts():
    """Elexon WINDFOR: GB wind generation forecast, hourly, every published version."""
    df = _load("WINDFOR")
    out = pd.DataFrame({"feed": "wind", "valid_time": _ts(df.startTime),
                        "published_at": _ts(df.publishTime), "value_mw": df.generation.astype(float)})
    store.q("ALTER TABLE pit.forecasts DELETE WHERE feed = 'wind'")
    store.insert_df("pit.forecasts", out)
    return None


@asset(group_name="ingest")
def demand_forecasts():
    """Elexon NDF: national demand forecast, half-hourly, every published version."""
    df = _load("NDF", lambda d: d.boundary == "N")
    out = pd.DataFrame({"feed": "demand", "valid_time": _ts(df.startTime),
                        "published_at": _ts(df.publishTime), "value_mw": df.demand.astype(float)})
    store.q("ALTER TABLE pit.forecasts DELETE WHERE feed = 'demand'")
    store.insert_df("pit.forecasts", out)


@asset(group_name="ingest")
def wind_actuals():
    """Elexon FUELHH: what wind actually generated, half-hourly."""
    df = _load("FUELHH", lambda d: d.fuelType == "WIND")
    out = pd.DataFrame({"feed": "wind", "valid_time": _ts(df.startTime),
                        "published_at": _ts(df.publishTime), "value_mw": df.generation.astype(float)})
    store.q("TRUNCATE TABLE pit.actuals")
    store.insert_df("pit.actuals", out)


@asset(group_name="ingest")
def prices():
    """Elexon market index (APX), GBP/MWh per half-hour."""
    rows = []
    for d in elexon.days(START, END):
        rows += elexon.market_index(d)
    df = pd.DataFrame(rows).drop_duplicates("startTime")
    out = pd.DataFrame({"valid_time": _ts(df.startTime), "price_gbp": df.price.astype(float),
                        "volume_mwh": df.volume.astype(float)})
    store.q("TRUNCATE TABLE pit.prices")
    store.insert_df("pit.prices", out)


# ---------- checks: freshness, completeness, plausible ranges ----------

def _freshness(feed, max_gap_h):
    df = store.q(f"""
        SELECT published_at,
               dateDiff('minute', lagInFrame(published_at) OVER (ORDER BY published_at), published_at) / 60 AS gap_h
        FROM (SELECT DISTINCT published_at FROM pit.forecasts WHERE feed = '{feed}')
        ORDER BY published_at""").iloc[1:]
    late = df[df.gap_h > max_gap_h]
    return AssetCheckResult(passed=late.empty, severity=AssetCheckSeverity.WARN,
                            metadata={"late_publications": len(late),
                                      "examples": MetadataValue.md(late.head(5).to_markdown())})


@asset_check(asset=wind_forecasts, description="Elexon publishes wind forecasts every 2 to 4 hours")
def wind_forecast_freshness():
    return _freshness("wind", 4)


@asset_check(asset=demand_forecasts, description="Elexon publishes demand forecasts every 30 minutes")
def demand_forecast_freshness():
    return _freshness("demand", 1)


@asset_check(asset=prices, description="Every half-hour has a price")
def prices_complete():
    df = store.q(f"""
        WITH slots AS (
            SELECT toDateTime('{START}', 'UTC') + INTERVAL 30 * number MINUTE AS t
            FROM numbers(toUInt64(dateDiff('minute', toDateTime('{START}', 'UTC'), toDateTime('{END}', 'UTC')) / 30)))
        SELECT t FROM slots LEFT ANTI JOIN pit.prices p ON p.valid_time = slots.t""")
    return AssetCheckResult(passed=df.empty, severity=AssetCheckSeverity.WARN,
                            metadata={"missing_half_hours": len(df),
                                      "examples": MetadataValue.md(df.head(5).to_markdown())})


@asset_check(asset=prices, description="Prices within a plausible range, and not stuck at zero with volume")
def prices_plausible():
    df = store.q("""SELECT * FROM pit.prices
                    WHERE price_gbp < -200 OR price_gbp > 1500 OR (price_gbp = 0 AND volume_mwh = 0)""")
    return AssetCheckResult(passed=df.empty, severity=AssetCheckSeverity.WARN,
                            metadata={"suspicious_rows": len(df),
                                      "examples": MetadataValue.md(df.head(5).to_markdown())})


@asset_check(asset=wind_forecasts, description="Wind forecasts within GB capacity (0 to 32 GW)")
def wind_forecast_plausible():
    df = store.q("SELECT * FROM pit.forecasts WHERE feed='wind' AND (value_mw < 0 OR value_mw > 32000)")
    return AssetCheckResult(passed=df.empty, severity=AssetCheckSeverity.WARN,
                            metadata={"out_of_range": len(df)})


defs = Definitions(assets=[wind_forecasts, demand_forecasts, wind_actuals, prices],
                   asset_checks=[wind_forecast_freshness, demand_forecast_freshness, prices_complete, prices_plausible,
                                 wind_forecast_plausible])
