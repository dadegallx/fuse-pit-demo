"""ClickHouse, embedded (chDB), so the demo runs on a laptop with no server.

The one rule: every forecast row has two times.
  valid_time   the half-hour (or hour) it describes
  published_at when we learned it
Nothing is ever updated or overwritten. A revision is just a new row.
"""
from pathlib import Path

from chdb import session as chs

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "clickhouse"
_sess = None

SCHEMA = """
CREATE DATABASE IF NOT EXISTS pit;

CREATE TABLE IF NOT EXISTS pit.forecasts (
    feed         LowCardinality(String),   -- 'wind' or 'demand'
    valid_time   DateTime('UTC'),          -- the period the value describes
    published_at DateTime('UTC'),          -- when Elexon published it
    value_mw     Float64
) ENGINE = ReplacingMergeTree
ORDER BY (feed, valid_time, published_at);

CREATE TABLE IF NOT EXISTS pit.actuals (
    feed         LowCardinality(String),   -- 'wind'
    valid_time   DateTime('UTC'),
    published_at DateTime('UTC'),
    value_mw     Float64
) ENGINE = ReplacingMergeTree
ORDER BY (feed, valid_time, published_at);

CREATE TABLE IF NOT EXISTS pit.prices (
    valid_time   DateTime('UTC'),          -- start of the half-hour
    price_gbp    Float64,                  -- APX market index, GBP/MWh
    volume_mwh   Float64
) ENGINE = ReplacingMergeTree
ORDER BY valid_time;
"""


def sess():
    global _sess
    if _sess is None:
        DB_PATH.mkdir(parents=True, exist_ok=True)
        _sess = chs.Session(str(DB_PATH))
        for stmt in SCHEMA.split(";"):
            if stmt.strip():
                _sess.query(stmt)
    return _sess


def q(sql, fmt="DataFrame"):
    return sess().query(sql, fmt)


def insert_df(table, df):
    """Insert a pandas DataFrame via chDB's Python() table function."""
    import chdb  # noqa: F401
    globals()["_df"] = df
    cols = ", ".join(df.columns)
    sess().query(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM Python(_df)")
