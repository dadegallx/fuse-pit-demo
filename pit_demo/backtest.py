"""The same toy rule, backtested twice on the same three months.

honest: each decision sees only forecasts published by 10:00 UTC the day before
leaky:  each decision sees the latest version stored, as a "latest only" table would

The rule (a toy, not a strategy): for tomorrow's 48 half-hours, go long the
24 where forecast residual demand (demand minus wind) is highest and short
the 24 where it is lowest. P&L per MWh = position x (price - day's mean price).
"""
from . import store

DECISIONS = """
    SELECT valid_time,
           {decision_time} AS decision_time
    FROM pit.prices
    WHERE valid_time >= '2026-09-01' AND valid_time < '2026-11-30'
"""

# The query that matters: ASOF JOIN picks, for every half-hour, the latest
# forecast published at or before the decision time. Nothing later can leak in.
AS_OF = """
SELECT d.valid_time AS valid_time, d.decision_time AS decision_time,
       w.value_mw  AS wind_fc,   w.published_at AS wind_published,
       dm.value_mw AS demand_fc, dm.published_at AS demand_published
FROM ({decisions}) AS d
ASOF LEFT JOIN (SELECT valid_time, published_at, value_mw FROM pit.forecasts WHERE feed = 'wind') AS w
    ON w.valid_time = toStartOfHour(d.valid_time) AND w.published_at <= d.decision_time
ASOF LEFT JOIN (SELECT valid_time, published_at, value_mw FROM pit.forecasts WHERE feed = 'demand') AS dm
    ON dm.valid_time = d.valid_time AND dm.published_at <= d.decision_time
"""

HONEST_TIME = "toStartOfDay(valid_time) - INTERVAL 14 HOUR"   # 10:00 UTC the day before
LEAKY_TIME = "valid_time + INTERVAL 7 DAY"   # whatever version is stored last ("latest only" table)

PNL = """
WITH sig AS (
    SELECT a.*, p.price_gbp, toDate(a.valid_time) AS day,
           demand_fc - wind_fc AS residual
    FROM ({as_of}) AS a
    INNER JOIN pit.prices p ON p.valid_time = a.valid_time
    WHERE wind_published > '1970-01-02' AND demand_published > '1970-01-02'
),
ranked AS (
    SELECT *,
           if(residual >= median(residual) OVER (PARTITION BY day), 1, -1) AS position,
           price_gbp - avg(price_gbp) OVER (PARTITION BY day) AS price_vs_day
    FROM sig
)
SELECT day, sum(position * price_vs_day) AS pnl_gbp, count() AS half_hours
FROM ranked GROUP BY day ORDER BY day
"""


def as_of_sql(decision_time):
    return AS_OF.format(decisions=DECISIONS.format(decision_time=decision_time))


def run(decision_time):
    return store.q(PNL.format(as_of=as_of_sql(decision_time)))
