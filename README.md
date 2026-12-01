# Point-in-time GB power data: a one-day demo

**Store only the latest wind forecast, and a backtest looks 8% better on the days it moved most.**

![Honest vs leaky backtest](charts/1_finding.png)

A small version of a trading data platform, built on public [Elexon](https://bmrs.elexon.co.uk/) data
(Sep to Nov 2026), in ClickHouse (embedded, via [chDB](https://github.com/chdb-io/chdb)) and Dagster.

## The idea

Every forecast row has two times: the period it describes (`valid_time`) and when it was published
(`published_at`). Nothing is overwritten; a revision is a new row. A backtest then asks for the data
*as of* its decision time with an `ASOF JOIN`, so nothing published later can leak in.

![Forecast fan](charts/2_forecast_fan.png)

## What's here

| File | What it does |
| --- | --- |
| `pit_demo/elexon.py` | Pulls WINDFOR (wind forecast), NDF (demand forecast), FUELHH (actual generation) and the APX market index from Elexon's free API. Caches raw JSON per day. |
| `pit_demo/store.py` | ClickHouse schema: `forecasts`, `actuals`, `prices`. Append-only. |
| `pit_demo/definitions.py` | Dagster assets for each feed, plus checks: freshness, completeness, plausible ranges. |
| `pit_demo/backtest.py` | The as-of query and the toy rule, run honest and leaky. |
| `charts.py` | Draws the two charts. |

## Run it

```bash
pip install -r requirements.txt
python pull.py      # ~1 minute, ~70 MB of JSON
python run.py       # Dagster: load into ClickHouse and run the checks
python charts.py    # backtest + charts
# or explore in the UI: dagster dev -m pit_demo.definitions
```

## Results (Sep to Nov 2026)

- About 24 versions of every hourly wind forecast. In 29% of half-hours the wind forecast moved by more than 1 GW between 10:00 the day before and the final stored version.
- 22% of stored wind forecast rows were published after the hour they describe.
- Toy rule P&L, leaky vs honest: +8% on the half of days where the wind forecast moved most, -2% on the calmer half, +3% overall.
- Checks flagged: a 3 h 22 min gap in demand forecasts and a 4 h 6 min gap in wind forecasts on 22 Oct; four half-hours on 11 Sep with a £0 price and zero volume.

## Honest notes

The rule (long the 24 half-hours with the highest forecast residual demand, short the rest, against the
day's mean price) is a toy, not a trading strategy. It exists to measure the data effect.
WINDFOR includes embedded wind, so it is not compared directly with FUELHH actuals here.

Davide Gallo · davide@davidegallo.ai
