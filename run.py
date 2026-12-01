import sys; sys.path.insert(0, '.')
from dagster import materialize
from pit_demo.definitions import (wind_forecasts, demand_forecasts, wind_actuals, prices,
    wind_forecast_freshness, demand_forecast_freshness, prices_complete, prices_plausible, wind_forecast_plausible)
res = materialize([wind_forecasts, demand_forecasts, wind_actuals, prices,
                   wind_forecast_freshness, demand_forecast_freshness, prices_complete, prices_plausible, wind_forecast_plausible])
for ev in res.get_asset_check_evaluations():
    print(ev.check_name, "PASS" if ev.passed else "FLAG", {k: v.value for k, v in ev.metadata.items() if k != "examples"})
