import sys; sys.path.insert(0, '.')
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pit_demo import backtest as b, store as s

OUT = Path("charts"); OUT.mkdir(exist_ok=True)
INK, MUTED, HONEST, LEAKY = "#1f2328", "#6e7781", "#2f6fdb", "#d1495b"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 12, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
                     "xtick.color": MUTED, "ytick.color": MUTED})

h = b.run(b.HONEST_TIME).set_index("day")
l = b.run(b.LEAKY_TIME).set_index("day")
rev = s.q(f"""SELECT toDate(h.valid_time) AS day, avg(abs(l.wind_fc - h.wind_fc)) AS rev_mw
    FROM ({b.as_of_sql(b.HONEST_TIME)}) h JOIN ({b.as_of_sql(b.LEAKY_TIME)}) l ON h.valid_time = l.valid_time
    GROUP BY day""").set_index("day")
d = pd.concat([h.pnl_gbp.rename("honest"), l.pnl_gbp.rename("leaky"), rev], axis=1)
d["group"] = pd.qcut(d.rev_mw, 2, labels=["Calmer half of days", "Half of days where the\nwind forecast moved most"])
g = d.groupby("group", observed=True)[["honest", "leaky"]].sum()
infl = (g.leaky / g.honest - 1) * 100
print(g.round(), infl.round(1), "overall", round((d.leaky.sum() / d.honest.sum() - 1) * 100, 1))

# Chart 1: the finding
fig, ax = plt.subplots(figsize=(9, 4.8), dpi=200)
x = range(len(g)); w = 0.36
ax.bar([i - w/2 for i in x], g.honest / 1000, w, color=HONEST, label="Honest: forecast as known at 10:00 the day before")
ax.bar([i + w/2 for i in x], g.leaky / 1000, w, color=LEAKY, label="Leaky: latest forecast stored")
for i, (hv, lv, p) in enumerate(zip(g.honest, g.leaky, infl)):
    ax.text(i + w/2, lv / 1000 + 0.6, f"{p:+.0f}%", ha="center", color=LEAKY, fontsize=13, fontweight="bold")
ax.set_xticks(list(x)); ax.set_xticklabels(g.index, color=INK)
ax.set_ylabel("Toy P&L, £k (1 MWh per half-hour, Sep to Nov 2026)")
ax.legend(frameon=False, loc="upper left", fontsize=10)
ax.set_ylim(0, max(g.leaky / 1000) * 1.25)
fig.tight_layout(); fig.savefig(OUT / "1_finding.png"); plt.close(fig)

# Chart 2: the forecast fan for the hour with the biggest revision
top = s.q(f"""SELECT h.valid_time AS vt, abs(l.wind_fc - h.wind_fc) AS r
    FROM ({b.as_of_sql(b.HONEST_TIME)}) h JOIN ({b.as_of_sql(b.LEAKY_TIME)}) l ON h.valid_time = l.valid_time
    ORDER BY r DESC LIMIT 1""")
vt = pd.Timestamp(top.vt.iloc[0]).floor("h")
fan = s.q(f"""SELECT published_at, value_mw FROM pit.forecasts
    WHERE feed = 'wind' AND valid_time = '{vt:%Y-%m-%d %H:%M:%S}' ORDER BY published_at""")
decision = vt.normalize() - pd.Timedelta(hours=14)
fig, ax = plt.subplots(figsize=(9, 4.4), dpi=200)
before = fan[fan.published_at <= decision]; after = fan[fan.published_at > decision]
ax.plot(fan.published_at, fan.value_mw / 1000, color=MUTED, lw=1, zorder=1)
ax.scatter(before.published_at, before.value_mw / 1000, color=HONEST, s=36, zorder=2, label="Known at decision time")
ax.scatter(after.published_at, after.value_mw / 1000, color=LEAKY, s=36, zorder=2, label="Published after the decision")
ax.axvline(decision, color=HONEST, ls="--", lw=1); ax.axvline(vt, color=INK, ls=":", lw=1)
ax.text(decision, ax.get_ylim()[1], " decision, 10:00 day before", color=HONEST, va="top", fontsize=10)
ax.text(vt, ax.get_ylim()[1], " delivery", color=INK, va="top", fontsize=10)
ax.set_ylabel("GB wind forecast, GW")
ax.set_title(f"Every wind forecast Elexon published for {vt:%d %b %Y, %H:%M} UTC", loc="left", color=INK, fontsize=12)
ax.legend(frameon=False, loc="upper left", bbox_to_anchor=(0, 0.92), fontsize=10)
import matplotlib.dates as mdates
ax.xaxis.set_major_formatter(mdates.DateFormatter("%d %b\n%H:%M"))
fig.tight_layout(); fig.savefig(OUT / "2_forecast_fan.png"); plt.close(fig)
print("fan", vt, len(fan), fan.value_mw.min(), fan.value_mw.max(), "decision", decision,
      "value at decision", before.value_mw.iloc[-1] if len(before) else None, "last", fan.value_mw.iloc[-1])
