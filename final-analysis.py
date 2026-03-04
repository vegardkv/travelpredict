"""
Bus commute delay analysis.

Produces three HTML outputs in the 'output/' directory:
  - interactive_timeline.html  – delay over time with day/slot filter buttons
  - delay_boxplots.html        – delay distribution by day-of-week × time slot
  - summary.html               – human-readable statistics summary
"""

from pathlib import Path

import pandas as pd
import plotly.graph_objects as go

from entur_collector.dataanalysis.deviationssampler import refine_deviations

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

OUTPUT_DIR = Path("output")
OUTPUT_DIR.mkdir(exist_ok=True)

DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"]
DAY_SHORT  = ["Mon", "Tue", "Wed", "Thu", "Fri"]

# Plotly color sequence (one per time slot)
SLOT_COLORS = ["#636EFA", "#EF553B", "#00CC96", "#AB63FA", "#FFA15A"]

# ---------------------------------------------------------------------------
# Load & parse
# ---------------------------------------------------------------------------

df = refine_deviations()

# aimed_arrival may come back as object/string (tz-aware CSV strings are not
# auto-parsed by pandas 2.x parse_dates). Force-parse and normalise to Oslo time.
df["aimed_arrival"] = pd.to_datetime(df["aimed_arrival"], utc=True)
df["aimed_arrival"] = df["aimed_arrival"].dt.tz_convert("Europe/Oslo")
df["date"]    = df["aimed_arrival"].dt.date
df["date_dt"] = pd.to_datetime(df["date"])

# expected_delay is already a timedelta coming from refine_deviations().
df["delay_min"] = df["expected_delay"].dt.total_seconds() / 60.0

# time_of_day is a datetime.time object → format as "HH:MM" string
df["time_of_day"] = df["time_of_day"].apply(
    lambda t: t.strftime("%H:%M") if hasattr(t, "strftime") else str(t)[:5]
)

df["day_of_week"] = df["day_of_week"].astype(int)

time_slots = sorted(df["time_of_day"].unique())

print(f"Loaded {len(df)} rows | {df['date'].nunique()} unique days | slots: {time_slots}")

# ---------------------------------------------------------------------------
# 1. Interactive timeline
# ---------------------------------------------------------------------------
# Strategy:
#   • One trace per time slot (always 5 traces)
#   • Day-of-week buttons restyle x/y data via pre-computed arrays so the
#     legend stays stable and the chart updates instantly.

fig_timeline = go.Figure()


def slot_data(slot: str, day: int | None):
    """Return (dates, delays, hover) arrays for a given slot, optionally filtered to one weekday."""
    mask = df["time_of_day"] == slot
    if day is not None:
        mask &= df["day_of_week"] == day
    sub = df[mask].sort_values("date_dt")
    hover = (
        sub["date"].astype(str)
        + "  (" + sub["day_of_week"].map(lambda d: DAY_NAMES[d]) + ")"
        + "<br>Delay: " + sub["delay_min"].round(1).astype(str) + " min"
    )
    return sub["date_dt"].tolist(), sub["delay_min"].tolist(), hover.tolist()


# Add default traces (all days)
for i, slot in enumerate(time_slots):
    x_all, y_all, hov_all = slot_data(slot, None)
    fig_timeline.add_trace(go.Scatter(
        x=x_all,
        y=y_all,
        mode="markers+lines",
        name=slot,
        text=hov_all,
        hovertemplate="%{text}<extra></extra>",
        line=dict(color=SLOT_COLORS[i], width=1),
        marker=dict(size=5, color=SLOT_COLORS[i]),
        connectgaps=False,
    ))

# Build restyle args for each filter button
filter_options = [("All days", None)] + [(f"{DAY_NAMES[d]} only", d) for d in range(5)]

buttons = []
for label, day_filter in filter_options:
    new_x, new_y, new_text = [], [], []
    for slot in time_slots:
        x, y, txt = slot_data(slot, day_filter)
        new_x.append(x)
        new_y.append(y)
        new_text.append(txt)
    buttons.append(dict(
        label=label,
        method="restyle",
        args=[{"x": new_x, "y": new_y, "text": new_text}],
    ))

fig_timeline.update_layout(
    title=dict(text="Bus Commute Delay Over Time", font=dict(size=20)),
    xaxis_title="Date",
    yaxis_title="Delay (minutes)",
    hovermode="closest",
    legend=dict(
        title="Departure slot",
        orientation="h",
        yanchor="bottom",
        y=1.02,
        xanchor="right",
        x=1,
    ),
    updatemenus=[dict(
        type="buttons",
        direction="right",
        x=0.0,
        xanchor="left",
        y=1.18,
        yanchor="top",
        showactive=True,
        buttons=buttons,
        bgcolor="#f0f0f0",
        bordercolor="#aaaaaa",
        font=dict(size=12),
    )],
    annotations=[dict(
        text="Filter by day:",
        x=0,
        xanchor="left",
        y=1.13,
        yanchor="top",
        xref="paper",
        yref="paper",
        showarrow=False,
        font=dict(size=12),
    )],
    margin=dict(t=120),
    template="plotly_white",
    height=550,
)

timeline_path = OUTPUT_DIR / "interactive_timeline.html"
fig_timeline.write_html(str(timeline_path), include_plotlyjs="cdn")
print(f"Written: {timeline_path}")

# ---------------------------------------------------------------------------
# 2. Box plots: delay by day-of-week, one box per time slot
# ---------------------------------------------------------------------------

fig_box = go.Figure()

for i, slot in enumerate(time_slots):
    slot_df = df[df["time_of_day"] == slot]
    fig_box.add_trace(go.Box(
        x=[DAY_SHORT[d] for d in slot_df["day_of_week"]],
        y=slot_df["delay_min"],
        name=slot,
        marker_color=SLOT_COLORS[i],
        boxmean="sd",           # show mean + ±1 SD marker
        jitter=0.3,
        pointpos=-1.5,
        boxpoints="outliers",
    ))

fig_box.update_layout(
    title=dict(text="Delay Distribution by Day of Week & Departure Slot", font=dict(size=20)),
    xaxis=dict(
        title="Day of week",
        categoryorder="array",
        categoryarray=DAY_SHORT,
    ),
    yaxis_title="Delay (minutes)",
    boxmode="group",
    legend=dict(
        title="Departure slot",
        orientation="h",
        yanchor="bottom",
        y=1.02,
        xanchor="right",
        x=1,
    ),
    template="plotly_white",
    height=550,
    margin=dict(t=100),
)

boxplot_path = OUTPUT_DIR / "delay_boxplots.html"
fig_box.write_html(str(boxplot_path), include_plotlyjs="cdn")
print(f"Written: {boxplot_path}")

# ---------------------------------------------------------------------------
# 3. Summary HTML
# ---------------------------------------------------------------------------

date_range   = f"{df['date'].min()} – {df['date'].max()}"
n_obs        = len(df)
n_days       = df["date"].nunique()
overall_mean = df["delay_min"].mean()
overall_med  = df["delay_min"].median()
over_5       = (df["delay_min"] > 5).mean() * 100
over_10      = (df["delay_min"] > 10).mean() * 100
over_15      = (df["delay_min"] > 15).mean() * 100

worst10 = df.nlargest(10, "delay_min")[["date", "time_of_day", "day_of_week", "delay_min"]].copy()
worst10["day"] = worst10["day_of_week"].map(lambda d: DAY_NAMES[d])
worst10["delay_min"] = worst10["delay_min"].round(1)

# Pivot table: mean / median delay by day × slot
pivot_mean = (
    df.groupby(["day_of_week", "time_of_day"])["delay_min"]
    .mean().round(1)
    .unstack("time_of_day")
)
pivot_mean.index = [DAY_SHORT[d] for d in pivot_mean.index]

pivot_med = (
    df.groupby(["day_of_week", "time_of_day"])["delay_min"]
    .median().round(1)
    .unstack("time_of_day")
)
pivot_med.index = [DAY_SHORT[d] for d in pivot_med.index]

# Monthly averages
monthly = (
    df.groupby("month")["delay_min"]
    .agg(mean="mean", median="median", count="count")
    .round(1)
)
month_names = {
    1:"Jan", 2:"Feb", 3:"Mar", 4:"Apr", 5:"May", 6:"Jun",
    7:"Jul", 8:"Aug", 9:"Sep", 10:"Oct", 11:"Nov", 12:"Dec",
}
monthly.index = monthly.index.map(month_names)


def highlight_row(row):
    """Return list of <td> strings with color-coded background for delay values."""
    cells = []
    for val in row:
        try:
            v = float(val)
            if v < 5:
                bg = "#c8e6c9"
            elif v < 10:
                bg = "#fff9c4"
            elif v < 15:
                bg = "#ffe0b2"
            else:
                bg = "#ffcdd2"
            cells.append(f'<td style="background:{bg};text-align:center">{val}</td>')
        except (TypeError, ValueError):
            cells.append(f"<td>{val}</td>")
    return cells


def heatmap_table(pivot: pd.DataFrame, caption: str) -> str:
    cols = list(pivot.columns)
    rows_html = ""
    for idx, row in pivot.iterrows():
        cells = highlight_row(row.values)
        rows_html += f"<tr><th>{idx}</th>{''.join(cells)}</tr>\n"
    header = "<tr><th>Day \\ Slot</th>" + "".join(f"<th>{c}</th>" for c in cols) + "</tr>"
    return f"""
    <div class="section">
      <h2>{caption}</h2>
      <table class="data-table">
        <thead>{header}</thead>
        <tbody>{rows_html}</tbody>
      </table>
      <p class="legend">
        <span class="chip green">&lt; 5 min</span>
        <span class="chip yellow">5–10 min</span>
        <span class="chip orange">10–15 min</span>
        <span class="chip red">&gt; 15 min</span>
      </p>
    </div>"""


worst_rows = ""
for _, r in worst10.iterrows():
    worst_rows += (
        f"<tr><td>{r['date']}</td><td>{r['day']}</td>"
        f"<td>{r['time_of_day']}</td><td>{r['delay_min']} min</td></tr>\n"
    )

monthly_rows = ""
for m, r in monthly.iterrows():
    monthly_rows += (
        f"<tr><td>{m}</td><td>{r['mean']} min</td>"
        f"<td>{r['median']} min</td><td>{int(r['count'])}</td></tr>\n"
    )

percentile_rows = ""
for slot in time_slots:
    s = df[df["time_of_day"] == slot]["delay_min"]
    vals = [s.min(), s.quantile(0.25), s.median(), s.quantile(0.75),
            s.quantile(0.90), s.quantile(0.95), s.max(), s.mean()]
    cells = "".join(f'<td style="text-align:center">{v:.1f}</td>' for v in vals)
    percentile_rows += (
        f"<tr><td><b>{slot}</b></td>{cells}"
        f'<td style="text-align:center">{len(s)}</td></tr>\n'
    )

html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Bus Commute Delay – Summary</title>
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: #f7f8fb;
    color: #2d2d2d;
    padding: 32px 24px;
  }}
  h1 {{ font-size: 2rem; margin-bottom: 6px; color: #1a1a2e; }}
  .subtitle {{ color: #666; margin-bottom: 32px; font-size: 0.95rem; }}
  .cards {{
    display: flex; flex-wrap: wrap; gap: 16px; margin-bottom: 32px;
  }}
  .card {{
    background: #fff;
    border-radius: 12px;
    padding: 20px 26px;
    box-shadow: 0 2px 8px rgba(0,0,0,0.07);
    min-width: 160px;
    flex: 1;
  }}
  .card .label {{ font-size: 0.78rem; text-transform: uppercase; color: #888; letter-spacing: 0.05em; }}
  .card .value {{ font-size: 1.9rem; font-weight: 700; color: #1a1a2e; margin-top: 4px; }}
  .card .sub   {{ font-size: 0.82rem; color: #888; margin-top: 4px; }}
  .section {{
    background: #fff;
    border-radius: 12px;
    padding: 24px 28px;
    box-shadow: 0 2px 8px rgba(0,0,0,0.07);
    margin-bottom: 24px;
  }}
  .section h2 {{ font-size: 1.15rem; margin-bottom: 16px; color: #1a1a2e; }}
  table.data-table {{
    border-collapse: collapse;
    width: 100%;
    font-size: 0.88rem;
  }}
  table.data-table th, table.data-table td {{
    border: 1px solid #e8eaf0;
    padding: 7px 12px;
  }}
  table.data-table thead th {{
    background: #f0f2f8;
    font-weight: 600;
    text-align: center;
  }}
  table.data-table tbody tr:hover {{ background: #f9f9fb; }}
  .legend {{ margin-top: 12px; font-size: 0.8rem; display: flex; gap: 12px; flex-wrap: wrap; }}
  .chip {{
    display: inline-block; padding: 2px 10px;
    border-radius: 12px; font-weight: 600;
  }}
  .chip.green  {{ background: #c8e6c9; }}
  .chip.yellow {{ background: #fff9c4; }}
  .chip.orange {{ background: #ffe0b2; }}
  .chip.red    {{ background: #ffcdd2; }}
  .two-col {{ display: flex; gap: 24px; flex-wrap: wrap; }}
  .two-col > div {{ flex: 1; min-width: 320px; }}
</style>
</head>
<body>
<h1>Bus Commute Delay Analysis</h1>
<p class="subtitle">Period: {date_range} &nbsp;·&nbsp; Data extracted from real-time predictions</p>

<div class="cards">
  <div class="card">
    <div class="label">Observations</div>
    <div class="value">{n_obs:,}</div>
    <div class="sub">across {n_days} weekdays</div>
  </div>
  <div class="card">
    <div class="label">Mean delay</div>
    <div class="value">{overall_mean:.1f} min</div>
    <div class="sub">median {overall_med:.1f} min</div>
  </div>
  <div class="card">
    <div class="label">Delayed &gt; 5 min</div>
    <div class="value">{over_5:.0f}%</div>
    <div class="sub">of all departures</div>
  </div>
  <div class="card">
    <div class="label">Delayed &gt; 10 min</div>
    <div class="value">{over_10:.0f}%</div>
    <div class="sub">of all departures</div>
  </div>
  <div class="card">
    <div class="label">Delayed &gt; 15 min</div>
    <div class="value">{over_15:.0f}%</div>
    <div class="sub">of all departures</div>
  </div>
</div>

{heatmap_table(pivot_mean, "Mean Delay (minutes) — by Day × Departure Slot")}
{heatmap_table(pivot_med,  "Median Delay (minutes) — by Day × Departure Slot")}

<div class="two-col">
  <div class="section">
    <h2>Monthly Overview</h2>
    <table class="data-table">
      <thead><tr><th>Month</th><th>Mean delay</th><th>Median delay</th><th>Observations</th></tr></thead>
      <tbody>{monthly_rows}</tbody>
    </table>
  </div>
  <div class="section">
    <h2>Top 10 Worst Departures</h2>
    <table class="data-table">
      <thead><tr><th>Date</th><th>Day</th><th>Slot</th><th>Delay</th></tr></thead>
      <tbody>{worst_rows}</tbody>
    </table>
  </div>
</div>

<div class="section">
  <h2>Delay Percentiles by Departure Slot</h2>
  <table class="data-table">
    <thead>
      <tr>
        <th>Slot</th><th>Min</th><th>P25</th><th>Median</th><th>P75</th>
        <th>P90</th><th>P95</th><th>Max</th><th>Mean</th><th>Count</th>
      </tr>
    </thead>
    <tbody>{percentile_rows}</tbody>
  </table>
</div>

</body>
</html>"""

summary_path = OUTPUT_DIR / "summary.html"
summary_path.write_text(html_content, encoding="utf-8")
print(f"Written: {summary_path}")
print("Done.")
