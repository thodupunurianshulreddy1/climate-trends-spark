"""Draw docs/france_warming.png from the exported gold tables (run after `pipeline export`)."""

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

TEXT, MUTED, GRID = "#191919", "#666666", "#e7e7e7"
COOL, WARM, LINE = "#257de0", "#ec4647", "#257de0"


def main(export_dir: Path, out: Path) -> None:
    a = pd.read_csv(export_dir / "gold_france_annual.csv").sort_values("year")
    plt.rcParams.update(
        {
            "font.size": 10,
            "text.color": TEXT,
            "axes.labelcolor": MUTED,
            "xtick.color": MUTED,
            "ytick.color": MUTED,
            "axes.edgecolor": GRID,
        }
    )
    fig, (top, bottom) = plt.subplots(
        2, 1, figsize=(10, 6.6), sharex=True, gridspec_kw={"height_ratios": [3, 2], "hspace": 0.35}
    )
    colors = [WARM if v > 0 else COOL for v in a.mean_anomaly_c]
    top.bar(a.year, a.mean_anomaly_c, width=0.8, color=colors, edgecolor="white", linewidth=0.5)
    top.axhline(0, color=MUTED, linewidth=0.8)
    top.set_title(
        "Yearly temperature vs the 1991–2020 average, mean of French stations (°C)", loc="left", fontsize=11, color=TEXT
    )
    for y in (a.year.min(), a.loc[a.mean_anomaly_c.idxmax(), "year"]):
        v = a.loc[a.year == y, "mean_anomaly_c"].item()
        top.annotate(
            f"{y}: {v:+.1f}",
            (y, v),
            xytext=(0, 4 if v > 0 else -12),
            textcoords="offset points",
            ha="center",
            fontsize=9,
            color=TEXT,
        )
    bottom.plot(a.year, a.avg_hot_days, color=LINE, linewidth=2)
    bottom.set_ylim(bottom=0)
    bottom.set_title("Days at or above 30 °C per station per year", loc="left", fontsize=11, color=TEXT)
    for ax in (top, bottom):
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        for s in ("top", "right", "left"):
            ax.spines[s].set_visible(False)
        ax.tick_params(length=0)
    fig.text(
        0.01,
        0.01,
        f"NOAA GSOD daily data, {a.stations.min()}–{a.stations.max()} stations per year. "
        "Built with PySpark + Delta Lake (climate-trends-spark).",
        fontsize=8,
        color=MUTED,
    )
    fig.savefig(out, dpi=150, bbox_inches="tight", facecolor="white")


if __name__ == "__main__":
    main(
        Path(sys.argv[1] if len(sys.argv) > 1 else "exports"),
        Path(sys.argv[2] if len(sys.argv) > 2 else "docs/france_warming.png"),
    )
