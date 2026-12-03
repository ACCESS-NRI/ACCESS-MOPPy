"""Plot one observed native/published point; no climate fields are interpolated."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Polygon
from matplotlib.ticker import FuncFormatter

p = argparse.ArgumentParser()
p.add_argument(
    "--data", type=Path, default=Path(__file__).with_name("figure-point.json")
)
p.add_argument("--output-dir", type=Path, default=Path(__file__).parent)
a = p.parse_args()
d = json.loads(a.data.read_text())
a.output_dir.mkdir(parents=True, exist_ok=True)
plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 11,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "svg.fonttype": "none",
    }
)
navy = "#173448"
orange = "#c86325"
teal = "#087f8c"
grey = "#87939b"
fig, axes = plt.subplots(1, 2, figsize=(12, 7.1), sharex=True, sharey=True)
fig.patch.set_facecolor("#f7f9fb")
fig.suptitle(
    "A sea-ice value given the wrong latitude",
    x=0.075,
    ha="left",
    y=0.965,
    fontsize=23,
    fontweight="bold",
    color=navy,
)
fig.text(
    0.075,
    0.9,
    "CICE stores velocity at a grid corner. MOPPy uses the latitude of the cell centre.",
    fontsize=12,
    color=navy,
)
vx = d["supergrid_corner_lon"]
vy = d["supergrid_corner_lat"]
py = d["published_lat"]
tx = d["native_tlon"]
ty = d["published_lat"]
for idx, ax in enumerate(axes):
    ax.set_facecolor("white")
    for x in [vx - 1, vx, vx + 1]:
        ax.axvline(x, color="#d8e0e6", lw=1, zorder=0)
    for y in sorted(set(d["published_lat_vertices"])):
        ax.axhline(y, color="#d8e0e6", lw=1, zorder=0)
    ax.scatter([tx], [ty], c=grey, s=48, zorder=5)
    ax.text(
        tx - 0.02,
        ty - 0.07,
        "Cell centre",
        ha="right",
        va="top",
        color="#626f78",
        fontsize=10,
    )
    ax.set_xlim(vx - 0.85, vx + 0.85)
    ax.set_ylim(py - 0.47, vy + 0.49)
    ax.set_xticks([vx - 0.5, vx, vx + 0.5])
    ax.set_yticks([py, vy])
    ax.tick_params(labelsize=10, length=0, pad=8)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, pos: f"{v:g}°E"))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, pos: f"{abs(v):.3f}°S"))
    ax.spines[["left", "bottom"]].set_color("#c4cdd4")
    ax.set_xlabel("Longitude", labelpad=14, color=navy)
    for spine in ax.spines.values():
        spine.set_linewidth(0.7)
    if idx == 0:
        polygon = list(zip(d["published_lon_vertices"], d["published_lat_vertices"]))
        ax.add_patch(
            Polygon(
                polygon,
                closed=True,
                facecolor=orange,
                edgecolor=orange,
                alpha=0.16,
                lw=2,
                zorder=1,
            )
        )
        ax.scatter(
            [vx],
            [vy],
            facecolors="white",
            edgecolors=teal,
            marker="D",
            s=130,
            lw=2,
            zorder=6,
        )
        ax.text(
            vx + 0.08,
            vy + 0.06,
            "Native velocity\ncorner",
            color=teal,
            va="bottom",
            fontsize=11,
        )
        ax.scatter([vx], [py], c=orange, s=100, zorder=6)
        ax.text(
            vx + 0.08,
            py - 0.04,
            "Published\nlocation",
            color=orange,
            va="top",
            fontweight="bold",
        )
        ax.plot([tx, vx], [ty, ty], ls=":", color=grey, lw=1.5)
        ax.annotate(
            "",
            xy=(vx - 0.13, py),
            xytext=(vx - 0.13, vy),
            arrowprops={"arrowstyle": "<->", "color": orange, "lw": 1.7},
        )
        ax.text(
            vx - 0.18,
            (py + vy) / 2,
            f"{vy - py:.3f}°",
            ha="right",
            va="center",
            color=orange,
            fontsize=10,
            fontweight="bold",
        )
        ax.set_title(
            "Published file: wrong latitude",
            loc="left",
            pad=20,
            color=orange,
            fontweight="bold",
            fontsize=13,
        )
        ax.text(
            0.03,
            0.97,
            "Orange shading: written cell bounds",
            transform=ax.transAxes,
            va="top",
            fontsize=10,
            color=orange,
        )
    else:
        polygon = list(zip(d["expected_lon_vertices"], d["expected_lat_vertices"]))
        ax.add_patch(
            Polygon(
                polygon,
                closed=True,
                facecolor=teal,
                edgecolor=teal,
                alpha=0.14,
                lw=2,
                zorder=1,
            )
        )
        ax.scatter([vx], [vy], c=teal, marker="D", s=130, zorder=6)
        ax.text(
            vx + 0.08,
            vy + 0.06,
            "Correct\nlocation",
            color=teal,
            va="bottom",
            fontweight="bold",
        )
        ax.scatter([vx], [py], c=orange, marker="x", s=65, zorder=6)
        ax.annotate(
            "",
            xy=(vx, vy - 0.025),
            xytext=(vx, py + 0.03),
            arrowprops={"arrowstyle": "->", "color": teal, "lw": 2},
        )
        ax.text(
            vx + 0.09, py - 0.04, "Old location", color=orange, va="top", fontsize=10
        )
        ax.set_title(
            "Correction: use the corner latitude",
            loc="left",
            pad=20,
            color=teal,
            fontweight="bold",
            fontsize=13,
        )
        ax.text(
            0.03,
            0.97,
            "Teal shading: expected corner-cell bounds",
            transform=ax.transAxes,
            va="top",
            fontsize=10,
            color=teal,
        )
axes[0].set_ylabel("Latitude", labelpad=14, color=navy)
fig.subplots_adjust(left=0.095, right=0.97, top=0.77, bottom=0.245, wspace=0.2)
fig.text(
    0.075,
    0.14,
    f"The value stays {d['value']:.5f} m/s. The correction changes its recorded location and latitude bounds.",
    fontsize=12,
    fontweight="bold",
    color=navy,
)
fig.text(
    0.075,
    0.085,
    "Actual example: ACCESS-ESM1-6 piControl · siu · January 0101 · cell j=34, i=309 (zero-based).",
    fontsize=9.5,
    color="#526575",
)
fig.text(
    0.075,
    0.055,
    "Expected geometry comes from the MOM supergrid and native CICE coordinates. Diagram axes are in degrees; no regridding is applied.",
    fontsize=9,
    color="#526575",
)
for suffix in ["png", "svg"]:
    fig.savefig(
        a.output_dir / f"seaice-corner-explanation.{suffix}",
        dpi=190,
        facecolor=fig.get_facecolor(),
    )
print(a.output_dir / "seaice-corner-explanation.png")
