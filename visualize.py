"""
visualize.py
────────────
Edge-to-Cloud Anomaly Detection Pipeline — MVD Phase 4
-------------------------------------------------------
Reads the PySpark CSV output and generates two publication-quality
PNG images for the presentation slides:

  1. heatmap_{scenario}.png    — Pearson correlation heatmap of nodes
  2. timeseries_{scenario}.png — Drift-score trajectory of all 4 nodes

Output filenames are automatically derived from the scenario column in
the results CSV so each scenario produces uniquely labelled assets.

Usage:
    python visualize.py
"""

import argparse
import glob
import os
import sys

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd
import seaborn as sns

# ── Paths ──────────────────────────────────────────────────────────────────
RESULTS_DIR = "./results/windowed_correlations"

# ── Scenario metadata ─────────────────────────────────────────────────────
SCENARIO_LABELS = {
    "1":  "Global Drift — All 4 nodes: μ += 5.0 at t = 60 s",
    "2":  "Local Drift — Node 1 up, Node 2 down at t = 60 s",
}

# ── Presentation colour palette ────────────────────────────────────────────
BG_DARK   = "#0d1117"
BG_PANEL  = "#161b22"
ACCENT    = "#58a6ff"
ANOMALY   = "#f85149"
GRID_COL  = "#21262d"
TEXT_COL  = "#e6edf3"
NODE_COLORS = ["#58a6ff", "#3fb950", "#ff9f1c", "#bc8cff"]

plt.rcParams.update({
    "figure.facecolor":  BG_DARK,
    "axes.facecolor":    BG_PANEL,
    "axes.edgecolor":    GRID_COL,
    "axes.labelcolor":   TEXT_COL,
    "xtick.color":       TEXT_COL,
    "ytick.color":       TEXT_COL,
    "text.color":        TEXT_COL,
    "grid.color":        GRID_COL,
    "grid.linewidth":    0.6,
    "font.family":       "DejaVu Sans",
    "font.size":         11,
})


# ═══════════════════════════════════════════════════════════════════════════
# DATA LOADING
# ═══════════════════════════════════════════════════════════════════════════

def load_results(results_dir: str) -> pd.DataFrame:
    """Find and load the Spark-generated CSV from the results directory.

    Args:
        results_dir: Path to the windowed_correlations output directory.

    Returns:
        Loaded DataFrame, sorted by window_start.
    """
    pattern = os.path.join(results_dir, "part-*.csv")
    files = glob.glob(pattern)
    if not files:
        sys.exit(
            f"[ERROR] No CSV found at {pattern}\n"
            "Run spark_correlation.py first to generate results."
        )
    df = pd.read_csv(files[0], parse_dates=["window_start", "window_end"])
    df = df.sort_values("window_start").reset_index(drop=True)
    print(f"Loaded {len(df)} windows from {files[0]}")
    return df


# ═══════════════════════════════════════════════════════════════════════════
# PLOT 1 — CORRELATION HEATMAP
# ═══════════════════════════════════════════════════════════════════════════

def plot_heatmap(df: pd.DataFrame, output_path: str, scenario_label: str) -> None:
    """Generate a Pearson correlation heatmap across all nodes.

    Correlation values are identical across windows (global aggregation),
    so we read them from the first row and reconstruct the symmetric matrix.

    Args:
        df:             Results DataFrame.
        output_path:    Path to save heatmap PNG.
        scenario_label: Human-readable scenario description for the title.
    """
    nodes = ["node_1", "node_2", "node_3", "node_4"]
    labels = ["Node 1", "Node 2", "Node 3", "Node 4"]

    # Build 4×4 symmetric correlation matrix
    row = df.iloc[0]
    corr_matrix = pd.DataFrame(np.eye(4), index=labels, columns=labels)
    pairs = [
        (0, 1, "corr_1_2"), (0, 2, "corr_1_3"), (0, 3, "corr_1_4"),
        (1, 2, "corr_2_3"), (1, 3, "corr_2_4"), (2, 3, "corr_3_4"),
    ]
    for i, j, col in pairs:
        v = row[col]
        corr_matrix.iloc[i, j] = v
        corr_matrix.iloc[j, i] = v

    fig, ax = plt.subplots(figsize=(7, 6))
    fig.patch.set_facecolor(BG_DARK)
    ax.set_facecolor(BG_PANEL)

    cmap = sns.diverging_palette(220, 20, as_cmap=True)
    sns.heatmap(
        corr_matrix,
        ax=ax,
        annot=True,
        fmt=".4f",
        cmap=cmap,
        vmin=0.99,
        vmax=1.0,
        linewidths=1,
        linecolor=BG_DARK,
        annot_kws={"size": 12, "weight": "bold", "color": TEXT_COL},
        cbar_kws={"shrink": 0.8, "label": "Pearson r"},
    )

    # Style the colourbar
    cbar = ax.collections[0].colorbar
    cbar.ax.yaxis.label.set_color(TEXT_COL)
    cbar.ax.tick_params(colors=TEXT_COL)
    cbar.outline.set_edgecolor(GRID_COL)

    # Scenario 1 tag — global drift, so all pairs should be ≈ 1.0
    anomaly_window = df[df["cross_sectional_stddev"] == df["cross_sectional_stddev"].max()].iloc[0]
    window_label = (
        f"{anomaly_window['window_start'].strftime('%H:%M:%S')} – "
        f"{anomaly_window['window_end'].strftime('%H:%M:%S')}"
    )
    ax.set_title(
        f"Pairwise Pearson Correlation — IoT Node Drift Scores\n"
        f"Anomaly Window: {window_label}  |  Scenario: {scenario_label}",
        fontsize=13,
        fontweight="bold",
        color=TEXT_COL,
        pad=16,
    )
    ax.tick_params(axis="both", which="both", length=0)
    plt.xticks(rotation=0)
    plt.yticks(rotation=0)
    plt.tight_layout()

    fig.savefig(output_path, dpi=180, bbox_inches="tight", facecolor=BG_DARK)
    plt.close(fig)
    print(f"✅ Heatmap saved → {output_path}")


# ═══════════════════════════════════════════════════════════════════════════
# PLOT 2 — DRIFT-SCORE TIME-SERIES
# ═══════════════════════════════════════════════════════════════════════════

def plot_timeseries(df: pd.DataFrame, output_path: str, scenario_label: str) -> None:
    """Plot the avg drift_score trajectory of all 4 nodes over time.

    Annotates the drift injection point and the ADWIN detection event.

    Args:
        df:             Results DataFrame.
        output_path:    Path to save timeseries PNG.
        scenario_label: Human-readable scenario description for the title.
    """
    nodes  = ["node_1", "node_2", "node_3", "node_4"]
    labels = ["Node 1", "Node 2", "Node 3", "Node 4"]

    # Use window midpoints as x-axis
    df = df.copy()
    df["window_mid"] = df["window_start"] + (df["window_end"] - df["window_start"]) / 2
    x = df["window_mid"]
    x_labels = [t.strftime("%H:%M:%S") for t in x]

    fig, (ax_main, ax_std) = plt.subplots(
        2, 1,
        figsize=(11, 7),
        gridspec_kw={"height_ratios": [3, 1], "hspace": 0.08},
        sharex=True,
    )
    fig.patch.set_facecolor(BG_DARK)
    for ax in (ax_main, ax_std):
        ax.set_facecolor(BG_PANEL)
        ax.grid(True, axis="y", linestyle="--", alpha=0.4)
        ax.spines[["top", "right", "left", "bottom"]].set_edgecolor(GRID_COL)

    # ── Main panel: per-node drift scores ──────────────────────────────────
    x_idx = np.arange(len(df))

    for i, (node, label, color) in enumerate(zip(nodes, labels, NODE_COLORS)):
        y = df[node].values
        ax_main.plot(
            x_idx, y,
            marker="o", markersize=9, linewidth=2.5,
            color=color, label=label, zorder=3,
        )
        # Soft glow / area fill
        ax_main.fill_between(x_idx, y, alpha=0.07, color=color)
        # Annotate final value
        ax_main.annotate(
            f"{y[-1]:.2f}",
            xy=(x_idx[-1], y[-1]),
            xytext=(8, 0), textcoords="offset points",
            fontsize=9, color=color, va="center",
        )

    # ── Drift injection annotation ─────────────────────────────────────────
    # The drift happened between window 1 and window 2 (at ~60 s into run)
    drift_x = 0.5   # between window 0 and window 1
    ax_main.axvline(drift_x, color=ANOMALY, linewidth=1.8, linestyle="--", alpha=0.8, zorder=2)
    ax_main.text(
        drift_x + 0.04, ax_main.get_ylim()[0] if ax_main.get_ylim()[0] > 19 else 20.5,
        "  ← Drift injected\n  (mu: 20 → 25)",
        color=ANOMALY, fontsize=9.5, va="bottom",
        bbox=dict(boxstyle="round,pad=0.3", facecolor=BG_PANEL,
                  edgecolor=ANOMALY, alpha=0.85),
    )

    # ── ADWIN detection band ───────────────────────────────────────────────
    ax_main.axvspan(0.5, 1.5, alpha=0.06, color=ANOMALY, label="ADWIN detection zone")

    ax_main.set_ylabel("Avg Drift Score", fontsize=11)
    ax_main.set_ylim(bottom=19.5)
    ax_main.legend(
        loc="upper left", framealpha=0.2, edgecolor=GRID_COL,
        facecolor=BG_PANEL, fontsize=10,
    )
    ax_main.set_title(
        f"IoT Edge Node Drift Score\n{scenario_label}",
        fontsize=13, fontweight="bold", color=TEXT_COL, pad=14,
    )

    # ── Sub-panel: cross-sectional stddev ──────────────────────────────────
    std_vals = df["cross_sectional_stddev"].fillna(0).values
    max_std = np.nanmax(std_vals) if len(std_vals) > 0 and not np.isnan(np.nanmax(std_vals)) else 0.1
    
    bar_colors = [ANOMALY if v == max_std and max_std > 0 else ACCENT for v in std_vals]
    bars = ax_std.bar(x_idx, std_vals, color=bar_colors, width=0.5, alpha=0.85, zorder=3)
    for bar, val in zip(bars, std_vals):
        ax_std.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + 0.002,
            f"{val:.4f}",
            ha="center", va="bottom", fontsize=9, color=TEXT_COL,
        )
    ax_std.set_ylabel("Cross-Sect.\nStddev", fontsize=9.5, labelpad=4)
    ax_std.set_ylim(0, max_std * 1.5 if max_std > 0 else 1.0)
    ax_std.set_xticks(x_idx)
    ax_std.set_xticklabels(x_labels, fontsize=10)
    ax_std.set_xlabel("Window Midpoint (UTC)", fontsize=11)

    plt.tight_layout()
    fig.savefig(output_path, dpi=180, bbox_inches="tight", facecolor=BG_DARK)
    plt.close(fig)
    print(f"✅ Time-series saved → {output_path}")


# ═══════════════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════════════

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out_dir", required=True, help="Directory to save visuals")
    parser.add_argument("--scenario", required=True, help="Scenario number")
    parser.add_argument("--detector", required=True, help="Detector name")
    parser.add_argument("--drift_type", required=True, help="Drift type")
    args = parser.parse_args()

    print("\n📊 Generating presentation visuals...\n")

    df = load_results(RESULTS_DIR)

    scenario_name = SCENARIO_LABELS.get(args.scenario, f"Scenario {args.scenario}")
    full_label = f"{scenario_name} | {args.detector.upper()} | {args.drift_type.capitalize()}"
    
    os.makedirs(args.out_dir, exist_ok=True)
    heatmap_out    = os.path.join(args.out_dir, "heatmap.png")
    timeseries_out = os.path.join(args.out_dir, "timeseries.png")

    print(f"Scenario : {args.scenario} — {full_label}")
    print(f"\nWindows loaded:")
    print(df[["window_start", "window_end", "node_1", "node_2",
              "node_3", "node_4", "cross_sectional_stddev"]].to_string(index=False))
    print()

    plot_heatmap(df, heatmap_out, full_label)
    plot_timeseries(df, timeseries_out, full_label)

    print(f"\n🎉 Done! Images ready for your slides:")
    print(f"   {heatmap_out}")
    print(f"   {timeseries_out}\n")


if __name__ == "__main__":
    main()
