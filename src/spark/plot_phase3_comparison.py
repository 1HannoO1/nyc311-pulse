"""
NYC 311 Pulse (2025) — Phase 3: Performance Comparison & Scalability Charts.

Reads `src/spark/results/benchmark_results.csv` and generates:
  - `reports/phase3_performance_comparison.png`

Usage:
    python src/spark/plot_phase3_comparison.py
"""

from pathlib import Path
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns


REPO_ROOT = Path(__file__).resolve().parents[2]
BENCH_CSV = REPO_ROOT / "src" / "spark" / "results" / "benchmark_results.csv"
OUT_PNG = REPO_ROOT / "reports" / "phase3_performance_comparison.png"


def main() -> None:
    df = pd.read_csv(BENCH_CSV)
    sns.set_theme(style="whitegrid", font_scale=1.05)

    fig, axes = plt.subplots(1, 2, figsize=(15, 6), dpi=160)
    fig.suptitle(
        "NYC 311 Pulse (2025) — Phase 3: Distributed Processing & Performance Evaluation",
        fontsize=14,
        fontweight="bold",
        y=0.98,
    )

    # Panel A: Full 12-Month Dataset (3,655,759 rows) Execution Time Comparison
    ax1 = axes[0]
    df_12 = df[df["months"] == 12].copy()
    df_12["label"] = df_12["engine"] + " (" + df_12["format"] + ")"
    df_12 = df_12.sort_values("median_s", ascending=True)

    palette = [
        "#2b8cbe" if fmt == "Parquet" else "#e34a33"
        for fmt in df_12["format"]
    ]
    bars = ax1.barh(df_12["label"], df_12["median_s"], color=palette, edgecolor="black", linewidth=0.5)
    for bar, val in zip(bars, df_12["median_s"]):
        ax1.text(
            val + max(df_12["median_s"]) * 0.015,
            bar.get_y() + bar.get_height() / 2,
            f"{val:.2f}s",
            va="center",
            fontsize=9.5,
            fontweight="bold",
        )
    ax1.set_title("Full Year 2025 (3.66M Rows): Execution Time", fontweight="bold")
    ax1.set_xlabel("Median Execution Time (seconds, lower is faster)")
    ax1.set_xlim(0, max(df_12["median_s"]) * 1.18)

    # Panel B: Scalability Across Input Sizes (1, 3, 6, 12 Months) on Equivalent CSV Workload + Parquet DF
    ax2 = axes[1]
    csv_subset = df[df["format"] == "CSV"].copy()
    pq_df_subset = df[(df["format"] == "Parquet") & (df["engine"].isin(["Pandas", "PySpark DataFrame"]))].copy()
    pq_df_subset["series"] = pq_df_subset["engine"] + " (Parquet)"
    csv_subset["series"] = csv_subset["engine"] + " (CSV)"
    plot_df = pd.concat([csv_subset, pq_df_subset], ignore_index=True)

    markers = {
        "Pandas (CSV)": "o",
        "Pandas (Parquet)": "o",
        "Hadoop MapReduce (CSV)": "s",
        "PySpark RDD (CSV)": "^",
        "PySpark DataFrame (CSV)": "D",
        "Spark SQL (CSV)": "v",
        "PySpark DataFrame (Parquet)": "D",
    }
    for series_name, grp in plot_df.groupby("series"):
        grp = grp.sort_values("rows")
        linestyle = "--" if "Parquet" in series_name else "-"
        ax2.plot(
            grp["rows"] / 1e6,
            grp["median_s"],
            marker=markers.get(series_name, "o"),
            linestyle=linestyle,
            linewidth=2,
            markersize=6,
            label=series_name,
        )

    ax2.set_title("Scalability Across Input Sizes (1, 3, 6, 12 Months)", fontweight="bold")
    ax2.set_xlabel("Input Size (Millions of Rows)")
    ax2.set_ylabel("Median Execution Time (seconds)")
    ax2.set_xticks([0.337, 0.974, 1.859, 3.656])
    ax2.set_xticklabels(["1M\n(0.34M)", "3M\n(0.97M)", "6M\n(1.86M)", "12M\n(3.66M)"])
    ax2.legend(fontsize=8.5, loc="upper left", frameon=True)

    plt.tight_layout(rect=[0, 0, 1, 0.94])
    OUT_PNG.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(OUT_PNG, dpi=160)
    print(f"Saved chart to {OUT_PNG}")


if __name__ == "__main__":
    main()
