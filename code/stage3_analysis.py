#!/usr/bin/env python3
"""Stage 3 — Primary Analysis. Runs exactly once on frozen stage2/analysis_dataset.parquet."""

import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import polars as pl
from scipy.stats import binomtest
from statsmodels.stats.proportion import proportion_confint

PIPELINE_DIR = Path(__file__).parent
STAGE2_DIR = PIPELINE_DIR / "stage2"
STAGE3_DIR = PIPELINE_DIR / "stage3"
STAGE3_DIR.mkdir(exist_ok=True)

# ── Pre-reg constants ──────────────────────────────────────────────────────────
PRIMARY_BUCKETS = {0, 1, 2, 3, 4}   # 90–95¢ range (§5)
N_FLOOR = 100                         # §6 minimum N per bucket
ALPHA = 0.05                          # §5 significance level
# Fee model from §7: maker ~0% + taker ~2%, withdrawal ~1%
TAKER_FEE_RATE = 0.02
WITHDRAWAL_FEE = 0.01
ECONOMIC_EDGE_THRESHOLD = 0.0         # §7: implied_edge > 0 required

# ── Load dataset ──────────────────────────────────────────────────────────────
print("Loading stage2/analysis_dataset.parquet ...")
df = pl.read_parquet(STAGE2_DIR / "analysis_dataset.parquet")
print(f"  Loaded {len(df):,} rows.")

# Sanity: bucket_index column exists, no nulls in primary range
assert "bucket_index" in df.columns, "Missing bucket_index column"
assert "favored_won" in df.columns, "Missing favored_won column"
assert "snapshot_price" in df.columns, "Missing snapshot_price column"
assert "volume_num" in df.columns, "Missing volume_num column"

# ── Per-bucket statistics (all 10 buckets) ────────────────────────────────────
all_bucket_rows = df.filter(pl.col("bucket_index").is_not_null() & pl.col("bucket_index").is_between(0, 9))

bucket_stats = []
for b in range(10):
    bdf = all_bucket_rows.filter(pl.col("bucket_index") == b)
    n_b = len(bdf)
    k_b = bdf["favored_won"].sum()
    obs_rate = k_b / n_b if n_b > 0 else float("nan")
    midpoint = 0.905 + b * 0.01
    lower_b, upper_b = proportion_confint(k_b, n_b, alpha=ALPHA, method="wilson") if n_b > 0 else (float("nan"), float("nan"))
    bucket_stats.append({
        "bucket_index": b,
        "interval_low": round(0.90 + b * 0.01, 2),
        "interval_high": round(0.91 + b * 0.01, 2),
        "midpoint": round(midpoint, 3),
        "n": n_b,
        "k_favored_won": int(k_b),
        "observed_rate": round(obs_rate, 6),
        "wilson_ci_lower_95": round(lower_b, 6),
        "wilson_ci_upper_95": round(upper_b, 6),
        "meets_n_floor": n_b >= N_FLOOR,
    })

# ── Primary pooled test (§5) ──────────────────────────────────────────────────
primary_df = all_bucket_rows.filter(pl.col("bucket_index").is_in(list(PRIMARY_BUCKETS)))
N = len(primary_df)
K = int(primary_df["favored_won"].sum())

# Volume-weighted mean price as null hypothesis (§5)
vw_numerator = (primary_df["snapshot_price"] * primary_df["volume_num"]).sum()
vw_denominator = primary_df["volume_num"].sum()
p_bar = float(vw_numerator / vw_denominator)

print(f"\n=== Primary pooled test ===")
print(f"  N = {N:,}   K = {K:,}   p_bar (vol-weighted) = {p_bar:.6f}")

result = binomtest(K, N, p_bar, alternative="greater")
p_value = result.pvalue
print(f"  p-value (one-sided greater) = {p_value:.6g}")

# ── N≥100 floor check (§6) ────────────────────────────────────────────────────
buckets_below_floor = [b for b in bucket_stats if b["bucket_index"] in PRIMARY_BUCKETS and not b["meets_n_floor"]]
n_floor_met = len(buckets_below_floor) == 0
print(f"\n=== N≥100 floor (§6) ===")
if n_floor_met:
    print(f"  All primary buckets meet N≥100 floor.")
else:
    print(f"  Buckets below floor: {[b['bucket_index'] for b in buckets_below_floor]}")

# ── Economic significance (§7) ────────────────────────────────────────────────
obs_win_rate_pooled = K / N
pooled_yes_rate = float(primary_df["snapshot_price"].mean())
gross_edge = obs_win_rate_pooled - p_bar
taker_fee_cost = TAKER_FEE_RATE * pooled_yes_rate
implied_edge = gross_edge - taker_fee_cost - WITHDRAWAL_FEE
economically_significant = implied_edge > ECONOMIC_EDGE_THRESHOLD

print(f"\n=== Economic significance (§7) ===")
print(f"  obs_win_rate_pooled = {obs_win_rate_pooled:.6f}")
print(f"  gross_edge = {gross_edge:.6f}")
print(f"  taker_fee_cost = {taker_fee_cost:.6f}  (2% × pooled_yes_rate {pooled_yes_rate:.4f})")
print(f"  withdrawal_fee = {WITHDRAWAL_FEE}")
print(f"  implied_edge = {implied_edge:.6f}")
print(f"  economically_significant = {economically_significant}")

# ── Verdict (§8 logic) ────────────────────────────────────────────────────────
statistically_significant = (p_value < ALPHA) and n_floor_met

if not n_floor_met:
    verdict = "INCONCLUSIVE"
    verdict_reason = "One or more primary buckets failed the N≥100 floor."
elif statistically_significant and economically_significant:
    verdict = "POSITIVE"
    verdict_reason = "Pooled binomial test is significant (p<0.05) and implied edge survives fees."
elif statistically_significant and not economically_significant:
    verdict = "STATISTICALLY SIGNIFICANT NOT ECONOMICALLY VIABLE"
    verdict_reason = "Pooled test is significant but implied edge is wiped out by fees."
elif not statistically_significant and obs_win_rate_pooled > p_bar:
    verdict = "DIRECTIONAL BUT NOT STATISTICALLY SIGNIFICANT"
    verdict_reason = f"Observed win rate ({obs_win_rate_pooled:.4f}) > p_bar ({p_bar:.4f}) but p={p_value:.4f} ≥ 0.05."
else:
    verdict = "NULL"
    verdict_reason = "No evidence of underpricing: observed win rate ≤ p_bar or p≥0.05 with no directional signal."

print(f"\n=== VERDICT: {verdict} ===")
print(f"  {verdict_reason}")

# ── Calibration plot (§8) ─────────────────────────────────────────────────────
midpoints = [b["midpoint"] for b in bucket_stats]
obs_rates = [b["observed_rate"] for b in bucket_stats]
ci_lowers = [b["wilson_ci_lower_95"] for b in bucket_stats]
ci_uppers = [b["wilson_ci_upper_95"] for b in bucket_stats]
ns = [b["n"] for b in bucket_stats]

err_lo = [obs - lo for obs, lo in zip(obs_rates, ci_lowers)]
err_hi = [hi - obs for obs, hi in zip(obs_rates, ci_uppers)]

fig, ax = plt.subplots(figsize=(8, 6))

# y=x reference line
ref_x = np.linspace(0.895, 1.005, 200)
ax.plot(ref_x, ref_x, "k--", linewidth=1.0, label="Perfect calibration (y=x)", zorder=1)

# Primary buckets (0–4) vs secondary (5–9) — same color, mark primary
primary_mask = [b["bucket_index"] in PRIMARY_BUCKETS for b in bucket_stats]
colors = ["steelblue" if pm else "gray" for pm in primary_mask]

for i, b in enumerate(bucket_stats):
    ax.errorbar(
        midpoints[i], obs_rates[i],
        yerr=[[err_lo[i]], [err_hi[i]]],
        fmt="o",
        color=colors[i],
        markersize=6,
        capsize=4,
        linewidth=1.2,
        zorder=3,
    )
    ax.annotate(
        f"N={ns[i]}",
        xy=(midpoints[i], ci_lowers[i] - 0.003),
        ha="center", va="top",
        fontsize=6.5,
        color=colors[i],
    )

# Legend proxies
from matplotlib.lines import Line2D
legend_elements = [
    Line2D([0], [0], marker="o", color="w", markerfacecolor="steelblue", markersize=7, label="Primary test range (90–95¢)"),
    Line2D([0], [0], marker="o", color="w", markerfacecolor="gray", markersize=7, label="Secondary range (95–100¢)"),
    Line2D([0], [0], color="k", linestyle="--", linewidth=1.0, label="Perfect calibration (y=x)"),
]
ax.legend(handles=legend_elements, fontsize=8, loc="lower right")

ax.set_xlim(0.895, 1.005)
ax.set_ylim(0.85, 1.01)
ax.set_xlabel("Snapshot price (implied probability)", fontsize=11)
ax.set_ylabel("Observed win rate", fontsize=11)
ax.set_title("Polymarket Calibration — Heavy Favorites (≥90¢)\n7-day pre-close snapshot, Feb–May 2026", fontsize=11)
ax.xaxis.set_major_formatter(mticker.FormatStrFormatter("%.2f"))
ax.yaxis.set_major_formatter(mticker.FormatStrFormatter("%.2f"))
ax.tick_params(labelsize=9)
ax.grid(True, alpha=0.3, linewidth=0.5)

fig.tight_layout()
fig.savefig(STAGE3_DIR / "calibration_plot.png", dpi=150, bbox_inches="tight")
fig.savefig(STAGE3_DIR / "calibration_plot.svg", bbox_inches="tight")
plt.close(fig)
print(f"\nCalibration plot saved to stage3/calibration_plot.{{png,svg}}")

# ── Write primary_result.json ─────────────────────────────────────────────────
primary_result = {
    "verdict": verdict,
    "verdict_reason": verdict_reason,
    "n_primary_pooled": N,
    "k_primary_pooled": K,
    "p_bar_volume_weighted": round(p_bar, 8),
    "obs_win_rate_pooled": round(obs_win_rate_pooled, 8),
    "gross_edge": round(gross_edge, 8),
    "implied_edge_after_fees": round(implied_edge, 8),
    "p_value_one_sided_greater": round(p_value, 10),
    "alpha": ALPHA,
    "statistically_significant": statistically_significant,
    "economically_significant": economically_significant,
    "n_floor_met": n_floor_met,
    "taker_fee_rate": TAKER_FEE_RATE,
    "withdrawal_fee": WITHDRAWAL_FEE,
    "pooled_yes_rate_unweighted": round(pooled_yes_rate, 8),
    "analysis_dataset_n_total": len(df),
    "buckets_below_n_floor": [b["bucket_index"] for b in bucket_stats if b["bucket_index"] in PRIMARY_BUCKETS and not b["meets_n_floor"]],
}
(STAGE3_DIR / "primary_result.json").write_text(json.dumps(primary_result, indent=2))
print("Written: stage3/primary_result.json")

# ── Write bucket_results.csv ──────────────────────────────────────────────────
import csv
csv_path = STAGE3_DIR / "bucket_results.csv"
fieldnames = list(bucket_stats[0].keys())
with open(csv_path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(bucket_stats)
print("Written: stage3/bucket_results.csv")

# ── Write stage3_log.md ───────────────────────────────────────────────────────
log_lines = [
    "# Stage 3 Log",
    "",
    f"**Verdict: {verdict}**",
    "",
    "## Inputs",
    f"- `stage2/analysis_dataset.parquet`: {len(df):,} rows",
    f"- Primary buckets: 0–4 (90–95¢), N={N:,}",
    "",
    "## Primary Pooled Binomial Test (§5)",
    f"- N = {N:,}",
    f"- K (favored won) = {K:,}",
    f"- p_bar (volume-weighted snapshot price) = {p_bar:.8f}",
    f"- Observed win rate = {obs_win_rate_pooled:.8f}",
    f"- One-sided p-value (greater) = {p_value:.6g}",
    f"- α = {ALPHA}",
    f"- Statistically significant: {statistically_significant}",
    "",
    "## N≥100 Floor (§6)",
    f"- Floor met for all primary buckets: {n_floor_met}",
    f"- Buckets below floor: {[b['bucket_index'] for b in bucket_stats if b['bucket_index'] in PRIMARY_BUCKETS and not b['meets_n_floor']]}",
    "",
    "## Economic Significance (§7)",
    f"- Gross edge = obs_win_rate − p_bar = {gross_edge:.8f}",
    f"- Taker fee cost = 2% × pooled_yes_rate ({pooled_yes_rate:.6f}) = {taker_fee_cost:.8f}",
    f"- Withdrawal fee = {WITHDRAWAL_FEE}",
    f"- Implied edge = {implied_edge:.8f}",
    f"- Economically significant (implied_edge > 0): {economically_significant}",
    "",
    "## Per-Bucket Results",
    "",
    "| Bucket | Interval | N | K | Obs Rate | Wilson 95% CI Lower | Wilson 95% CI Upper | N≥100 |",
    "|--------|----------|---|---|----------|---------------------|---------------------|-------|",
]
for b in bucket_stats:
    marker = " ← PRIMARY" if b["bucket_index"] in PRIMARY_BUCKETS else ""
    log_lines.append(
        f"| {b['bucket_index']} | [{b['interval_low']:.2f}, {b['interval_high']:.2f}) | "
        f"{b['n']:,} | {b['k_favored_won']:,} | {b['observed_rate']:.4f} | "
        f"{b['wilson_ci_lower_95']:.4f} | {b['wilson_ci_upper_95']:.4f} | "
        f"{'Yes' if b['meets_n_floor'] else 'No'}{marker} |"
    )
log_lines += [
    "",
    f"## Verdict",
    f"**{verdict}**",
    "",
    f"{verdict_reason}",
    "",
    "## Outputs",
    "- `stage3/primary_result.json`",
    "- `stage3/bucket_results.csv`",
    "- `stage3/calibration_plot.png`",
    "- `stage3/calibration_plot.svg`",
    "- `stage3/stage3_log.md`",
]
(STAGE3_DIR / "stage3_log.md").write_text("\n".join(log_lines))
print("Written: stage3/stage3_log.md")

# ── Final summary ─────────────────────────────────────────────────────────────
print(f"""
╔══════════════════════════════════════════════════════════════╗
║  STAGE 3 COMPLETE                                            ║
║  Verdict:      {verdict:<46s}║
║  N (pooled):   {N:<46,}║
║  p-value:      {p_value:<46.6g}║
║  Implied edge: {implied_edge:<46.6f}║
╚══════════════════════════════════════════════════════════════╝
""")
