# Polymarket Heavy-Favorite Mispricing

Pre-registered empirical study of whether heavy favorites on Polymarket (90–95¢ in the final 7 days) are systematically underpriced.

**Bottom line:** The mispricing is statistically real (p = 0.006) but not economically viable under taker fees. Gross edge is 1.70¢; after a 2% taker fee and 1¢ slippage it becomes −1.19¢. A maker-side limit-order strategy recovers some ground (0.99¢ EV/attempt at print+1¢) but remains below the 1¢ tradeability threshold and is sensitive to whether the observed 97.8% win rate reflects durable mispricing or sampling variance.

---

## Structure

```
PREREGISTRATION.md              The frozen analysis contract, dated 2026-05-10
README.md                       This file

methodology/
  01_data_collection.md         Stages 1–1.8: how 254,404 markets were collected
  02_inclusion_and_snapshot.md  Stage 2: inclusion predicate and snapshot logic
  03_primary_analysis.md        Stage 3: pre-registered primary result
  04_exploratory_followup.md    Stage 4: 8 exploratory cuts (labeled)
  05_spread_adjusted_backtest.md Rung 1: real ask prices from orderbook archive
  06_maker_side_replay.md       Path 2: limit-order fill simulation

results/
  primary_result.json           Stage 3 numbers
  bucket_results.csv            Per-bucket calibration data (all 10 buckets)
  calibration_plot.png/.svg     Registered visualization
  volume_tier_pooled.csv        Stage 4 volume-tier edge breakdown
  window_sweep.png/.svg         Stage 4 gross edge vs snapshot window
  category_net_edge.png/.svg    Stage 4 net edge by market category
  spread_backtest_results.json  Rung 1 numbers
  spread_distribution.png/.svg  Rung 1 bid-ask spread distribution
  edge_comparison.png/.svg      Rung 1 print vs ask edge comparison
  replay_summary.json           Path 2 numbers
  fill_rate_by_limit.png/.svg   Path 2 fill rate by limit price
  net_edge_by_limit.png/.svg    Path 2 EV per attempt by limit price
  case_study_win_loss.png/.svg  Path 2 win/loss case time-series
  pnl_distribution.png/.svg     Path 2 P&L distribution across all 202 attempts
  ev_sensitivity.png/.svg       Path 2 EV sensitivity to true win rate

code/
  stage2_pipeline.py            Inclusion filter + snapshot extraction
  stage3_analysis.py            Primary binomial test + calibration plot
  stage4_exploratory.py         8 exploratory cuts
  rung1_spread_backtest.py      Orderbook archive spread backtest
  path2_replay.py               Event-driven limit-order replay
  resolve.py                    Resolution verification utility
```

---

## What is not here

- The raw 254,404-market dataset (`raw/markets.jsonl`, ~2.3 GB). Regenerate with `stage1_7_collect.py` from the [polymarket-pipeline](https://github.com/[...]) repo, which paginates the Gamma and CLOB APIs.
- The pmxt v2 orderbook cache (~400 MB/hour, ~268 GB total for a full pass). Regenerate by running `rung1_spread_backtest.py` or `path2_replay.py` — both download, process, and delete each file in sequence.
- Stage 1.x diagnostic outputs (coverage maps, probe logs). Internal validation work, not part of the analysis.

---

## Reproducing the analysis

Requirements: Python 3.10+, `polars`, `scipy`, `numpy`, `matplotlib`, `requests`.

```bash
# From polymarket-pipeline/:
python stage2_pipeline.py      # needs raw/markets.jsonl
python stage3_analysis.py      # needs stage2/analysis_dataset.parquet
python stage4_exploratory.py   # needs stage2/analysis_dataset.parquet
python rung1_spread_backtest.py # downloads pmxt archive, needs stage2/
python path2_replay.py          # downloads pmxt archive, needs stage2/ + rung1 outputs
```

Each script is self-contained with inline comments on dependencies and API quirks.

---

## Pre-registration

`PREREGISTRATION.md` was frozen before any analysis ran. It specifies the sample definition, snapshot rule, statistical test, significance thresholds, and visualization — all determined before any data was observed. The git commit hash of that file is the commitment anchor; verify with:

```bash
git log --follow -p PREREGISTRATION.md
```
