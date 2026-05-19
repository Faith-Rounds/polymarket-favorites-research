# 05 — Spread-Adjusted Backtest (Rung 1)

> **EXPLORATORY — NOT PRE-REGISTERED.** This analysis uses the pmxt v2 orderbook archive, which was not specified in the pre-registration. It tests whether the print-price edge survives real bid-ask spreads.

## Motivation

The pre-registered primary analysis uses `snapshot_price` — the last traded price from the CLOB prices-history endpoint — as the entry price. This is the mid-price (or last trade), not the price you would actually pay to buy. Real execution requires crossing the bid-ask spread. Rung 1 measures how much of the gross edge survives after accounting for the actual ask price at T-7d.

---

## Data source

**pmxt v2 orderbook archive** (`r2v2.pmxt.dev`): Hourly Parquet files of Polymarket CLOB orderbook events. Each file covers one UTC hour. File format: `polymarket_orderbook_YYYY-MM-DDTHH.parquet`. Files range from ~100–500 MB each. Archive starts 2026-04-13T19 UTC.

For each candidate market, the script downloads the hourly file containing T-7d, extracts `price_change` events for the favored token, and reads `best_ask` at the moment closest to T-7d.

Files are downloaded, processed, and deleted sequentially to avoid accumulating disk usage.

---

## Candidate set

- Snapshot price in [0.92, 0.98): 772 markets in analysis dataset
- T-7d ≥ 2026-04-13T19 UTC (archive start): 202 markets
- Orderbook data found: 201 markets (1 market had no matching events in the archive)

**Final backtest N = 201**

The 570 markets with T-7d before the archive start are outside coverage. This is a known limitation — the archive only covers the final ~4 weeks of the pre-reg window.

---

## Results

| Metric | Value |
|---|---|
| Mean ask premium over print | **2.50¢** (median) |
| Mean bid-ask spread | 8.04¢ |
| Bid-ask spread median | 4.00¢ |
| Gross edge (print price) | 3.41¢ |
| Gross edge (best ask) | 0.83¢ |
| Average fee (category-weighted) | 3.80% |
| Net edge after fees | **0.75¢** |
| Win rate | 98.5% |
| Win rate 95% CI | [95.7%, 99.5%] |

**Verdict: EDGE MARGINAL**

The 2.5¢ median ask premium consumes most of the 3.41¢ gross edge. After fees, net edge is 0.75¢ — directionally positive but below a 1¢ threshold for meaningful tradeability.

The spread is wide relative to the edge. Depth within 1¢ of mid ranges from $0.25 to $20,000+, with a median of $261 — adequate for small positions but thin relative to the information implied by the gross edge.

---

## Liquidity depth

| Depth stat | USD |
|---|---|
| Min (within 1¢ of ask) | $0.25 |
| p25 | $104 |
| Median | $261 |
| p75 | $461 |
| Max | $20,107 |

Typical depth of ~$260 within 1¢ of the ask means positions larger than a few hundred dollars would need to walk up the book, further widening effective execution cost.

---

## Charts

`results/spread_distribution.png` — Distribution of ask premiums (ask minus print price) across 201 markets.

`results/edge_comparison.png` — Side-by-side: gross edge at print vs at ask, with net edge after fees.
