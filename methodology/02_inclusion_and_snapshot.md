# 02 — Inclusion and Snapshot (Stage 2)

## Overview

Stage 2 applies the pre-registered inclusion predicate and snapshot rule to the 254,404-market raw dataset, producing the analysis dataset used in all downstream stages.

Script: `code/stage2_pipeline.py`. Output: `analysis_dataset.parquet` (24,511 markets). Schema documented in `results/analysis_dataset_schema.md`.

---

## Inclusion predicate

Specified in `PREREGISTRATION.md §2`. A market is included if and only if:

1. `closed` is `True`.
2. `umaResolutionStatus` is `"resolved"` or `null`.
3. Exactly two outcomes (binary markets only; excludes old FPMM-era multi-outcome markets).
4. `is_50_50_outcome` is `False` (or absent, as on pre-CLOB markets).
5. `volumeNum` ≥ 1,000 USD lifetime.
6. Unique `conditionId` — one record per market.
7. `closedTime` falls in [2026-02-09, 2026-05-10].
8. A qualifying price snapshot can be computed at T-7d (see below).

---

## Snapshot rule

**Target timestamp:** `T_7d = closedTime_unix − 7 × 86400`

**Tick selection:** From the prices-history response for the favored token, select the most recent tick at or before T_7d. If no such tick exists, exclude the market (reason: `no_qualifying_tick`).

**24-hour cutoff:** If the selected tick is more than 86,400 seconds before T_7d, exclude the market (reason: `tick_gap_too_large`). A gap of exactly 86,400 seconds is retained.

**Favored token:** For YES/NO markets, the YES-side token. For team-vs-team markets, whichever token's price at T_7d is ≥ 0.50. If both tokens are at exactly 0.50, exclude (reason: `50_50_at_snapshot`).

**Resolution:** The winner is determined from CLOB `winner` bits where available, with `outcomePrices` from Gamma as a fallback for the 3 markets where CLOB winner lagged.

---

## Exclusion funnel

Starting from 254,404 raw markets:

| Reason | Count |
|---|---|
| UMA invalid (not resolved/null) | 10 |
| Outside pre-reg window | 49,160 |
| `is_50_50_outcome` = True | 1,180 |
| No qualifying tick (no tick ≤ T_7d, or retention gap) | 171,851 |
| Tick gap > 24h | 5,647 |
| 50/50 at snapshot | 1,269 |
| Both tokens above 0.50 | 506 |
| Both tokens below 0.50 | 270 |
| **Survivors → analysis dataset** | **24,511** |

The dominant exclusion (171,851 = 70%) is `no_qualifying_tick`, reflecting two populations:
- Short-duration markets that opened and closed within days, so T_7d precedes their entire price history.
- February–early April markets with no prices-history due to the ~30-day CLOB retention limit.

---

## Analysis dataset summary

- **N = 24,511** total markets
- **6,189** with snapshot_price in [0.90, 1.00] — the full calibration range
- **1,444** with snapshot_price in [0.90, 0.95) — primary test pool (buckets 0–4)
- All five primary buckets meet the N ≥ 100 floor
- Snapshot gap: min = 0h, median = 6.98h, p90 = 11.59h, max = 23.99h
- `closedTime` range: 2026-02-09 to 2026-05-10 exactly as pre-registered
- No duplicate `conditionId` values

Resolution sources: 24,508 from `clob_winner`, 3 from `gamma_prices`.

---

## Schema

See `results/analysis_dataset_schema.md` for column descriptions.
