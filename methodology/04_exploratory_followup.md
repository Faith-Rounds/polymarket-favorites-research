# 04 — Exploratory Follow-Up (Stage 4)

> **EXPLORATORY — NOT PRE-REGISTERED.** All results in this section are descriptive of the historical dataset. They were generated after the primary result was written down and may not be used to replace or supplement the primary finding. Each pattern is a candidate for future pre-registered analysis.

## Setup

Script: `code/stage4_exploratory.py`. Operates on `analysis_dataset.parquet` (24,511 markets). Eight independent cuts plus a combined intersection view.

---

## Cut 1 — Bucket Grid (0.5¢ widths)

Calibration recomputed at 0.5¢ bucket widths from 0.85 to 1.00. The LOWESS-smoothed curve shows the observed win rate consistently above the diagonal in the 90–97¢ range, with the gap narrowing above 97¢. The deviation is roughly 1–3¢ in absolute terms. Narrow buckets increase variance; individual 0.5¢ estimates are noisy.

---

## Cut 2 — Fee-Aware Net Edge

Per-bucket (1¢ wide, 0.85–1.00) net edge computed using the category mix of each bucket to estimate average taker fees. Net edge = gross edge − weighted avg fee − 1¢ slippage. Net edge is negative across most of the range under taker fees; if positive anywhere it is narrow and driven by low-fee categories dominating a specific bucket.

---

## Cut 3 — Volume Tier Slicing

Markets split into low/mid/high volume terciles by lifetime `volumeNum`. Tercile cutoffs: p33 = $4,570, p67 = $23,426.

Gross edge in the 90–95¢ pool by tier:

| Tier | N | Gross edge |
|---|---|---|
| Low (≤ $4,570) | 456 | **4.73¢** |
| Mid ($4,570–$23,426) | 422 | 3.90¢ |
| High (> $23,426) | 492 | −3.00¢ |

The mispricing is concentrated in low-volume markets. High-volume markets show slight overpricing of favorites on average — consistent with better price discovery in more liquid markets.

Full data: `results/volume_tier_pooled.csv`.

---

## Cut 4 — Category Slicing

Markets assigned to fee categories via Gamma `feeType`, CLOB tags, and question-text keyword matching. Net taker edge computed in the 94–98¢ range per category.

| Category | Fee | N | Gross edge | Net edge (taker) |
|---|---|---|---|---|
| tech | 4% | 70 | 3.97¢ | 2.81¢ |
| unknown | 4% | 13 | 3.91¢ | 2.76¢ |
| economics | 5% | 29 | 3.56¢ | 2.38¢ |
| finance | 4% | 261 | 3.04¢ | 1.89¢ |
| politics | 4% | 505 | 2.23¢ | 1.08¢ |
| culture | 5% | 118 | 2.16¢ | 0.97¢ |
| sports | 3% | 497 | 2.01¢ | 0.89¢ |
| geopolitics | 0% | 116 | 1.11¢ | 0.11¢ |

Chart: `results/category_net_edge.png`. The fee-tier inversion is notable: geopolitics has zero maker/taker fees but shows the smallest gross edge. Tech and economics show the largest gross edge despite moderate fees, but their small N (70, 29) makes these estimates wide.

---

## Cut 5 — Snapshot Window Sweep (T-1d to T-30d)

For each of 8 windows (T-1d through T-30d), the snapshot price was recomputed and gross edge measured. Results in the 90–95¢ and 95–99¢ zones:

| Window | N (90–95¢) | Gross edge 90–95¢ | Gross edge 95–99¢ |
|---|---|---|---|
| T-1d | ~21,363 | 0.33¢ | 1.13¢ |
| T-3d | ~21,935 | 1.80¢ | 1.39¢ |
| T-5d | ~22,227 | 1.51¢ | 1.41¢ |
| **T-7d** | **24,511** | **1.70¢** | **1.64¢** |
| T-10d | ~18,603 | 3.46¢ | 1.23¢ |
| T-14d | ~10,665 | 3.28¢ | 1.83¢ |
| T-21d | ~8,929 | 4.13¢ | 1.60¢ |
| T-30d | ~3,515 | 4.09¢ | 2.31¢ |

Gross edge in the 90–95¢ zone is larger at longer windows. This is consistent with the structural forces in the thesis (capital opportunity cost, favorite-longshot bias) being strongest when uncertainty is highest. Note that samples across windows are correlated — the same markets appear at multiple windows with different prices. This is not a set of independent tests.

Chart: `results/window_sweep.png`.

---

## Cut 6 — Attention Proxy (Tick Density)

Tick density = ticks between snapshot and close divided by elapsed hours. Markets split into terciles (cutoffs: 0.069 / 0.079 ticks/hour). Gross edge in the 94–98¢ zone by tier:

| Tier | N | Gross edge |
|---|---|---|
| Low density | 585 | 1.77¢ |
| Mid density | 507 | 2.53¢ |
| High density | 632 | 2.12¢ |

No strong monotonic relationship. Tick density is a weak proxy for liquidity and attention; the signal here is noise-dominated.

---

## Cut 7 — Maker-Side Simulation (Pre-Path-2)

Theoretical maker-side edge estimated from category data. Maker fees are zero on Polymarket; maker rebate estimated at 25% of matched taker fee (upper bound). Two fill-rate scenarios: optimistic (100%) and pessimistic (70%).

| Category | N | Gross edge | Maker optimistic | Maker pessimistic |
|---|---|---|---|---|
| tech | 70 | 3.97¢ | 4.01¢ | 2.82¢ |
| finance | 261 | 3.04¢ | 3.08¢ | 2.16¢ |
| politics | 505 | 2.23¢ | 2.27¢ | 1.60¢ |
| sports | 497 | 2.01¢ | — | — |

This simulation cannot observe actual fill rates. Path 2 (methodology/06) addresses this using the orderbook archive.

---

## Cut 8 — Dispute History

Markets classified as clean (no disputed UMA status) or disputed. Clean = 24,373, Disputed = 138. Calibration by class shows disputed markets account for a disproportionate share of the gross edge — dispute risk appears to be priced in the wrong direction (overpriced rather than under). **Important caveat:** dispute status is only observable after the fact. This cut characterizes where historical mispricing came from, not a tradeable signal.

---

## Combined view — 6-filter intersection

> **⚠️ IN-SAMPLE COMBINATION.** These filters were selected after observing the data. This is hypothesis generation, not hypothesis testing.

Filters applied simultaneously:
1. Snapshot price in [0.94, 0.98)
2. Lifetime volume ≤ $23,426 (lowest two terciles)
3. Category in {sports, geopolitics}
4. Tick density in lower two terciles (≤ 0.079 ticks/hour)
5. Clean dispute history

Result: **N = 288**, gross edge = 2.62¢, net edge (taker, avg 2.5% fee) = 1.52¢.

This is a generated hypothesis. The only valid test of it is a pre-registered forward analysis on markets resolving after the date this filter was defined.
