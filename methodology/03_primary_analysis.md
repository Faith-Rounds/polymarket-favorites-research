# 03 — Primary Analysis (Stage 3)

> This is the pre-registered primary result. The analysis plan is frozen in `PREREGISTRATION.md`.

## Setup

**Pool:** 1,444 markets with snapshot_price in [0.90, 0.95) (buckets 0–4, inclusive).

**Test:** One-sided pooled binomial test. Under H₀, the number of favorites resolving correctly (K) is distributed Binomial(N, p̄), where p̄ is the volume-weighted mean snapshot price. The alternative is that the true win probability exceeds p̄.

**Significance threshold:** p-value < 0.01 (specified in pre-registration).

**Economic threshold:** `gross_edge − fee_haircut − slippage ≥ 0.02`, where:
- `gross_edge = obs_win_rate − p̄`
- `fee_haircut = 0.02 × obs_win_rate` (2% Polymarket taker fee on profit)
- `slippage = 0.01` (1¢ fixed per trade)

Both conditions must hold for a positive result.

---

## Results

| Quantity | Value |
|---|---|
| N (primary pool) | 1,444 |
| K (favorites won) | 1,363 |
| p̄ (vol-weighted mean snapshot price) | 0.92691 |
| Observed win rate | 0.94391 |
| Gross edge | 1.70¢ |
| Fee haircut (2% taker) | 1.89¢ |
| Slippage | 1.00¢ |
| Implied edge after fees | **−1.19¢** |
| p-value (one-sided greater) | **0.00603** |
| Statistically significant (p < 0.01)? | **Yes** |
| Economically significant (edge ≥ 2¢)? | **No** |

**Verdict: STATISTICALLY SIGNIFICANT — NOT ECONOMICALLY VIABLE**

The null hypothesis (favorites are correctly priced) is rejected at α = 0.01. The observed win rate of 94.4% exceeds the volume-weighted implied rate of 92.7% by 1.70¢. However, after the 2% taker fee and 1¢ slippage assumption, the implied edge is −1.19¢ — the fee structure consumes the entire gross edge and then some.

---

## Per-bucket calibration

All 10 buckets (90–100¢) meet the N ≥ 100 floor.

| Bucket | Interval | N | Obs. rate | 95% Wilson CI |
|---|---|---|---|---|
| 0 | [0.90, 0.91) | 213 | 92.0% | [87.6%, 94.9%] |
| 1 | [0.91, 0.92) | 244 | 92.2% | [88.2%, 94.9%] |
| 2 | [0.92, 0.93) | 259 | 95.0% | [91.6%, 97.0%] |
| 3 | [0.93, 0.94) | 387 | 93.5% | [90.6%, 95.6%] |
| 4 | [0.94, 0.95) | 341 | 97.9% | [95.8%, 99.0%] |
| 5 | [0.95, 0.96) | 334 | 98.2% | [96.1%, 99.2%] |
| 6 | [0.96, 0.97) | 412 | 98.3% | [96.5%, 99.2%] |
| 7 | [0.97, 0.98) | 556 | 99.6% | [98.7%, 99.9%] |
| 8 | [0.98, 0.99) | 937 | 99.6% | [98.9%, 99.8%] |
| 9 | [0.99, 1.00] | 2506 | 99.9% | [99.6%, 99.9%] |

The calibration plot (`results/calibration_plot.png`) shows observed rates vs the diagonal (perfect calibration) with Wilson 95% CIs per bucket. The pattern is consistent with systematic underpricing across the 90–97¢ range.

---

## Notes on the fee assumption

The pre-registration specifies a fixed 1¢ slippage and a 2% taker fee. Polymarket's actual fee structure is category-dependent: sports 3%, crypto 7%, politics 4%, geopolitics 0%, finance/tech/culture/economics 4–5%. Using a uniform 2% taker fee is conservative for high-fee categories and generous for sports/geopolitics. See Stage 4 (methodology/04) and Rung 1 (methodology/05) for category-aware fee treatment.

The 1¢ slippage assumption is also challenged by Rung 1: the median bid-ask spread in the orderbook archive is 4¢ wide, with ask premiums averaging 2.5¢ above the print price. The pre-registered slippage assumption understates real execution cost.
