# 06 — Maker-Side Replay (Path 2)

> **EXPLORATORY — NOT PRE-REGISTERED.** This analysis uses the pmxt v2 orderbook archive. It tests whether posting limit buy orders at T-7d can achieve better execution than taking the ask, and whether that recovers sufficient edge to cross the 1¢ EV threshold.

## Motivation

Rung 1 found that taking the ask at T-7d yields ~0.75¢ net edge — below the 1¢ threshold. A natural follow-up: if you post a resting limit buy instead of taking the ask, you avoid paying the spread and potentially earn a maker rebate. The question is whether such orders fill with sufficient frequency to generate positive EV.

---

## Method

For each of 202 candidate markets (snapshot price 92–98¢, lifetime volume ≤ $4,570, T-7d ≥ 2026-04-13T19 UTC):

1. At T-7d, simulate posting a resting limit buy at one of five price levels.
2. The order fills if `best_ask` drops to ≤ the limit price at any point during the 7-day window.
3. Fill price = limit price exactly (conservative; no price improvement assumed).
4. If the order fills, the position resolves with the market outcome.
5. If the order does not fill by market close, P&L = 0 (capital returned).

**Five strategies tested:**

| Strategy | Limit price |
|---|---|
| `print_price` | snapshot_price |
| `print_plus_0.5c` | snapshot_price + 0.005 |
| `print_plus_1c` | snapshot_price + 0.010 |
| `print_plus_2c` | snapshot_price + 0.020 |
| `best_ask` | best_ask at T-7d from Rung 1 (taker baseline) |

**Fee formula:** `fee_rate × (1 − P_limit)`, using category-specific rates (sports 3%, geopolitics 0%, crypto 7%, finance/politics/tech/culture/economics 4–5%).

**Data extraction:** For each market, the relevant hourly files from the pmxt archive are downloaded sequentially, filtered to `price_change` events for the favored token, and per-market event logs are saved to disk. 625 unique hourly files were needed across all 202 markets (7-day windows span 2026-04-14 to 2026-05-10).

---

## Results

| Strategy | N | Fill rate | Median TTF | Win rate (filled) | Net P&L / fill | EV / attempt |
|---|---|---|---|---|---|---|
| Print price | 202 | 45.0% | 34.9h | 96.7% | 1.42¢ | 0.64¢ |
| Print + 0.5¢ | 202 | 57.4% | 15.7h | 97.4% | 1.66¢ | 0.95¢ |
| **Print + 1¢** | **202** | **66.8%** | **3.0h** | **97.8%** | **1.48¢** | **0.99¢** |
| Print + 2¢ | 202 | 82.2% | 0.06h | 98.2% | 0.82¢ | 0.67¢ |
| Best ask (taker) | 201 | 100% | 0.009h | 98.5% | 0.67¢ | 0.67¢ |

**Verdict: MAKER EDGE MARGINAL**

Print+1¢ is the optimal strategy: EV/attempt = 0.99¢ (just below the 1¢ confirmed threshold). Fill rate of 66.8% with a median time-to-fill of 3 hours — most fills occur quickly, not near market close.

The print+2¢ strategy fills in a median of 3 minutes (the ask is already ≤ print+2¢ at T-7d in 82% of cases) but the higher entry cost erodes gross edge to the point where EV equals the taker baseline. The crossover between fill-rate gains and entry-cost losses is at approximately print+1¢.

---

## The central asymmetry

The strategy's profitability depends entirely on the win rate among filled orders being above the break-even level. For print+1¢:

- Mean net P&L per win: ~3.67¢
- Mean net P&L per loss: ~−94.95¢
- Break-even win rate: **96.3%**
- Market-implied win rate (mean entry cost 96.2¢): **96.2%**
- Observed win rate: **97.8%**

The margin is 1.5 percentage points. If the true win rate is 96.2% (what the market believes) rather than 97.8% (what was observed in 135 fills over 4 weeks), EV/attempt is approximately zero. `results/ev_sensitivity.png` shows this relationship.

The P&L distribution (`results/pnl_distribution.png`) is highly skewed: 132 wins averaging +3.7¢, 67 unfilled at zero, and 3 losses averaging −94.95¢. The three losses alone offset the wins from 78 markets.

---

## Critical limitations

1. **Queue position.** The simulation assumes first-in-queue — the limit order fills the instant the ask touches the limit price. Real fill rates would be lower if competing bids at the same price are served first.

2. **Market impact.** The simulated bid was not in the historical book. Its presence could shift prices (sellers may fill sooner against visible demand, or hold out if they see it as informed).

3. **Competition.** The 202-market sample represents markets where this strategy is presumably not yet crowded. Widespread adoption would reduce fill rates.

4. **Sample size.** 135 filled orders from a 4-week window is thin for estimating a win rate with ±1.5pp resolution. The confidence interval on the win rate is wide enough to include the break-even level.

---

## Charts

`results/fill_rate_by_limit.png` — Fill rate by strategy, with 25% (confirmed) and 15% (marginal) reference lines.

`results/net_edge_by_limit.png` — EV per attempt by strategy.

`results/case_study_win_loss.png` — Time series of best ask over the 7-day window for two real markets: a sports market that fills in 3 hours and resolves correctly (+3.9¢ gross), and a geopolitical market that fills in 8 minutes then resolves against the favored position (−94.1¢ gross).

`results/pnl_distribution.png` — P&L histogram for all 202 print+1¢ attempts: unfilled (zero), wins (+1–8¢), and losses (−94¢).

`results/ev_sensitivity.png` — EV per attempt as a function of assumed true win rate, with break-even (96.3%), market-implied (96.2%), and observed (97.8%) lines marked.
