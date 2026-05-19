# Pre-Registration: Polymarket Heavy-Favorite Mispricing

**Date:** 2026-05-10  

This document is frozen as of its date. The methodology below cannot be revised after analysis begins.

---

## 1. Thesis

On Polymarket, in the final 7 days before a market resolves, heavy favorites trading between roughly 90 and 95 cents resolve YES at a higher rate than their price implies — meaning the market is systematically too pessimistic about near-certain outcomes.

Three structural forces push in the same direction:

1. **Capital opportunity cost.** Locking up capital to earn 5–10¢ on a near-certain outcome is unattractive relative to alternatives, suppressing bids on heavy favorites.
2. **Favorite-longshot bias.** Longshots are overpriced (over-bet), which mechanically implies favorites are underpriced.
3. **Dispute and resolution risk over-discounting.** The small probability that a correct resolution gets disputed or delayed is priced in larger than the empirical rate warrants.

---

## 2. Sample Definition

### 2.1 Sampling Window

Markets whose `closedTime` (Gamma API) falls within:

```
2026-02-09 00:00:00 UTC  ≤  closedTime  ≤  2026-05-10 23:59:59 UTC
```

This is a fixed 90-day window frozen at the pre-registration date. The window does not move.

### 2.2 Inclusion Predicate

**Prose version:** A market is included if and only if all of the following hold:

1. `closed` is `True`.
2. `umaResolutionStatus` is either `"resolved"` or `null`.
3. The market has exactly two outcomes (binary markets only).
4. `is_50_50_outcome` is `False` (or the field is absent, as on old FPMM markets that predate the CLOB system).
5. `volumeNum` ≥ 1000 (USD, lifetime).
6. The market is the unique representative for its `conditionId` — one observation per `conditionId`.
7. A price snapshot at T-7d can be computed for the market (see §3).

**Pseudocode predicate:**

```python
from datetime import datetime, timezone

WINDOW_START = datetime(2026, 2, 9,  tzinfo=timezone.utc)
WINDOW_END   = datetime(2026, 5, 10, 23, 59, 59, tzinfo=timezone.utc)

def parse_closed_time(s):
    # Gamma format: "2026-05-10 17:36:26+00" (postgres, space not T)
    return datetime.fromisoformat(s.replace(" ", "T"))

def include_market(market, clob_market, seen_condition_ids):
    if not market["closed"]:
        return False

    if market.get("umaResolutionStatus") not in ("resolved", None):
        return False

    closed_dt = parse_closed_time(market["closedTime"])
    if not (WINDOW_START <= closed_dt <= WINDOW_END):
        return False

    outcomes = json.loads(market["outcomes"])
    if len(outcomes) != 2:
        return False

    # is_50_50_outcome lives on the CLOB market object
    if clob_market is not None and clob_market.get("is_50_50_outcome"):
        return False

    if float(market.get("volumeNum", 0)) < 1000:
        return False

    cid = market["conditionId"]
    if cid in seen_condition_ids:
        return False  # duplicate conditionId — keep first encountered
    seen_condition_ids.add(cid)

    return True  # also requires §3 snapshot to qualify; see §3.4
```

**Coverage note — team-vs-team markets:** Both pure YES/NO markets (outcomes `["Yes", "No"]`) and team-vs-team binaries (e.g., outcomes `["Lakers", "Celtics"]`) are included. The market is binary in either case (exactly 2 outcomes). The price used is the price of whichever outcome is the favorite at T-7d (i.e., whichever token's price is ≥ 0.50 at the snapshot).

---

## 3. Price Snapshot Definition

### 3.1 Target Timestamp

For a given market, the target timestamp is:

```python
T_7d = parse_closed_time(market["closedTime"]).timestamp() - 7 * 24 * 3600
# T_7d is in Unix seconds (float)
```

`closedTime` is the Gamma field for when trading halted. It is in Postgres format with a space separator (e.g., `"2026-05-10 17:36:26+00"`). The pipeline must call `.replace(" ", "T")` before parsing with `datetime.fromisoformat`.

### 3.2 Tick Selection

The `prices-history` endpoint (`clob.polymarket.com/prices-history`) is queried with the YES-side token ID (i.e., the token whose outcome is the favorite at T-7d, or the first token for pure YES/NO markets) and a sufficiently wide interval to cover the target.

From the response `{"history": [{"t": <int_seconds>, "p": <float>}, ...]}`, the selected tick is:

```python
eligible = [tick for tick in history if tick["t"] <= T_7d]
if not eligible:
    # No tick at or before T-7d — exclude market
    snapshot = None
else:
    snapshot_tick = max(eligible, key=lambda tick: tick["t"])
    snapshot_price = snapshot_tick["p"]
```

The selected tick is the one with the **largest `t` value that is ≤ T_7d** (the most recent tick at or before T-7d).

### 3.3 24-Hour Cutoff

If the selected tick is more than 86400 seconds before T_7d, the market is excluded:

```python
if snapshot_tick["t"] < T_7d - 86400:
    # Gap too large — exclude market
    snapshot = None
```

86400 seconds = 24 hours exactly. A tick at exactly T_7d - 86400 is retained (the cutoff is strict: `<`, not `≤`).

### 3.4 Exclusion Logging

Markets excluded at the snapshot step are counted in a separate exclusion log with reason `"no_qualifying_tick"`. They do not enter the calibration dataset. The exclusion count is reported alongside the main results.

### 3.5 Token to Use

For pure YES/NO markets, query the YES-side token. For team-vs-team markets, query whichever token's price at T-7d is ≥ 0.50. If both tokens are at exactly 0.50 (a tie), exclude the market and log reason `"50_50_at_snapshot"`.

The token ID is obtained from `json.loads(market["clobTokenIds"])[i]` where `i` matches the favored outcome's index in `json.loads(market["outcomes"])`.

---

## 4. Bucketing

Markets are assigned to price buckets based on their snapshot price. The 10 buckets span 90¢ to 100¢ in 1¢-wide intervals.

**Bucket index function:**

```python
def bucket_index(price):
    """
    Returns int 0..9 for prices in [0.90, 1.00], or None if out of range.
    Intervals are right-open except the last.
    """
    if price < 0.90 or price > 1.00:
        return None
    if price >= 0.99:
        return 9   # [0.99, 1.00] — inclusive at both ends
    return int((price - 0.90) / 0.01)  # floors to 0..8
```

**Bucket table:**

| Index | Interval |
|-------|----------|
| 0 | [0.90, 0.91) |
| 1 | [0.91, 0.92) |
| 2 | [0.92, 0.93) |
| 3 | [0.93, 0.94) |
| 4 | [0.94, 0.95) |
| 5 | [0.95, 0.96) |
| 6 | [0.96, 0.97) |
| 7 | [0.97, 0.98) |
| 8 | [0.98, 0.99) |
| 9 | [0.99, 1.00] |

Markets with snapshot prices outside [0.90, 1.00] are not part of the registered analysis (they are excluded from the sample; return value `None` from `bucket_index`).

---

## 5. Primary Statistical Test

### 5.1 Scope

The primary test operates on markets in buckets 0–4 (the 90–95¢ range) pooled together.

### 5.2 Null and Alternative Hypotheses

Let:
- N = total number of markets in buckets 0–4
- K = number of those markets that resolved YES (favored outcome won)
- p̄ = volume-weighted mean snapshot price across those N markets

**Null hypothesis:**

> H₀: The true probability of YES resolution in the 90–95¢ range equals p̄.
>
> Formally: P(YES) = p̄

**Alternative hypothesis:**

> H₁: The true probability of YES resolution exceeds p̄.
>
> Formally: P(YES) > p̄  (one-sided)

**Volume-weighted mean price (using `volumeNum`, a float):**

```python
p_bar = (
    sum(market["snapshot_price"] * float(market["volumeNum"]) for market in pool)
    / sum(float(market["volumeNum"]) for market in pool)
)
```

`volumeNum` is the float representation of lifetime market volume in USD, per Gamma API. The string `volume` field would offer marginally higher precision but the difference is irrelevant at the scale of weights computed here.

### 5.3 Test Statistic

One-sided pooled binomial test. Under H₀, K ~ Binomial(N, p̄).

```python
# SciPy 1.7+: use binomtest. Earlier versions use binom_test.
from scipy.stats import binomtest

result = binomtest(K, N, p_bar, alternative="greater")
p_value = result.pvalue
```

### 5.4 Significance Threshold

The null is rejected if p-value < 0.01.

**Rationale for pooled approach:** The thesis makes a directional claim about the 90–95¢ range as a whole. Pooling maximizes statistical power over that range relative to per-bucket tests. Per-bucket results are reported in the visualization but are not the primary test.

---

## 6. Minimum Sample Size

The primary test requires N ≥ 100 markets in the pooled 90–95¢ range (buckets 0–4 combined).

If N < 100:

- The result is reported as **"Inconclusive — insufficient data (N = [observed])."**
- It is not reported as a null result.
- It is not reported as a positive result.
- No economic significance test is run.

This threshold is fixed. It does not change based on the distribution of the observed N.

---

## 7. Positive-Result Definition

A positive result requires **both** of the following to hold:

**Condition A — Statistical significance:**
> p_value < 0.01  (from the primary binomial test in §5)

**Condition B — Economic significance:**
> implied_edge ≥ 0.02

Where:

```python
gross_edge    = pooled_yes_rate - p_bar
fee_haircut   = 0.02 * pooled_yes_rate   # 2% Polymarket fee on profit
slippage      = 0.01                     # 1¢ fixed slippage per trade
implied_edge  = gross_edge - fee_haircut - slippage
```

`pooled_yes_rate` = K / N (observed YES fraction in buckets 0–4).

Both conditions must hold simultaneously. A result that clears Condition A but not Condition B (or vice versa) is reported as failing to meet the positive-result threshold — not as a positive result.

---

## 8. Visualization

A single calibration plot is the registered visualization artifact. Specification:

- **X-axis:** Snapshot price at T-7d, binned into the 10 buckets defined in §4. Tick marks at bucket midpoints (0.905, 0.915, …, 0.995). Label: "Price 7 days before resolution."
- **Y-axis:** Observed YES resolution rate per bucket (K_i / N_i). Range [0, 1]. Label: "Observed YES resolution rate."
- **Reference line:** Diagonal y = x (perfect calibration).
- **Per-bucket confidence intervals:** Wilson 95% confidence intervals. Plotted as error bars centered on the observed rate.
- **Annotation per bucket:** N_i (sample count) displayed near each point.

Buckets 5–9 (95–100¢) are included in the visualization even if their observed rates do not support the thesis. They are part of the registered analysis and must appear in the plot.

---

## 9. Commitments: What This Pre-Registration Prohibits

The researcher commits to NOT doing the following after any analysis data has been observed:

1. **Will NOT change the price snapshot definition.** The snapshot is the closest tick at-or-before T-7d. It will not be changed to midpoint, TWAP, T-14d, or any other definition.
2. **Will NOT change bucket boundaries or widths.** The 10 buckets at 1¢ widths from 90¢ to 100¢ are fixed.
3. **Will NOT extend, shift, or re-anchor the time window.** The 90-day window (2026-02-09 to 2026-05-10) is fixed.
4. **Will NOT exclude markets post-hoc using rules not listed in §2.** No additional inclusion criteria may be applied retroactively.
5. **Will NOT silently drop buckets 5–9 (95–100¢).** These buckets are reported as part of the registered analysis regardless of whether they show the predicted pattern.
6. **Will NOT promote any secondary or sensitivity analysis to primary status.** The primary finding is the one defined in §5, run on the sample defined in §2, using the snapshot defined in §3. No other analysis can replace it as the primary finding.
7. **Will NOT re-run the primary test with altered parameters and report only the favorable run.**

---

## 10. Secondary Analyses (Permitted, with Labeling Requirement)

The following sensitivity analyses may be run **after** the primary analysis is complete and its result is written down:

- Different price snapshot windows (e.g., T-3d, T-14d instead of T-7d).
- Different bucket widths or boundary placements.
- Different liquidity floors (e.g., `volumeNum ≥ 500` or `≥ 5000`).
- Different time windows (e.g., extending beyond 2026-05-10 as new data accumulates).
- Per-category breakdowns (sports vs. politics vs. crypto).
- Unweighted (equal-weight) version of the mean price for the binomial test.

**Labeling requirement:** Every secondary or sensitivity result must be explicitly labeled as "Exploratory — not the pre-registered primary result." The primary result must be reported in full regardless of whether it supports the thesis. A secondary result that supports the thesis does not replace the primary finding.

---

## 11. Sign-Off

**Date:** 2026-05-10  
**Researcher:** Faith R.

I attest that no analysis has been run on the Polymarket dataset described in this document prior to this document's freeze date of 2026-05-10. The decisions encoded in §2–§10 were made before any results were observed.
