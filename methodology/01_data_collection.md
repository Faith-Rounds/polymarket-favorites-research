# 01 — Data Collection (Stages 1–1.8)

## Goal

Collect all binary Polymarket markets whose `closedTime` falls within the pre-registered window (2026-02-09 to 2026-05-10), along with their prices-history tick data for snapshot extraction.

---

## API sources

Two Polymarket APIs are used in combination:

**Gamma API** (`gamma-api.polymarket.com/markets`): Market metadata — question, outcomes, volume, `closedTime`, resolution status, CLOB token IDs. Pagination via `offset` + `limit=500`.

**CLOB API** (`clob.polymarket.com`):
- `/markets/{conditionId}` — CLOB-side market fields (`is_50_50_outcome`, tags, fee type).
- `/prices-history?market=<tokenId>&fidelity=720&interval=max` — full tick history for a token, at the maximum available interval.

Key API quirks discovered during collection:

- `closedTime` is in Postgres format with `+00` suffix (not `+00:00`): requires `.replace('+00', '+00:00')` before `fromisoformat()`.
- `outcomes`, `clobTokenIds`, `outcomePrices`, `umaResolutionStatuses` are JSON-encoded strings within the Gamma response — always `json.loads()`.
- The Gamma `offset` pagination has a hard cap near 100,500 records per sort order. Default ascending-ID order only reaches markets through approximately September 2025. The full pre-reg window (through May 2026) requires `order=closedTime&ascending=false` or date-sliced pagination.
- CLOB prices-history has a data retention limit of approximately 19–30 days. Markets closed more than ~30 days before the collection date return empty history (`{ticks: 0}`). This affected all February–early April markets.
- `conditionId` (Gamma) equals `condition_id` (CLOB) exactly: 66-character hex with `0x` prefix.

---

## Collection strategy

### Stage 1 (superseded)

Initial collection used `order=closedTime&ascending=false` starting from the most-recent markets. The offset cap was not yet understood, so only markets from approximately May 1–10, 2026 were reached. Produced 35,536 markets — a narrow tail of the window. **This run is superseded by Stage 1.7.**

### Stage 1.5 — Coverage diagnostics

Diagnosed the closedTime distribution of Stage 1 output. Key finding: the distribution was severely right-skewed — 27 of 91 collection days had zero markets. The mid-window coverage gap (February–early April) was structural, not a bug.

Also measured T-7d tick coverage on a stratified sample: 22% covered_strict (tick within 24h of T-7d), 78% no qualifying tick. The driver was market duration, not the retention limit — short-duration markets (closed within days of opening) never had a T-7d tick regardless of collection date.

### Stage 1.6 — API parameter probe

Tested whether Gamma filter parameters (`end_date_min`, `end_date_max`, `volume_num_min`, etc.) were honored. All tested parameters showed 100% compliance on a 500-market sample. The prior belief that they were silently ignored was wrong.

This enabled Stage 1.7's strategy: 18 weekly `endDate` slices, exhaust each via offset pagination.

### Stage 1.7 — Full re-collection

Collected all markets with `endDate` in 18 weekly slices spanning 2026-01-19 to 2026-05-24, then paginated each slice to exhaustion. A transient Gamma API outage during the main run caused 7 slices (Feb 9–Mar 29) to return HTTP 500; these were patched via a separate retry pass.

**Results:**
- 254,404 total markets in `raw/markets.jsonl`
- 205,234 markets with `closedTime` in the pre-reg window [2026-02-09, 2026-05-10]
- 508,808 prices-history records (2 tokens per market)
- 0 CLOB 404 errors; 0 prices-history failures
- closedTime distribution: 14,000–23,000 markets/week across most of the window; thinner in March 9–22 (833–1,930/week, reflecting a real dip in market activity, not a collection gap)

Prices-history for February–early April markets was empty, as expected from the ~30-day retention limit. Stage 2's snapshot rule handles this by excluding markets with no qualifying tick — these exclusions are logged and counted.

### Stage 1.8 — Tick coverage by week

Stratified sample (700 markets, ~54/week, seed=43) to measure T-7d tick coverage across the collection window.

Aggregate: **15.4% covered_strict** (tick within 24h of T-7d). Pattern was not temporal — coverage ranged 5.6–27.8% per week with no trend, confirming the driver was market type (short-duration vs long-duration) rather than the retention limit.

Estimated ~32,100 markets would survive the Stage 2 snapshot filter from the 205,234 window markets.

---

## Output

`raw/markets.jsonl` — one JSON record per market, with `_clob` (CLOB market object) and `_token_ids_fetched` added. Not included in this repository (254,404 records, ~2.3 GB). Regenerate by running `stage1_7_collect.py` from the polymarket-pipeline repo.
