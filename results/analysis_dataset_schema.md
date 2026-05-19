# Analysis Dataset Schema

File: `analysis_dataset.parquet` (not included — 24,511 rows, regenerate via `stage2_pipeline.py`).

| Column | Type | Description |
|---|---|---|
| `gamma_id` | String | Gamma API market ID (numeric string, e.g. "1234567") |
| `condition_id` | String | 66-char hex condition ID with `0x` prefix; matches CLOB `condition_id` exactly |
| `question` | String | Market question text |
| `closed_time_utc` | Datetime (UTC) | When trading halted (`closedTime` from Gamma, parsed) |
| `closed_time_unix` | Int64 | `closed_time_utc` as Unix seconds |
| `t_7d_unix` | Int64 | `closed_time_unix − 604800` (7 × 86400) |
| `favored_outcome_index` | Int8 | Index (0 or 1) of the favored outcome in `outcomes` and `clob_token_ids` |
| `favored_outcome_label` | String | Text label of the favored outcome (e.g. "Yes", "No", "Lakers") |
| `favored_token_id` | String | CLOB token ID for the favored outcome (decimal string, ~77 digits) |
| `snapshot_price` | Float64 | Price of favored token at T-7d snapshot |
| `snapshot_tick_t` | Int64 | Unix timestamp of the selected tick |
| `snapshot_gap_seconds` | Int64 | `t_7d_unix − snapshot_tick_t` (always 0–86400 by construction) |
| `volume_num` | Float64 | Lifetime market volume in USD (from Gamma `volumeNum`) |
| `uma_resolution_status` | String | `"resolved"` or `null` |
| `bucket_index` | Int8 | Price bucket 0–9 (see PREREGISTRATION §4); null if outside [0.90, 1.00] |
| `winner_outcome_label` | String | Label of the outcome that actually won |
| `winner_source` | String | `"clob_winner"` or `"gamma_prices"` |
| `favored_won` | Boolean | True if `winner_outcome_label == favored_outcome_label` |
| `outcomes` | List(String) | Both outcome labels, e.g. ["Yes", "No"] or ["Lakers", "Celtics"] |
| `clob_token_ids` | List(String) | CLOB token IDs for both outcomes, aligned with `outcomes` |

## Notes

- `snapshot_price` is the price of the **favored** token (the one ≥ 0.50 at T-7d), not necessarily the YES token.
- `bucket_index` is null for the 18,322 markets with `snapshot_price` outside [0.90, 1.00].
- 24,508 of 24,511 markets use `clob_winner` for resolution; 3 use `gamma_prices` where CLOB winner lagged.
- Duplicate `conditionId` values were removed upstream — all 24,511 rows are unique by `condition_id`.
