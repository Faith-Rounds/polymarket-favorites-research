#!/usr/bin/env python3
"""
Stage 2: Inclusion predicate + snapshot computation.

Reads raw/markets.jsonl and raw/prices_history.jsonl.
Writes stage2/analysis_dataset.parquet, stage2/exclusions_stage2.parquet,
stage2/stage2_diagnostics.md, and stage2/stage2_summary.json.

All methodology from PREREGISTRATION.md §2–§4. No improvisation.
"""

import json
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
BASE_DIR    = Path(__file__).parent
RAW_DIR     = BASE_DIR / "raw"
STAGE2_DIR  = BASE_DIR / "stage2"
EXPLORE_DIR = BASE_DIR.parent / "polymarket-exploration"

MARKETS_JSONL        = RAW_DIR / "markets.jsonl"
PRICES_HISTORY_JSONL = RAW_DIR / "prices_history.jsonl"

STAGE2_DIR.mkdir(exist_ok=True)

# ---------------------------------------------------------------------------
# Import resolve.py from sibling directory
# ---------------------------------------------------------------------------
sys.path.insert(0, str(EXPLORE_DIR))
from resolve import read_resolution  # noqa: E402

# ---------------------------------------------------------------------------
# Pre-reg constants (§2.1, §3.3)
# ---------------------------------------------------------------------------
WINDOW_START  = datetime(2026, 2,  9, tzinfo=timezone.utc)
WINDOW_END    = datetime(2026, 5, 10, 23, 59, 59, tzinfo=timezone.utc)
VOLUME_FLOOR  = 1000.0
TICK_GAP_SECS = 86400   # 24h cutoff, strict <


def parse_closed_time(s: str) -> datetime:
    return datetime.fromisoformat(s.replace(" ", "T").replace("+00", "+00:00"))


def bucket_index(price: float) -> int | None:
    """Pre-reg §4 bucket function, literal implementation."""
    if price < 0.90 or price > 1.00:
        return None
    if price >= 0.99:
        return 9
    return int((price - 0.90) / 0.01)


# ---------------------------------------------------------------------------
# Step 0: Build prices_history index
# ---------------------------------------------------------------------------

def build_ph_index(path: Path) -> dict[str, list[tuple[int, float]]]:
    """
    Returns {token_id: [(t_int, p_float), ...]} sorted ascending by t.
    Only stores non-empty histories to save memory.
    """
    print("Building prices_history index …")
    index: dict[str, list[tuple[int, float]]] = {}
    n = 0
    with open(path) as f:
        for line in f:
            rec = json.loads(line)
            tid = str(rec["token_id"])
            history = rec.get("history") or []
            if history:
                index[tid] = sorted((int(h["t"]), float(h["p"])) for h in history)
            n += 1
    print(f"  Loaded {n:,} token records; {len(index):,} have non-empty history")
    return index


def best_tick_at_or_before(ticks: list[tuple[int, float]], T: float) -> tuple[int, float] | None:
    """Latest (t, p) where t <= T, or None."""
    best = None
    for t, p in ticks:  # sorted ascending
        if t <= T:
            best = (t, p)
        else:
            break
    return best


# ---------------------------------------------------------------------------
# Step 1: Load and sort markets for dedup
# ---------------------------------------------------------------------------

def load_markets(path: Path) -> list[dict]:
    """
    Load all markets, sort by closedTime ascending (for dedup: keep earliest).
    Markets with unparseable closedTime sorted to end.
    """
    print("Loading markets.jsonl …")
    markets = []
    with open(path) as f:
        for line in f:
            markets.append(json.loads(line))
    print(f"  {len(markets):,} records loaded")

    def sort_key(m):
        ct = m.get("closedTime")
        if not ct:
            return datetime.max.replace(tzinfo=timezone.utc)
        try:
            return parse_closed_time(ct)
        except Exception:
            return datetime.max.replace(tzinfo=timezone.utc)

    markets.sort(key=sort_key)
    print("  Sorted by closedTime ascending")
    return markets


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def run() -> None:
    run_start = datetime.now(timezone.utc)
    print(f"Stage 2 starting at {run_start.isoformat()}")

    ph_index = build_ph_index(PRICES_HISTORY_JSONL)
    markets  = load_markets(MARKETS_JSONL)

    # Accumulators
    analysis_rows: list[dict]   = []
    exclusion_rows: list[dict]  = []
    seen_condition_ids: set[str] = set()

    # Funnel counters: how many enter each step
    funnel = {
        "raw_input":           len(markets),
        "after_closed":        0,
        "after_uma":           0,
        "after_window":        0,
        "after_binary":        0,
        "after_not_50_50":     0,
        "after_volume":        0,
        "after_dedup":         0,
        "after_snapshot":      0,   # = final analysis dataset
    }
    excl_counts: dict[str, int] = defaultdict(int)

    def exclude(m, reason, step, details=""):
        ct_raw = m.get("closedTime")
        ct_val = None
        if ct_raw:
            try:
                ct_val = parse_closed_time(ct_raw)
            except Exception:
                pass
        excl_counts[reason] += 1
        exclusion_rows.append({
            "gamma_id":        str(m.get("id", "")),
            "condition_id":    str(m.get("conditionId", "")),
            "question":        (m.get("question") or "")[:200],
            "closed_time_utc": ct_val,
            "volume_num":      float(m.get("volumeNum") or 0) or None,
            "exclusion_reason": reason,
            "exclusion_step":   step,
            "details":          details,
        })

    print(f"\nApplying inclusion predicate to {len(markets):,} markets …")

    for m in markets:
        mid = str(m.get("id", ""))
        cid = str(m.get("conditionId", ""))
        clob = m.get("_clob")

        # ── Filter 1: closed == True ──────────────────────────────────────
        if not m.get("closed"):
            exclude(m, "not_closed", "s2_filter_1",
                    f"closed={m.get('closed')}")
            continue
        funnel["after_closed"] += 1

        # ── Filter 2: umaResolutionStatus in {resolved, null} ─────────────
        uma = m.get("umaResolutionStatus")
        if uma not in ("resolved", None):
            exclude(m, "uma_status_invalid", "s2_filter_2",
                    f"umaResolutionStatus={uma!r}")
            continue
        funnel["after_uma"] += 1

        # ── Filter 3: closedTime within pre-reg window ────────────────────
        ct_raw = m.get("closedTime")
        if not ct_raw:
            exclude(m, "outside_window", "s2_filter_3", "closedTime missing")
            continue
        try:
            ct_dt = parse_closed_time(ct_raw)
        except Exception as e:
            exclude(m, "outside_window", "s2_filter_3",
                    f"closedTime parse error: {e}")
            continue
        if not (WINDOW_START <= ct_dt <= WINDOW_END):
            exclude(m, "outside_window", "s2_filter_3",
                    f"closedTime={ct_raw}")
            continue
        funnel["after_window"] += 1

        # ── Filter 4: exactly 2 outcomes ──────────────────────────────────
        try:
            outcomes = json.loads(m["outcomes"])
        except Exception as e:
            exclude(m, "not_binary", "s2_filter_4",
                    f"outcomes parse error: {e}")
            continue
        if len(outcomes) != 2:
            exclude(m, "not_binary", "s2_filter_4",
                    f"outcomes count={len(outcomes)}")
            continue
        funnel["after_binary"] += 1

        # ── Filter 5: CLOB exists, is_50_50_outcome == False ──────────────
        if clob is not None and clob.get("is_50_50_outcome"):
            exclude(m, "is_50_50", "s2_filter_5",
                    "is_50_50_outcome=True on CLOB")
            continue
        funnel["after_not_50_50"] += 1

        # ── Filter 6: volumeNum >= 1000 ───────────────────────────────────
        vol = float(m.get("volumeNum") or 0)
        if vol < VOLUME_FLOOR:
            exclude(m, "below_volume_floor", "s2_filter_6",
                    f"volumeNum={vol}")
            continue
        funnel["after_volume"] += 1

        # ── Filter 7: conditionId uniqueness (keep first by closedTime asc) ─
        if cid in seen_condition_ids:
            exclude(m, "duplicate_condition_id", "s2_filter_7",
                    f"conditionId={cid}")
            continue
        seen_condition_ids.add(cid)
        funnel["after_dedup"] += 1

        # ── Filter 8 / §3 snapshot ───────────────────────────────────────
        try:
            token_ids = json.loads(m.get("clobTokenIds") or "[]")
        except Exception as e:
            exclude(m, "no_qualifying_tick", "s3_snapshot",
                    f"clobTokenIds parse error: {e}")
            continue

        if len(token_ids) < 2:
            exclude(m, "no_qualifying_tick", "s3_snapshot",
                    f"clobTokenIds has {len(token_ids)} entries")
            continue

        tok0, tok1 = str(token_ids[0]), str(token_ids[1])
        ct_unix = ct_dt.timestamp()
        T_7d    = ct_unix - 7 * 24 * 3600

        ticks0 = ph_index.get(tok0, [])
        ticks1 = ph_index.get(tok1, [])

        cand0 = best_tick_at_or_before(ticks0, T_7d)
        cand1 = best_tick_at_or_before(ticks1, T_7d)

        if cand0 is None and cand1 is None:
            exclude(m, "no_qualifying_tick", "s3_snapshot",
                    "no tick at-or-before T-7d on either token")
            continue

        # Determine prices for both tokens (None if no tick)
        p0 = cand0[1] if cand0 is not None else None
        p1 = cand1[1] if cand1 is not None else None

        # Determine favorite
        above0 = (p0 is not None and p0 >= 0.50)
        above1 = (p1 is not None and p1 >= 0.50)

        if above0 and above1:
            if p0 == 0.50 and p1 == 0.50:
                exclude(m, "50_50_at_snapshot", "s3_snapshot",
                        "both tokens exactly 0.50")
            else:
                exclude(m, "both_tokens_above_half", "s3_snapshot",
                        f"p0={p0:.4f} p1={p1:.4f}")
            continue

        if not above0 and not above1:
            # Both below 0.50 or one has no tick and the other is < 0.50
            if p0 is None or p1 is None:
                # One token missing tick; the other is < 0.50 → the missing one
                # would be the favorite but we can't compute its price
                exclude(m, "no_qualifying_tick", "s3_snapshot",
                        f"one token missing tick, other price < 0.50 "
                        f"(p0={p0}, p1={p1})")
            else:
                exclude(m, "both_tokens_below_half", "s3_snapshot",
                        f"p0={p0:.4f} p1={p1:.4f}")
            continue

        # Exactly one token is ≥ 0.50
        if above0:
            fav_idx   = 0
            fav_tok   = tok0
            fav_cand  = cand0
            fav_price = p0
        else:
            fav_idx   = 1
            fav_tok   = tok1
            fav_cand  = cand1
            fav_price = p1

        fav_tick_t = fav_cand[0]

        # 24-hour cutoff (pre-reg §3.3: strict <)
        gap_secs = T_7d - fav_tick_t
        if fav_tick_t < T_7d - TICK_GAP_SECS:
            exclude(m, "tick_gap_too_large", "s3_snapshot",
                    f"gap={gap_secs/3600:.2f}h > 24h")
            continue

        # Snapshot is valid
        snap_price  = fav_price
        fav_label   = outcomes[fav_idx]
        b_idx       = bucket_index(snap_price)

        # ── Resolution ────────────────────────────────────────────────────
        res_outcome, res_source = read_resolution(m, clob)

        if res_outcome in ("VOID/50-50", "UNRESOLVED"):
            exclude(m, "resolve_returned_unexpected", "s3_snapshot",
                    f"resolve returned {res_outcome!r} (source={res_source})")
            continue

        favored_won = (res_outcome == fav_label)

        # Bucket index for analysis dataset (None is fine)
        funnel["after_snapshot"] += 1
        analysis_rows.append({
            "gamma_id":             mid,
            "condition_id":         cid,
            "question":             (m.get("question") or "")[:200],
            "closed_time_utc":      ct_dt,
            "closed_time_unix":     int(ct_unix),
            "t_7d_unix":            int(T_7d),
            "outcomes":             outcomes,
            "clob_token_ids":       [tok0, tok1],
            "favored_outcome_index": fav_idx,
            "favored_outcome_label": fav_label,
            "favored_token_id":     fav_tok,
            "snapshot_price":       snap_price,
            "snapshot_tick_t":      fav_tick_t,
            "snapshot_gap_seconds": int(gap_secs),
            "volume_num":           vol,
            "uma_resolution_status": uma,
            "bucket_index":         b_idx,
            "winner_outcome_label": res_outcome,
            "winner_source":        res_source,
            "favored_won":          favored_won,
        })

    print(f"\nFunnel:")
    print(f"  raw input:      {funnel['raw_input']:>8,}")
    print(f"  after filter 1: {funnel['after_closed']:>8,}")
    print(f"  after filter 2: {funnel['after_uma']:>8,}")
    print(f"  after filter 3: {funnel['after_window']:>8,}")
    print(f"  after filter 4: {funnel['after_binary']:>8,}")
    print(f"  after filter 5: {funnel['after_not_50_50']:>8,}")
    print(f"  after filter 6: {funnel['after_volume']:>8,}")
    print(f"  after filter 7: {funnel['after_dedup']:>8,}")
    print(f"  after snapshot: {funnel['after_snapshot']:>8,}  ← analysis dataset")

    # ── Write Parquet: analysis dataset ──────────────────────────────────────
    print("\nWriting analysis_dataset.parquet …")
    df_analysis = pl.DataFrame({
        "gamma_id":              [r["gamma_id"]               for r in analysis_rows],
        "condition_id":          [r["condition_id"]            for r in analysis_rows],
        "question":              [r["question"]                for r in analysis_rows],
        "closed_time_utc":       pl.Series([r["closed_time_utc"] for r in analysis_rows]).dt.replace_time_zone("UTC"),
        "closed_time_unix":      pl.Series([r["closed_time_unix"] for r in analysis_rows], dtype=pl.Int64),
        "t_7d_unix":             pl.Series([r["t_7d_unix"]     for r in analysis_rows], dtype=pl.Int64),
        "favored_outcome_index": pl.Series([r["favored_outcome_index"] for r in analysis_rows], dtype=pl.Int8),
        "favored_outcome_label": [r["favored_outcome_label"]   for r in analysis_rows],
        "favored_token_id":      [r["favored_token_id"]        for r in analysis_rows],
        "snapshot_price":        pl.Series([r["snapshot_price"] for r in analysis_rows], dtype=pl.Float64),
        "snapshot_tick_t":       pl.Series([r["snapshot_tick_t"] for r in analysis_rows], dtype=pl.Int64),
        "snapshot_gap_seconds":  pl.Series([r["snapshot_gap_seconds"] for r in analysis_rows], dtype=pl.Int64),
        "volume_num":            pl.Series([r["volume_num"]    for r in analysis_rows], dtype=pl.Float64),
        "uma_resolution_status": [r["uma_resolution_status"]   for r in analysis_rows],
        "bucket_index":          pl.Series([r["bucket_index"]  for r in analysis_rows], dtype=pl.Int8),
        "winner_outcome_label":  [r["winner_outcome_label"]    for r in analysis_rows],
        "winner_source":         [r["winner_source"]           for r in analysis_rows],
        "favored_won":           pl.Series([r["favored_won"]   for r in analysis_rows], dtype=pl.Boolean),
    })
    # Add list columns separately (Polars needs them constructed as Series of lists)
    df_analysis = df_analysis.with_columns([
        pl.Series("outcomes",       [r["outcomes"]      for r in analysis_rows]),
        pl.Series("clob_token_ids", [r["clob_token_ids"] for r in analysis_rows]),
    ])
    out_analysis = STAGE2_DIR / "analysis_dataset.parquet"
    df_analysis.write_parquet(out_analysis)
    print(f"  Wrote {len(df_analysis):,} rows → {out_analysis}")

    # ── Write Parquet: exclusions ─────────────────────────────────────────────
    print("Writing exclusions_stage2.parquet …")
    df_excl = pl.DataFrame({
        "gamma_id":         [r["gamma_id"]          for r in exclusion_rows],
        "condition_id":     [r["condition_id"]       for r in exclusion_rows],
        "question":         [r["question"]           for r in exclusion_rows],
        "closed_time_utc":  pl.Series([r["closed_time_utc"] for r in exclusion_rows]).dt.replace_time_zone("UTC"),
        "volume_num":       pl.Series([r["volume_num"]    for r in exclusion_rows], dtype=pl.Float64),
        "exclusion_reason": [r["exclusion_reason"]   for r in exclusion_rows],
        "exclusion_step":   [r["exclusion_step"]     for r in exclusion_rows],
        "details":          [r["details"]            for r in exclusion_rows],
    })
    out_excl = STAGE2_DIR / "exclusions_stage2.parquet"
    df_excl.write_parquet(out_excl)
    print(f"  Wrote {len(df_excl):,} rows → {out_excl}")

    # ── Compute diagnostics ───────────────────────────────────────────────────
    print("Computing diagnostics …")

    # Bucket counts
    bucket_counts: dict[str, int] = {str(i): 0 for i in range(10)}
    bucket_won:    dict[str, int] = {str(i): 0 for i in range(10)}
    bucket_vol:    dict[str, float] = {str(i): 0.0 for i in range(10)}
    primary_n = 0
    for r in analysis_rows:
        bi = r["bucket_index"]
        if bi is not None:
            k = str(bi)
            bucket_counts[k] += 1
            if r["favored_won"]:
                bucket_won[k] += 1
            bucket_vol[k] += r["volume_num"]
            if bi <= 4:
                primary_n += 1

    # Snap gap stats
    gaps_h = [r["snapshot_gap_seconds"] / 3600.0 for r in analysis_rows]
    gaps_sorted = sorted(gaps_h)
    n_a = len(gaps_h)
    gap_min    = min(gaps_sorted) if gaps_sorted else 0
    gap_median = gaps_sorted[n_a // 2] if gaps_sorted else 0
    gap_p90    = gaps_sorted[int(n_a * 0.90)] if gaps_sorted else 0
    gap_max    = max(gaps_sorted) if gaps_sorted else 0

    # Winner source counts
    source_counts: dict[str, int] = defaultdict(int)
    for r in analysis_rows:
        source_counts[r["winner_source"]] += 1

    # favored_won counts
    fw_true  = sum(1 for r in analysis_rows if r["favored_won"])
    fw_false = sum(1 for r in analysis_rows if not r["favored_won"])

    # Date range
    if analysis_rows:
        dates = [r["closed_time_utc"] for r in analysis_rows]
        date_min = min(dates).isoformat()
        date_max = max(dates).isoformat()
    else:
        date_min = date_max = "n/a"

    # Weekly distribution
    from datetime import date, timedelta
    def week_label(dt: datetime) -> str:
        d = dt.date()
        ws = date(2026, 2, 9)
        while ws + timedelta(days=6) < d:
            ws += timedelta(days=7)
        we = min(ws + timedelta(days=6), date(2026, 5, 10))
        return f"{ws} – {we}"

    week_counts: dict[str, int] = defaultdict(int)
    for r in analysis_rows:
        week_counts[week_label(r["closed_time_utc"])] += 1

    total_in_bucket = sum(bucket_counts.values())

    # ── Write diagnostics markdown ────────────────────────────────────────────
    print("Writing stage2_diagnostics.md …")
    md_lines = [
        "# Stage 2 Diagnostics",
        "",
        "## Funnel",
        "",
        "| Step | Step name | Markets in | Markets passing | % passing |",
        "|---|---|---|---|---|",
        f"| 0 | raw input | {funnel['raw_input']:,} | — | — |",
    ]

    steps = [
        (1, "closed=True",          "raw_input",    "after_closed"),
        (2, "uma status valid",     "after_closed", "after_uma"),
        (3, "within window",        "after_uma",    "after_window"),
        (4, "binary outcomes",      "after_window", "after_binary"),
        (5, "not 50-50",            "after_binary", "after_not_50_50"),
        (6, "volume floor ≥1000",   "after_not_50_50", "after_volume"),
        (7, "conditionId unique",   "after_volume", "after_dedup"),
        (8, "snapshot computable",  "after_dedup",  "after_snapshot"),
    ]
    for step, name, prev_key, curr_key in steps:
        prev = funnel[prev_key]
        curr = funnel[curr_key]
        pct  = f"{100*curr/prev:.1f}%" if prev else "—"
        md_lines.append(f"| {step} | {name} | {prev:,} | {curr:,} | {pct} |")

    md_lines += [
        f"| FINAL | analysis dataset | — | {funnel['after_snapshot']:,} | — |",
        "",
        "## Distribution",
        "",
        f"- Total in analysis dataset: {n_a:,}",
        f"- With bucket_index 0–9 (snapshot price in [0.90, 1.00]): {total_in_bucket:,}",
        f"- In primary test range (buckets 0–4, 90–95¢): {primary_n:,}",
        "",
        "## Per-bucket counts in [0.90, 1.00]",
        "",
        "| Bucket | Interval | N | favored_won | observed rate |",
        "|---|---|---|---|---|",
    ]
    bucket_labels = [
        "[0.90, 0.91)", "[0.91, 0.92)", "[0.92, 0.93)", "[0.93, 0.94)", "[0.94, 0.95)",
        "[0.95, 0.96)", "[0.96, 0.97)", "[0.97, 0.98)", "[0.98, 0.99)", "[0.99, 1.00]",
    ]
    for i in range(10):
        k   = str(i)
        n_b = bucket_counts[k]
        w_b = bucket_won[k]
        rate = f"{w_b/n_b:.3f}" if n_b else "—"
        md_lines.append(f"| {i} | {bucket_labels[i]} | {n_b:,} | {w_b:,} | {rate} |")

    md_lines += [
        "",
        "**Note for the human:** these per-bucket counts and rates are diagnostic only — "
        "do NOT interpret them as the primary result. The primary result requires the "
        "pooled binomial test from §5 of the pre-reg, which is run in stage 3.",
        "",
        "## Snapshot tick gap distribution (analysis dataset)",
        "",
        "| Stat | Hours |",
        "|---|---|",
        f"| min | {gap_min:.2f} |",
        f"| median | {gap_median:.2f} |",
        f"| p90 | {gap_p90:.2f} |",
        f"| max (should be ≤24) | {gap_max:.2f} |",
        "",
        "## Sanity checks",
        "",
    ]
    for src, cnt in sorted(source_counts.items()):
        md_lines.append(f"- Markets where `winner_source == {src!r}`: {cnt:,}")
    md_lines += [
        f"- `favored_won == True`: {fw_true:,}",
        f"- `favored_won == False`: {fw_false:,}",
        f"- Range of `closed_time_utc`: {date_min} to {date_max}",
        "",
        "## Markets per pre-reg-window week (analysis dataset)",
        "",
        "| Week | Markets |",
        "|---|---|",
    ]
    for wk in sorted(week_counts):
        md_lines.append(f"| {wk} | {week_counts[wk]:,} |")

    md_lines += [
        "",
        "## Exclusion counts by reason",
        "",
        "| Reason | Count |",
        "|---|---|",
    ]
    for reason, count in sorted(excl_counts.items(), key=lambda x: -x[1]):
        md_lines.append(f"| {reason} | {count:,} |")

    diag_path = STAGE2_DIR / "stage2_diagnostics.md"
    diag_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    print(f"  Wrote {diag_path}")

    # ── Write summary JSON ────────────────────────────────────────────────────
    run_end = datetime.now(timezone.utc)
    summary = {
        "run_started_at":            run_start.isoformat(),
        "run_finished_at":           run_end.isoformat(),
        "wall_clock_seconds":        int((run_end - run_start).total_seconds()),
        "input_markets":             funnel["raw_input"],
        "analysis_dataset_n":        funnel["after_snapshot"],
        "exclusions_by_reason":      dict(excl_counts),
        "funnel":                    funnel,
        "primary_range_n_pooled":    primary_n,
        "bucket_counts":             bucket_counts,
        "bucket_won_counts":         bucket_won,
        "snapshot_gap_stats_hours":  {
            "min":    round(gap_min, 3),
            "median": round(gap_median, 3),
            "p90":    round(gap_p90, 3),
            "max":    round(gap_max, 3),
        },
        "winner_source_counts":      dict(source_counts),
        "favored_won_true":          fw_true,
        "favored_won_false":         fw_false,
        "preregistration_git_commit": "not yet recorded",
    }
    summary_path = STAGE2_DIR / "stage2_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"  Wrote {summary_path}")

    # ── Banner ────────────────────────────────────────────────────────────────
    print("\n" + "=" * 60)
    print("STAGE 2 COMPLETE")
    print("=" * 60)
    print(f"Analysis dataset:  {out_analysis}  ({n_a:,} rows)")
    print(f"Exclusions:        {out_excl}  ({len(exclusion_rows):,} rows)")
    print(f"Diagnostics:       {diag_path}")
    print(f"Summary:           {summary_path}")
    print(f"Wall clock:        {summary['wall_clock_seconds']}s")
    print(f"Primary range N:   {primary_n:,}  (buckets 0–4, 90–95¢)")
    print(f"Bucket distribution (0–9): {[bucket_counts[str(i)] for i in range(10)]}")
    print(f"favored_won: {fw_true:,} True / {fw_false:,} False")
    print(f"winner_source breakdown: {dict(source_counts)}")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    run()
