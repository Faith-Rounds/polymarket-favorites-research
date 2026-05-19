#!/usr/bin/env python3
"""
Path 2 — Maker-Side Edge via Event-Driven Replay (exploratory; not pre-registered).

For each candidate market (92–98¢ snapshot, low-volume, T-7d ≥ archive start),
simulates posting a limit buy at five price levels at T-7d and measures fill rate
and expected value over the 7-day holding window using the pmxt v2 orderbook archive.

Resumable: phase3_processed.json tracks extracted files; re-run continues from there.
"""

import json
import time
import shutil
import urllib.request
import urllib.error
from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict, Counter

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import polars as pl

# ── Paths ──────────────────────────────────────────────────────────────────────
PIPELINE_DIR    = Path(__file__).parent
PATH2_DIR       = PIPELINE_DIR / "path2_replay"
CACHE_DIR       = PATH2_DIR / "orderbook_cache"
EVENTS_DIR      = PATH2_DIR / "market_events"
RUNG1_CACHE     = PIPELINE_DIR / "rung1_spread_backtest" / "orderbook_cache"
STAGE2_DIR      = PIPELINE_DIR / "stage2"
RUNG1_SPREAD    = PIPELINE_DIR / "rung1_spread_backtest" / "spread_adjusted_dataset.parquet"
RAW_DIR         = PIPELINE_DIR / "raw"
PHASE3_MANIFEST = PATH2_DIR / "phase3_processed.json"

for d in [PATH2_DIR, CACHE_DIR, EVENTS_DIR]:
    d.mkdir(exist_ok=True)

# ── Constants ──────────────────────────────────────────────────────────────────
LABEL           = "EXPLORATORY — EVENT-DRIVEN REPLAY — NOT FORWARD PAPER TRADING"
PMXT_BASE       = "https://r2v2.pmxt.dev"
ARCHIVE_START_S = int(datetime(2026, 4, 13, 19, 0, 0, tzinfo=timezone.utc).timestamp())
SNAP_LO, SNAP_HI = 0.92, 0.98
VOL_CUTOFF      = 4570   # Stage 4 p33 cutoff — not pre-registered

CATEGORY_FEES = {
    "sports": 0.03, "crypto": 0.07, "politics": 0.04, "finance": 0.04,
    "tech": 0.04, "mentions": 0.04, "economics": 0.05, "culture": 0.05,
    "weather": 0.05, "other": 0.05, "geopolitics": 0.00, "unknown": 0.04,
}
FEE_TYPE_MAP = {
    "crypto_15_min": "crypto", "crypto_fees_v2": "crypto", "crypto_fees": "crypto",
    "weather_fees": "weather", "sports_fees_v2": "sports",
    "finance_prices_fees": "finance", "politics_fees": "politics",
    "tech_fees": "tech", "culture_fees": "culture",
}
TAG_CATS = {
    "sports":      ["sports","nba","nfl","mlb","nhl","soccer","football",
                    "basketball","baseball","tennis","golf","boxing","mma",
                    "ufc","hockey","formula 1","f1","cfb","ncaa","olympics"],
    "crypto":      ["crypto","bitcoin","ethereum","defi","nft","blockchain",
                    "solana","doge","xrp","binance","coinbase"],
    "geopolitics": ["geopolitics","russia","ukraine","nato","israel","gaza",
                    "war","conflict","ceasefire","sanctions","g7","g20"],
    "politics":    ["politics","election","president","senate","congress",
                    "democrat","republican","vote","ballot","primary"],
    "finance":     ["finance","stock","s&p","nasdaq","ipo","earnings","fed"],
    "economics":   ["economics","gdp","unemployment","inflation","cpi","recession"],
    "tech":        ["tech","technology","apple","google","microsoft","meta",
                    "amazon","nvidia","openai","chatgpt","spacex","tesla"],
    "culture":     ["culture","oscars","grammy","emmy","box office","movie"],
    "weather":     ["weather","hurricane","typhoon","earthquake","tornado","storm"],
    "mentions":    ["mentions","google trends","tweet","twitter mention"],
}

UA = "curl/8.4.0"
STRAT_NAMES = ["print_price", "print_plus_0.5c", "print_plus_1c", "print_plus_2c", "best_ask"]
STRAT_LABELS = {
    "print_price":     "Print\n(limit)",
    "print_plus_0.5c": "Print\n+0.5¢",
    "print_plus_1c":   "Print\n+1¢",
    "print_plus_2c":   "Print\n+2¢",
    "best_ask":        "Best ask\n(taker)",
}


# ── Helpers ────────────────────────────────────────────────────────────────────

def detect_category(fee_type, clob_tags, question):
    if fee_type and fee_type in FEE_TYPE_MAP:
        return FEE_TYPE_MAP[fee_type]
    for tag in (clob_tags or []):
        tl = tag.lower() if isinstance(tag, str) else " ".join(str(v) for v in tag.values()).lower()
        for cat, kws in TAG_CATS.items():
            if any(kw in tl for kw in kws):
                return cat
    ql = question.lower()
    for cat, kws in TAG_CATS.items():
        if any(kw in ql for kw in kws):
            return cat
    return "unknown"


def hours_in_window(start_s: int, end_s: int) -> list:
    """All UTC hour strings in [start_s − 30min, end_s + 30min]."""
    h = ((start_s - 1800) // 3600) * 3600
    end = ((end_s + 1800) // 3600) * 3600
    result = []
    while h <= end:
        result.append(datetime.fromtimestamp(h, tz=timezone.utc).strftime("%Y-%m-%dT%H"))
        h += 3600
    return result


def hour_fname(h: str) -> str:
    return f"polymarket_orderbook_{h}.parquet"


def find_cached(f: str):
    """Return Path if file exists in rung1 or path2 cache with size > 5 MB, else None."""
    for d in [RUNG1_CACHE, CACHE_DIR]:
        p = d / f
        if p.exists() and p.stat().st_size > 5_000_000:
            return p
    return None


def download_file(f: str) -> bool:
    """Download one file to CACHE_DIR. Returns True on success, False on 404/failure."""
    local = CACHE_DIR / f
    if local.exists() and local.stat().st_size > 5_000_000:
        return True
    url = f"{PMXT_BASE}/{f}"
    for attempt in range(3):
        try:
            t0 = time.time()
            last_t = [t0]
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as resp:
                tot = int(resp.headers.get("Content-Length", 0))
                dl = 0
                with open(local, "wb") as out:
                    while True:
                        chunk = resp.read(1 << 18)
                        if not chunk:
                            break
                        out.write(chunk)
                        dl += len(chunk)
                        if time.time() - last_t[0] > 4:
                            last_t[0] = time.time()
                            pct = f"{dl/tot*100:.0f}%" if tot else f"{dl/1e6:.0f}MB"
                            print(f"\r    {f}: {pct}", end="", flush=True)
            sz = local.stat().st_size
            print(f"\r    {f}: {sz/1e6:.0f} MB ({sz/max(0.001, time.time()-t0)/1e6:.1f} MB/s)            ")
            return True
        except urllib.error.HTTPError as e:
            if local.exists():
                local.unlink()
            if e.code == 404:
                return False
            print(f"\r    {f}: HTTP {e.code} (attempt {attempt+1}/3)")
        except Exception as e:
            if local.exists():
                local.unlink()
            print(f"\r    {f}: {type(e).__name__}: {str(e)[:60]} (attempt {attempt+1}/3)")
        if attempt < 2:
            time.sleep(2 ** attempt)
    return False


def prepare_ob_df(df: pl.DataFrame) -> pl.DataFrame:
    """Decode market binary→str, decimal→float, timestamp→epoch ms."""
    mtype = str(df.schema.get("market", ""))
    if "Binary" in mtype or "binary" in mtype:
        df = df.with_columns(
            pl.col("market").map_elements(
                lambda b: b.decode("ascii") if isinstance(b, (bytes, bytearray)) else str(b),
                return_dtype=pl.Utf8,
            ).alias("market_str")
        )
    else:
        df = df.with_columns(pl.col("market").cast(pl.Utf8).alias("market_str"))
    for col in ["best_ask", "best_bid", "price", "size"]:
        if col in df.schema and "Decimal" in str(df.schema[col]):
            df = df.with_columns(pl.col(col).cast(pl.Float64))
    if "timestamp_received" in df.schema:
        df = df.with_columns(
            pl.col("timestamp_received").dt.epoch(time_unit="ms").alias("ts_ms")
        )
    return df


def _flush_events(buf: dict, events_dir: Path):
    """Merge buffer into on-disk per-market parquet files, then clear buffer in-place."""
    for cid, dfs in list(buf.items()):
        if not dfs:
            continue
        ev_path = events_dir / f"{cid}.parquet"
        if ev_path.exists():
            dfs = [pl.read_parquet(ev_path)] + dfs
        merged = (
            pl.concat(dfs)
            .sort("ts_ms")
            .unique(subset=["ts_ms"], keep="first")
            .sort("ts_ms")
        )
        merged.write_parquet(ev_path)
    buf.clear()


def _r(v, d=6):
    if v is None:
        return None
    if isinstance(v, float) and (v != v or abs(v) == float("inf")):
        return None
    return round(float(v), d)


# ══════════════════════════════════════════════════════════════════════════════
# Phase 1 — Candidate set + rung1 best_ask + categories
# ══════════════════════════════════════════════════════════════════════════════
print("=" * 60)
print("Phase 1: Building candidate set")
print("=" * 60)

df_all = pl.read_parquet(STAGE2_DIR / "analysis_dataset.parquet")
cands = df_all.filter(
    (pl.col("snapshot_price") >= SNAP_LO) &
    (pl.col("snapshot_price") < SNAP_HI) &
    (pl.col("volume_num") <= VOL_CUTOFF) &
    (pl.col("t_7d_unix") >= ARCHIVE_START_S)
)
N_CAND = len(cands)
print(f"  Candidate markets: {N_CAND}")
print(f"  [volume cutoff = Stage 4 p33, exploratory — not pre-registered]")

# Load rung1 best_ask values (for the "best_ask" strategy baseline)
rung1_ask: dict = {}
if RUNG1_SPREAD.exists():
    df_r1 = pl.read_parquet(RUNG1_SPREAD)
    for row in df_r1.filter(pl.col("best_ask").is_not_null()).iter_rows(named=True):
        rung1_ask[row["condition_id"]] = float(row["best_ask"])
print(f"  Rung 1 best_ask loaded: {len(rung1_ask)} markets")

# Load categories from raw markets.jsonl
cand_cids = set(cands["condition_id"].to_list())
cid_cat: dict = {}
print(f"  Loading categories from raw/markets.jsonl ...")
with open(RAW_DIR / "markets.jsonl") as f_raw:
    for line in f_raw:
        if not line.strip():
            continue
        m = json.loads(line)
        cid = m.get("conditionId", "")
        if cid not in cand_cids:
            continue
        clob = m.get("_clob") or {}
        cid_cat[cid] = detect_category(
            m.get("feeType"),
            clob.get("tags", []) if isinstance(clob, dict) else [],
            m.get("question", ""),
        )
        if len(cid_cat) == len(cand_cids):
            break

print(f"  Categories: {dict(Counter(cid_cat.values()).most_common())}")

cand_rows = cands.to_dicts()
cid_to_tid = {row["condition_id"]: row["favored_token_id"] for row in cand_rows}

cands.write_parquet(PATH2_DIR / "candidate_markets.parquet")
print(f"  Saved {N_CAND} candidates → candidate_markets.parquet")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 2 — Determine needed hourly files
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 2: Computing needed hourly files")
print("=" * 60)

file_to_markets: dict = defaultdict(list)
for row in cand_rows:
    for h in hours_in_window(row["t_7d_unix"], row["closed_time_unix"]):
        file_to_markets[hour_fname(h)].append(row)

all_needed = sorted(file_to_markets.keys())
n_needed = len(all_needed)
print(f"  Unique hourly files: {n_needed}")
print(f"  Date range: {all_needed[0]} → {all_needed[-1]}")
print(f"  Estimated download (uncached): ~{n_needed * 0.25:.0f} GB")

n_r1_cached = sum(1 for f in all_needed
                  if (RUNG1_CACHE / f).exists() and (RUNG1_CACHE / f).stat().st_size > 5_000_000)
n_p2_cached = sum(1 for f in all_needed
                  if (CACHE_DIR / f).exists() and (CACHE_DIR / f).stat().st_size > 5_000_000)
print(f"  Already cached — rung1: {n_r1_cached}  path2: {n_p2_cached}  "
      f"to download: {n_needed - n_r1_cached - n_p2_cached}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 3 — Download + extract per-market event logs + delete
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 3: Extracting per-market event logs (download → extract → delete)")
print("=" * 60)

# Resumability: manifest of fully-processed hourly files
processed_set: set = set()
if PHASE3_MANIFEST.exists():
    processed_set = set(json.loads(PHASE3_MANIFEST.read_text()))
    print(f"  Resuming: {len(processed_set)} files already processed")

remaining = [f for f in all_needed if f not in processed_set]
print(f"  Files to process: {len(remaining)} (of {n_needed})")

# market_events_buf[cid] = list of small DataFrames [ts_ms, best_ask]
# to be merged into per-market parquet files at end of phase
market_events_buf: dict = defaultdict(list)

cids_set = cand_cids
tids_set = set(cid_to_tid.values())
total_events = 0
_probed = False

for i, f in enumerate(remaining):
    markets_here = file_to_markets.get(f, [])
    if not markets_here:
        processed_set.add(f)
        continue

    # Check caches (rung1 first, then path2)
    cached_path = find_cached(f)
    own_dl = False

    if cached_path is None:
        free_gb = shutil.disk_usage(CACHE_DIR).free / 1e9
        if free_gb < 2.0:
            _flush_events(market_events_buf, EVENTS_DIR)
            PHASE3_MANIFEST.write_text(json.dumps(sorted(processed_set)))
            raise SystemExit(f"Disk too low ({free_gb:.1f} GB free). Free space and re-run.")
        ok = download_file(f)
        if not ok:
            # 404 = archive gap = zero events this hour; treat as processed
            processed_set.add(f)
            continue
        cached_path = CACHE_DIR / f
        own_dl = True

    try:
        df_ob = pl.read_parquet(
            cached_path,
            columns=["timestamp_received", "market", "asset_id", "event_type", "best_ask"],
        )
    except Exception as e:
        print(f"  ERROR reading {f}: {e}")
        if own_dl and cached_path.exists():
            cached_path.unlink()
        continue

    df_ob = prepare_ob_df(df_ob)

    # Schema probe on first file
    if not _probed:
        _probed = True
        sample = df_ob.head(500)
        print(f"\n── Schema probe ({f}) ──")
        print(f"  market_str sample: {sample['market_str'].head(2).to_list()}")
        print(f"  best_ask dtype: {sample.schema.get('best_ask')}  "
              f"ts_ms dtype: {sample.schema.get('ts_ms')}")
        print(f"  event_types: {sample['event_type'].unique().to_list()}")
        # Verify condition_id join on a known market
        for row in markets_here[:5]:
            chk = sample.filter(pl.col("market_str") == row["condition_id"])
            if len(chk) > 0:
                match = "✓" if row["favored_token_id"] in chk["asset_id"].to_list() else "⚠ token mismatch"
                print(f"  Join probe: {row['condition_id'][:24]}… → {len(chk)} rows  {match}")
                break

    # Filter: only price_change events with best_ask for our markets
    df_ob = df_ob.filter(
        pl.col("market_str").is_in(list(cids_set)) &
        pl.col("asset_id").is_in(list(tids_set)) &
        (pl.col("event_type") == "price_change") &
        pl.col("best_ask").is_not_null()
    )

    n_ev = len(df_ob)
    if n_ev > 0:
        total_events += n_ev
        for cid in df_ob["market_str"].unique().to_list():
            tid = cid_to_tid.get(cid)
            if tid is None:
                continue
            mdf = df_ob.filter(
                (pl.col("market_str") == cid) &
                (pl.col("asset_id") == tid)
            ).select(["ts_ms", "best_ask"])
            if len(mdf) > 0:
                market_events_buf[cid].append(mdf)
        print(f"  {f}: {df_ob['market_str'].n_unique()} mkts, {n_ev:,} ev", flush=True)

    # Delete only our own downloads (preserve rung1 cache if anything left)
    if own_dl and cached_path.exists():
        cached_path.unlink()

    processed_set.add(f)

    # Persist events + manifest every 25 files (prevents data loss on crash)
    if (i + 1) % 25 == 0 or (i + 1) == len(remaining):
        _flush_events(market_events_buf, EVENTS_DIR)
        PHASE3_MANIFEST.write_text(json.dumps(sorted(processed_set)))
        free_gb = shutil.disk_usage(CACHE_DIR).free / 1e9
        n_ev_files = sum(1 for _ in EVENTS_DIR.glob("*.parquet"))
        print(f"  [{i+1}/{len(remaining)}] mkts_with_events={n_ev_files}  "
              f"events={total_events:,}  disk_free={free_gb:.1f} GB", flush=True)

PHASE3_MANIFEST.write_text(json.dumps(sorted(processed_set)))
_flush_events(market_events_buf, EVENTS_DIR)  # flush any remainder not caught by last checkpoint

n_ev_files = sum(1 for _ in EVENTS_DIR.glob("*.parquet"))
print(f"  {n_ev_files} per-market event files written")
print(f"  Total events extracted: {total_events:,}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 4 — Replay simulation (all 5 strategies against per-market logs)
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 4: Running replay simulation")
print("=" * 60)

results = []
n_no_events = 0

for idx, row in enumerate(cand_rows):
    cid      = row["condition_id"]
    t7d_ms   = row["t_7d_unix"] * 1000
    close_ms = row["closed_time_unix"] * 1000
    cat      = cid_cat.get(cid, "unknown")
    fee_rate = CATEGORY_FEES.get(cat, 0.04)
    sp       = row["snapshot_price"]
    r1_ask   = rung1_ask.get(cid)

    p_limits = {
        "print_price":     sp,
        "print_plus_0.5c": sp + 0.005,
        "print_plus_1c":   sp + 0.01,
        "print_plus_2c":   sp + 0.02,
        "best_ask":        r1_ask,
    }

    # Load per-market event log (price_change events in holding window)
    ev_path = EVENTS_DIR / f"{cid}.parquet"
    if ev_path.exists():
        ev = pl.read_parquet(ev_path)
        window = ev.filter(
            (pl.col("ts_ms") >= t7d_ms) &
            (pl.col("ts_ms") <= close_ms)
        )
    else:
        # No events extracted for this market during Phase 3
        window = pl.DataFrame(
            {"ts_ms": [], "best_ask": []},
            schema={"ts_ms": pl.Int64, "best_ask": pl.Float64},
        )
        n_no_events += 1

    for strat in STRAT_NAMES:
        p_lim = p_limits[strat]
        if p_lim is None:
            continue  # skip best_ask strategy if rung1 had no data

        # Replay: first event in window where best_ask ≤ p_lim
        fills = window.filter(pl.col("best_ask") <= p_lim)

        if len(fills) > 0:
            first = fills.sort("ts_ms").head(1)
            fill_ts_ms = int(first["ts_ms"][0])
            tth_h      = (fill_ts_ms - t7d_ms) / 3_600_000
            fee_amt    = fee_rate * (1.0 - p_lim)
            won        = bool(row["favored_won"])
            gross      = (1.0 - p_lim) if won else (0.0 - p_lim)
            net        = gross - fee_amt
            results.append({
                "condition_id":        cid,
                "P_limit_strategy":    strat,
                "P_limit_value":       p_lim,
                "filled":              True,
                "fill_timestamp_s":    fill_ts_ms / 1000,
                "time_to_fill_hours":  tth_h,
                "entry_cost":          p_lim,
                "favored_won":         won,
                "gross_pnl_per_share": gross,
                "fee":                 fee_amt,
                "net_pnl_per_share":   net,
                "category":            cat,
                "print_price":         sp,
                "best_ask_at_t7d":     r1_ask,
                "volume_num":          row["volume_num"],
            })
        else:
            results.append({
                "condition_id":        cid,
                "P_limit_strategy":    strat,
                "P_limit_value":       p_lim,
                "filled":              False,
                "fill_timestamp_s":    None,
                "time_to_fill_hours":  None,
                "entry_cost":          None,
                "favored_won":         bool(row["favored_won"]),
                "gross_pnl_per_share": None,
                "fee":                 None,
                "net_pnl_per_share":   None,
                "category":            cat,
                "print_price":         sp,
                "best_ask_at_t7d":     r1_ask,
                "volume_num":          row["volume_num"],
            })

    if (idx + 1) % 50 == 0:
        print(f"  [{idx+1}/{N_CAND}] replayed", flush=True)

df_results = pl.DataFrame(results)
df_results.write_parquet(PATH2_DIR / "replay_results.parquet")
print(f"  {len(df_results):,} (market, strategy) results → replay_results.parquet")
print(f"  Markets with no event log in window: {n_no_events}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 5 — Aggregate by strategy
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 5: Aggregating results by strategy")
print("=" * 60)

strategy_results = []

for strat in STRAT_NAMES:
    sdf = df_results.filter(pl.col("P_limit_strategy") == strat)
    if len(sdf) == 0:
        continue

    n_att = len(sdf)
    filled = sdf.filter(pl.col("filled"))
    n_fil  = len(filled)
    frate  = n_fil / n_att if n_att > 0 else 0.0

    if n_fil > 0:
        tth_vals = [v for v in filled["time_to_fill_hours"].to_list() if v is not None]
        med_tth  = float(np.median(tth_vals)) if tth_vals else float("nan")
        m_entry  = float(np.mean(filled["entry_cost"].to_list()))
        wr_fill  = sum(filled["favored_won"].to_list()) / n_fil
        m_gross  = float(np.mean(filled["gross_pnl_per_share"].to_list()))
        m_fee    = float(np.mean(filled["fee"].to_list()))
        m_net    = float(np.mean(filled["net_pnl_per_share"].to_list()))
        ev_att   = frate * m_net
    else:
        med_tth = m_entry = wr_fill = m_gross = m_fee = m_net = float("nan")
        ev_att = 0.0

    sr = {
        "strategy":                    strat,
        "n_attempted":                 n_att,
        "n_filled":                    n_fil,
        "fill_rate":                   frate,
        "median_time_to_fill_hours":   med_tth,
        "mean_entry_cost":             m_entry,
        "win_rate_among_filled":       wr_fill,
        "mean_gross_pnl_per_share":    m_gross,
        "mean_fee_per_share":          m_fee,
        "mean_net_pnl_per_share":      m_net,
        "expected_value_per_attempt":  ev_att,
    }
    strategy_results.append(sr)

    ev_c   = ev_att * 100
    net_c  = m_net * 100
    print(f"  {strat:20s}: n={n_att} fill={frate:.1%} "
          f"tth_med={med_tth:.0f}h net/fill={net_c:.2f}¢ ev/att={ev_c:.2f}¢")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 6 — Verdict
# ══════════════════════════════════════════════════════════════════════════════
non_ask   = [s for s in strategy_results if s["strategy"] != "best_ask"]
best_ev   = max((s["expected_value_per_attempt"] for s in non_ask), default=0.0)
best_fill = max((s["fill_rate"] for s in non_ask), default=0.0)

if N_CAND < 100:
    verdict = "UNDERPOWERED"
elif best_ev > 0.01 and best_fill > 0.25:
    verdict = "MAKER EDGE CONFIRMED"
elif best_ev > 0.005 or (0 < best_ev <= 0.005 and best_fill > 0.15):
    verdict = "MAKER EDGE MARGINAL"
else:
    verdict = "MAKER EDGE FAILS"

print(f"\n  VERDICT: {verdict}")
print(f"  Best EV/attempt (non-ask): {best_ev*100:.2f}¢  best fill rate: {best_fill:.1%}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 7 — Charts
# ══════════════════════════════════════════════════════════════════════════════
print("\n── Generating charts ──")

labels     = [STRAT_LABELS.get(s["strategy"], s["strategy"]) for s in strategy_results]
fill_rates = [s["fill_rate"] for s in strategy_results]
ev_vals_c  = [s["expected_value_per_attempt"] * 100 for s in strategy_results]
n_strats   = len(strategy_results)


def wm(fig):
    fig.text(0.5, 0.003, LABEL, ha="center", fontsize=6, color="#999", style="italic")


# Chart 1: fill rate by limit price
fig, ax = plt.subplots(figsize=(8, 5))
bar_colors = ["steelblue"] * (n_strats - 1) + ["gray"]
bars = ax.bar(labels, fill_rates, color=bar_colors, width=0.55, zorder=3)
for bar, v in zip(bars, fill_rates):
    ax.text(bar.get_x() + bar.get_width() / 2, v + 0.008, f"{v:.1%}",
            ha="center", va="bottom", fontsize=11, fontweight="bold")
ax.axhline(0.25, color="orange", lw=1.5, ls="--", label="25% (confirmed threshold)")
ax.axhline(0.15, color="tomato", lw=1.2, ls=":",  label="15% (marginal threshold)")
ax.set_ylabel("Fill rate", fontsize=11)
ax.set_ylim(0, min(1.12, max(fill_rates + [0.3]) * 1.3))
ax.set_title(f"Path 2 — Fill Rate by Limit Price\nN={N_CAND} candidates  |  {LABEL}", fontsize=9)
ax.legend(fontsize=9)
ax.grid(axis="y", alpha=0.3, lw=0.5, zorder=1)
wm(fig)
fig.tight_layout()
fig.savefig(PATH2_DIR / "fill_rate_by_limit.png", dpi=150, bbox_inches="tight")
fig.savefig(PATH2_DIR / "fill_rate_by_limit.svg", bbox_inches="tight")
plt.close(fig)
print("  fill_rate_by_limit.png saved")

# Chart 2: EV per attempt
fig, ax = plt.subplots(figsize=(8, 5))
ev_colors = ["mediumseagreen" if v > 0 else "tomato" for v in ev_vals_c[:n_strats-1]] + ["gray"]
bars = ax.bar(labels, ev_vals_c, color=ev_colors, width=0.55, zorder=3)
for bar, v in zip(bars, ev_vals_c):
    offset = 0.02 if v >= 0 else -0.02
    ax.text(bar.get_x() + bar.get_width() / 2, v + offset, f"{v:.2f}¢",
            ha="center", va="bottom" if v >= 0 else "top", fontsize=11, fontweight="bold")
ax.axhline(1.0, color="gold",   lw=1.5, ls="--", label="1¢ (confirmed threshold)")
ax.axhline(0.5, color="orange", lw=1.2, ls=":",  label="0.5¢ (marginal threshold)")
ax.axhline(0,   color="k",      lw=1.0)
ax.set_ylabel("Expected value per attempt (¢)", fontsize=11)
ax.set_title(f"Path 2 — EV per Attempt by Limit Price\nN={N_CAND} candidates  |  {LABEL}", fontsize=9)
ax.legend(fontsize=9)
ax.grid(axis="y", alpha=0.3, lw=0.5, zorder=1)
wm(fig)
fig.tight_layout()
fig.savefig(PATH2_DIR / "net_edge_by_limit.png", dpi=150, bbox_inches="tight")
fig.savefig(PATH2_DIR / "net_edge_by_limit.svg", bbox_inches="tight")
plt.close(fig)
print("  net_edge_by_limit.png saved")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 8 — replay_summary.json
# ══════════════════════════════════════════════════════════════════════════════
close_times = sorted(row["closed_time_unix"] for row in cand_rows)
ct_lo = datetime.fromtimestamp(close_times[0],  tz=timezone.utc).strftime("%Y-%m-%dT%H:%M UTC")
ct_hi = datetime.fromtimestamp(close_times[-1], tz=timezone.utc).strftime("%Y-%m-%dT%H:%M UTC")

summary = {
    "label":                      LABEL,
    "n_candidate_markets":        N_CAND,
    "archive_coverage_window":    "2026-04-13T19 UTC onward",
    "candidate_closedtime_range": [ct_lo, ct_hi],
    "results_by_strategy": [
        {k: _r(v) if isinstance(v, float) else v for k, v in sr.items()}
        for sr in strategy_results
    ],
    "verdict": verdict,
}
(PATH2_DIR / "replay_summary.json").write_text(json.dumps(summary, indent=2))
print("  replay_summary.json saved")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 9 — PATH2_FINDINGS.md
# ══════════════════════════════════════════════════════════════════════════════
strat_label_inline = {
    "print_price":     "Print price (limit at print)",
    "print_plus_0.5c": "Print + 0.5¢",
    "print_plus_1c":   "Print + 1¢",
    "print_plus_2c":   "Print + 2¢",
    "best_ask":        "Best ask (taker baseline)",
}

table_rows = []
for sr in strategy_results:
    lbl    = strat_label_inline.get(sr["strategy"], sr["strategy"])
    fr     = f"{sr['fill_rate']:.1%}"
    wr     = f"{sr['win_rate_among_filled']:.1%}" if sr['win_rate_among_filled'] == sr['win_rate_among_filled'] else "—"
    net_c  = f"{sr['mean_net_pnl_per_share']*100:.2f}¢" if sr['mean_net_pnl_per_share'] == sr['mean_net_pnl_per_share'] else "—"
    ev_c   = f"{sr['expected_value_per_attempt']*100:.2f}¢"
    table_rows.append(f"| {lbl} | {fr} | {wr} | {net_c} | {ev_c} |")

# Best non-ask strategy info
best_strat = max(non_ask, key=lambda s: s["expected_value_per_attempt"]) if non_ask else {}
best_name  = best_strat.get("strategy", "—")
best_ev_c  = best_strat.get("expected_value_per_attempt", 0.0) * 100
best_fr    = best_strat.get("fill_rate", 0.0)
best_tth   = best_strat.get("median_time_to_fill_hours", float("nan"))
best_lbl   = strat_label_inline.get(best_name, best_name)

if best_ev_c > 1.0:
    threshold_comment = "This **exceeds** the 1¢ tradeability threshold."
elif best_ev_c > 0.5:
    threshold_comment = "This is above the 0.5¢ marginal threshold but below the 1¢ confirmed threshold."
elif best_ev_c > 0:
    threshold_comment = "This is below the 0.5¢ marginal threshold — positive but very thin."
else:
    threshold_comment = "This is at or below zero — the strategy does not generate positive EV in replay."

headline = (
    f"The highest EV-per-attempt among maker strategies is **{best_lbl}** at "
    f"**{best_ev_c:.2f}¢ per attempt** (fill rate {best_fr:.1%}). {threshold_comment}"
)

tth_valid = best_tth == best_tth  # not NaN
tth_para = (
    f"Among filled orders for **{best_lbl}**, median time-to-fill was "
    f"**{best_tth:.1f} hours** ({best_tth/24:.1f} days). "
    + ("Most fills arrive within the first 24 hours — capital is not committed for the full window."
       if tth_valid and best_tth < 24 else
       f"Fills take a meaningful fraction of the 7-day window, meaning capital would be tied up "
       f"for up to {best_tth/24:.1f} days on average before resolution."
       if tth_valid else
       "No fills were recorded.")
) if best_fr > 0 else "No fills were recorded for this strategy."

verdict_body = {
    "MAKER EDGE CONFIRMED": (
        f"Limit orders near the print price fill frequently enough that the maker-side edge survives "
        f"in event-driven replay. EV-per-attempt > 1¢ and fill rate > 25%. Forward paper trading is "
        f"the logical next validation step."
    ),
    "MAKER EDGE MARGINAL": (
        f"The maker-side edge is present in replay but thin (0.5–1¢ EV, or fill rate 15–25%). "
        f"Queue position effects in live trading would likely reduce fill rates further. "
        f"Directionally positive but below the threshold for high-confidence forward testing."
    ),
    "MAKER EDGE FAILS": (
        f"No maker strategy produces EV > 0.5¢ or fill rate > 15% in replay. Low-volume markets "
        f"in this range do not trade through typical limit price levels during the 7-day window "
        f"with sufficient frequency to generate positive expected value. "
        f"The taker path (Rung 1, net ~0.75¢) remains the best identified entry mechanism, "
        f"but it is below the tradeability threshold."
    ),
    "UNDERPOWERED": (
        f"With N={N_CAND} candidates, the analysis is underpowered. Any estimates are "
        f"directional only and should not be acted on regardless of sign."
    ),
}.get(verdict, "")

md = f"""# Path 2 — Maker-Side Edge via Event Replay

> {LABEL}
> Does not model queue position, market impact, or competition with other traders.

## Setup

{N_CAND} candidate markets: snapshot price 92–98¢, lifetime volume ≤ ${VOL_CUTOFF:,},
T-7d ≥ 2026-04-13T19 UTC. Closing times: {ct_lo} → {ct_hi}.

At T-7d, a limit buy is simulated on the favored token at five price levels.
The order fills if the CLOB best ask drops to ≤ the limit price at any point during
the 7-day holding window. Fill price = limit price (conservative; no price improvement).
When filled, the position resolves with the market outcome.

## Results table

| P_limit | Fill rate | Win rate (filled) | Mean net P&L (filled) | EV per attempt |
|---|---|---|---|---|
{chr(10).join(table_rows)}

*EV per attempt = fill rate × mean net P&L per fill. Unfilled positions have zero P&L.*

## Headline

{headline}

## Time-to-fill distribution

{tth_para}

## Critical limitations

This is event-driven backtesting, not forward paper trading. Three things it does not capture:

1. **Queue position.** A simulated limit buy fills the moment the ask touches the limit price.
   In live trading, resting orders at the same price are served in time priority — your fill
   rate would be lower if any other bids are already resting at that level.

2. **Market impact.** Your bid was not actually in the historical book. Its presence might
   shift ask prices (sellers may fill sooner if they see resting demand, or hold out longer).

3. **Competition.** These results assume you are the only trader running this strategy.
   Real competition for fills in low-volume markets would reduce fill rates further.

## Verdict

**{verdict}**

{verdict_body}

## Caveats

- Volume cutoff (${VOL_CUTOFF:,}) is from Stage 4 exploratory analysis, not pre-registered.
- Archive coverage limits this to markets closing after ~2026-04-20.
- Fill simulation assumes instantaneous execution at P_limit once the ask touches it.
  Partial fills and queue depth are not modeled.
"""

(PATH2_DIR / "PATH2_FINDINGS.md").write_text(md)
print("  PATH2_FINDINGS.md saved")


# ── Final summary ──────────────────────────────────────────────────────────────
best_ev_line = f"{best_ev_c:.2f}¢ ({best_lbl})"
print(f"""
╔══════════════════════════════════════════════════════════════════╗
║  PATH 2 COMPLETE                                                 ║
║  Verdict:         {verdict:<44s}║
║  N candidates:    {N_CAND:<44,}║
║  Best EV/attempt: {best_ev_line:<44s}║
║  Best fill rate:  {f"{best_fr:.1%}":<44s}║
╚══════════════════════════════════════════════════════════════════╝
""")
