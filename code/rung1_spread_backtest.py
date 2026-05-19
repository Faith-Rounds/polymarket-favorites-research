#!/usr/bin/env python3
"""
Rung 1 — Spread-Adjusted Backtest (exploratory; not pre-registered).

Replaces print prices with real bid/ask from the pmxt v2 orderbook archive
and recomputes the edge for the Stage 4 low-volume 92–98¢ candidate set.

Requires: r2v2.pmxt.dev accessible (VPN if your network filters it).
Resumable: files already in orderbook_cache/ are skipped.
"""

import json
import os
import time
import socket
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
from statsmodels.stats.proportion import proportion_confint

# ── Paths ──────────────────────────────────────────────────────────────────────
PIPELINE_DIR = Path(__file__).parent
RUNG1_DIR    = PIPELINE_DIR / "rung1_spread_backtest"
CACHE_DIR    = RUNG1_DIR / "orderbook_cache"
STAGE2_DIR   = PIPELINE_DIR / "stage2"
RAW_DIR      = PIPELINE_DIR / "raw"

RUNG1_DIR.mkdir(exist_ok=True)
CACHE_DIR.mkdir(exist_ok=True)

# ── Constants ──────────────────────────────────────────────────────────────────
LABEL            = "EXPLORATORY — NOT PRE-REGISTERED"
PMXT_BASE        = "https://r2v2.pmxt.dev"
ARCHIVE_START_DT = datetime(2026, 4, 13, 19, 0, 0, tzinfo=timezone.utc)
ARCHIVE_START_S  = int(ARCHIVE_START_DT.timestamp())

# Stage 4 candidate definition (flagged as exploratory)
SNAP_LO, SNAP_HI = 0.92, 0.98
VOL_CUTOFF       = 4570   # Stage 4 p33 volume cutoff — not pre-registered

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


# ── Helpers ────────────────────────────────────────────────────────────────────

def detect_category(fee_type, clob_tags: list, question: str) -> str:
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


def hour_filenames(t7d_s: int) -> list:
    """3-hour window of pmxt filenames around t7d_s (second-resolution epoch)."""
    base = (t7d_s // 3600) * 3600
    return [
        f"polymarket_orderbook_"
        f"{datetime.fromtimestamp(base + d*3600, tz=timezone.utc).strftime('%Y-%m-%dT%H')}.parquet"
        for d in [-1, 0, 1]
    ]


UA = "curl/8.4.0"   # Cloudflare blocks Python-urllib default UA


def check_pmxt_reachable() -> tuple:
    """HTTPS probe to r2v2.pmxt.dev. Returns (reachable: bool, detail: str)."""
    try:
        req = urllib.request.Request(
            f"{PMXT_BASE}/polymarket_orderbook_2026-04-14T00.parquet",
            headers={"Range": "bytes=0-1023", "User-Agent": UA},
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read(1)
        return True, "ok"
    except urllib.error.HTTPError as e:
        if e.code in (200, 206, 416):
            return True, "ok"
        return False, f"HTTP {e.code}"
    except Exception as e:
        return False, str(e)


def download_file(fname: str, max_retries: int = 3) -> tuple:
    """Download one pmxt file to CACHE_DIR. Returns (success, new_bytes_downloaded)."""
    local = CACHE_DIR / fname
    if local.exists() and local.stat().st_size > 5_000_000:
        return True, 0   # cached

    if local.exists():
        local.unlink()   # remove truncated stub

    url = f"{PMXT_BASE}/{fname}"
    for attempt in range(max_retries):
        try:
            t0 = time.time()
            last_print = [t0]
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as resp:
                total_size = int(resp.headers.get("Content-Length", 0))
                downloaded = 0
                with open(local, "wb") as fout:
                    while True:
                        chunk = resp.read(1 << 18)   # 256 KB
                        if not chunk:
                            break
                        fout.write(chunk)
                        downloaded += len(chunk)
                        now = time.time()
                        if now - last_print[0] > 4:
                            last_print[0] = now
                            mb = downloaded / 1e6
                            if total_size > 0:
                                pct = min(100, downloaded / total_size * 100)
                                print(f"\r    {fname}: {pct:.0f}% ({mb:.0f} MB)", end="", flush=True)
                            else:
                                print(f"\r    {fname}: {mb:.0f} MB", end="", flush=True)
            sz = local.stat().st_size
            print(f"\r    {fname}: {sz/1e6:.0f} MB ({sz/max(0.001,time.time()-t0)/1e6:.1f} MB/s)                    ")
            return True, sz
        except urllib.error.HTTPError as e:
            if local.exists():
                local.unlink()
            if e.code == 404:
                print(f"\r    {fname}: 404 — archive gap")
                return False, 0
            print(f"\r    {fname}: HTTP {e.code} (attempt {attempt+1}/{max_retries})")
        except Exception as e:
            if local.exists():
                local.unlink()
            print(f"\r    {fname}: {type(e).__name__}: {str(e)[:50]} (attempt {attempt+1}/{max_retries})")
        if attempt < max_retries - 1:
            time.sleep(2 ** attempt)
    return False, 0


def prepare_ob_df(df: pl.DataFrame) -> pl.DataFrame:
    """Cast market (fixed_size_binary[66]) to Utf8, decimals to Float64, ts to epoch ms."""
    # market column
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

    # decimal → float
    for col in ["best_ask", "best_bid", "price", "size"]:
        if col in df.schema and "Decimal" in str(df.schema[col]):
            df = df.with_columns(pl.col(col).cast(pl.Float64))

    # timestamp → epoch ms integer
    if "timestamp_received" in df.schema:
        df = df.with_columns(
            pl.col("timestamp_received").dt.epoch(time_unit="ms").alias("ts_ms")
        )
    return df


# ══════════════════════════════════════════════════════════════════════════════
# Phase 0 — Connectivity check
# ══════════════════════════════════════════════════════════════════════════════
print("Checking pmxt archive connectivity ...")
reachable, detail = check_pmxt_reachable()
if not reachable:
    print(f"""
╔══════════════════════════════════════════════════════════════════╗
║  NETWORK BLOCK: r2v2.pmxt.dev is not reachable.                 ║
║  Detail: {detail:<55s}║
║                                                                  ║
║  Your network uses a transparent TLS proxy that intercepts       ║
║  connections to this domain before the TLS handshake completes.  ║
║                                                                  ║
║  To run this script, use one of:                                 ║
║    1. A VPN (routes around the proxy)                            ║
║    2. A mobile hotspot                                           ║
║    3. A remote machine without the filter                        ║
║    4. Pre-download the files listed in                           ║
║       rung1_spread_backtest/NEEDED_FILES.txt                     ║
║       and place them in rung1_spread_backtest/orderbook_cache/   ║
║                                                                  ║
║  The candidate set and file manifest are being written now.      ║
║  Re-run this script once the files are in cache.                 ║
╚══════════════════════════════════════════════════════════════════╝
""")
    # Fall through: still build candidate set and write manifest
    SKIP_DOWNLOAD = True
else:
    print(f"  OK — {detail}")
    SKIP_DOWNLOAD = False


# ══════════════════════════════════════════════════════════════════════════════
# Phase 1 — Candidate set
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 1: Building candidate set")
print("=" * 60)

df_all = pl.read_parquet(STAGE2_DIR / "analysis_dataset.parquet")
print(f"  Stage 2 dataset: {len(df_all):,} rows")

cands_all = df_all.filter(
    (pl.col("snapshot_price") >= SNAP_LO) &
    (pl.col("snapshot_price") < SNAP_HI) &
    (pl.col("volume_num") <= VOL_CUTOFF)
)
N_CAND_ALL = len(cands_all)
print(f"  Candidates (92–98¢, vol≤${VOL_CUTOFF:,}): {N_CAND_ALL:,}")
print(f"  [volume cutoff = Stage 4 p33, exploratory — not pre-registered]")

usable    = cands_all.filter(pl.col("t_7d_unix") >= ARCHIVE_START_S)
out_of_cov = cands_all.filter(pl.col("t_7d_unix") < ARCHIVE_START_S)
N_USABLE  = len(usable)
N_OUT_COV = len(out_of_cov)

print(f"  Usable (T-7d ≥ {ARCHIVE_START_DT.strftime('%Y-%m-%dT%H:%M')} UTC): {N_USABLE:,}")
print(f"  Out of archive coverage: {N_OUT_COV:,}")
if N_USABLE < 40:
    print(f"  🚨 SEVERELY UNDERPOWERED: {N_USABLE} markets")
elif N_USABLE < 80:
    print(f"  ⚠️  UNDERPOWERED: {N_USABLE} markets — results are directional only")

usable.write_parquet(RUNG1_DIR / "candidate_markets.parquet")
print(f"  Saved {N_USABLE:,} usable candidates → candidate_markets.parquet")


# Phase 1b: categories
print("\nLoading categories for candidate markets ...")
cand_cids = set(usable["condition_id"].to_list())
cid_meta: dict = {}
with open(RAW_DIR / "markets.jsonl") as f:
    for line in f:
        if not line.strip():
            continue
        m = json.loads(line)
        cid = m.get("conditionId", "")
        if cid not in cand_cids:
            continue
        clob = m.get("_clob") or {}
        cid_meta[cid] = {
            "fee_type":  m.get("feeType"),
            "clob_tags": clob.get("tags", []) if isinstance(clob, dict) else [],
            "question":  m.get("question", ""),
        }

cid_cat = {
    cid: detect_category(
        cid_meta.get(cid, {}).get("fee_type"),
        cid_meta.get(cid, {}).get("clob_tags", []),
        cid_meta.get(cid, {}).get("question", ""),
    )
    for cid in cand_cids
}
print(f"  Categories: {dict(Counter(cid_cat.values()).most_common())}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 2 — Needed files
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 2: Computing needed hourly files")
print("=" * 60)

usable_rows = usable.to_dicts()
file_to_markets: dict = defaultdict(list)
needed_files: set = set()

for row in usable_rows:
    for fname in hour_filenames(row["t_7d_unix"]):
        needed_files.add(fname)
        file_to_markets[fname].append(row)

needed_sorted = sorted(needed_files)
est_gb = len(needed_files) * 0.200
print(f"  {len(needed_files)} unique hourly files needed (~{est_gb:.0f} GB estimated)")
print(f"  Date range: {needed_sorted[0]} → {needed_sorted[-1]}")

# Write manifest so user can pre-download if needed
manifest_lines = [
    "# pmxt v2 files needed for Rung 1 spread backtest",
    f"# {len(needed_files)} files — download from https://r2v2.pmxt.dev/<filename>",
    f"# Place in: {CACHE_DIR.relative_to(PIPELINE_DIR)}",
    "",
]
manifest_lines += [f"https://r2v2.pmxt.dev/{f}" for f in needed_sorted]
(RUNG1_DIR / "NEEDED_FILES.txt").write_text("\n".join(manifest_lines))
print(f"  File manifest → NEEDED_FILES.txt")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 3 — Stream: per-file download → process → delete
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 3: Stream download → process → delete")
print("=" * 60)

ob_results: dict = {}        # cid -> {best_ask, best_bid, event_type, gap_s, source_file}
book_depth_data: list = []   # for liquidity depth check
not_found: set = set()
_probed = {"done": False}


def process_ob_file(fname: str, delete_after: bool = True) -> int:
    """Read one orderbook file, extract results for our markets, then delete if requested."""
    local = CACHE_DIR / fname
    markets_for_file = file_to_markets.get(fname, [])
    if not markets_for_file:
        if delete_after and local.exists():
            local.unlink()
        return 0

    cids_here = set(m["condition_id"] for m in markets_for_file)
    tids_here = set(m["favored_token_id"] for m in markets_for_file)

    try:
        df_ob = pl.read_parquet(
            local,
            columns=["timestamp_received", "market", "asset_id",
                     "event_type", "best_bid", "best_ask", "bids", "asks"],
        )
    except Exception as e:
        print(f"  ERROR reading {fname}: {e}")
        if delete_after and local.exists():
            local.unlink()
        return 0

    df_ob = prepare_ob_df(df_ob)

    # Schema probe on the first file processed
    if not _probed["done"]:
        _probed["done"] = True
        sample = df_ob.head(500)
        print(f"\n── Schema probe ({fname}) ──")
        print(f"  market_str sample: {sample['market_str'].head(2).to_list()}")
        print(f"  asset_id dtype:    {sample.schema.get('asset_id')}")
        print(f"  best_ask dtype:    {sample.schema.get('best_ask')}")
        print(f"  event_types:       {sample['event_type'].unique().to_list()}")
        for m in markets_for_file[:10]:
            chk = sample.filter(pl.col("market_str") == m["condition_id"])
            if len(chk) > 0:
                cid = m["condition_id"]
                print(f"  Probe market {cid[:22]}…: {len(chk)} rows")
                flag = "✓" if m["favored_token_id"] in chk["asset_id"].to_list() else "⚠"
                print(f"    {flag} favored_token_id {'found' if flag=='✓' else 'NOT found'}")
                break

    df_ob = df_ob.filter(
        pl.col("market_str").is_in(list(cids_here)) &
        pl.col("asset_id").is_in(list(tids_here))
    )
    n_rows = len(df_ob)
    if n_rows > 0:
        print(f"  {fname}: {df_ob['market_str'].n_unique()} markets, {n_rows:,} rows", flush=True)

    if delete_after and local.exists():
        local.unlink()

    for m in markets_for_file:
        cid    = m["condition_id"]
        tid    = m["favored_token_id"]
        t7d_ms = m["t_7d_unix"] * 1000

        mdf = df_ob.filter(
            (pl.col("market_str") == cid) &
            (pl.col("asset_id")   == tid) &
            (pl.col("ts_ms")      <= t7d_ms)
        )
        if len(mdf) == 0:
            continue

        pc = mdf.filter(
            (pl.col("event_type") == "price_change") &
            pl.col("best_ask").is_not_null()
        )
        if len(pc) > 0:
            last  = pc.sort("ts_ms").tail(1)
            gap_s = (t7d_ms - int(last["ts_ms"][0])) / 1000
            prev  = ob_results.get(cid)
            if prev is None or gap_s < prev["gap_s"]:
                ba = last["best_ask"][0]
                bb = last["best_bid"][0]
                ob_results[cid] = {
                    "best_ask":    float(ba) if ba is not None else None,
                    "best_bid":    float(bb) if bb is not None else None,
                    "event_type":  "price_change",
                    "gap_s":       gap_s,
                    "source_file": fname,
                }

        book = mdf.filter(
            (pl.col("event_type") == "book") &
            pl.col("asks").is_not_null()
        )
        if len(book) > 0:
            last  = book.sort("ts_ms").tail(1)
            gap_s = (t7d_ms - int(last["ts_ms"][0])) / 1000
            try:
                asks_list = json.loads(last["asks"][0] or "[]")
                bids_list = json.loads(last["bids"][0] or "[]")
                if asks_list:
                    ba_book = min(float(a[0]) for a in asks_list)
                    bb_book = max(float(b[0]) for b in bids_list) if bids_list else None
                    book_depth_data.append({
                        "cid": cid, "best_ask": ba_book,
                        "asks_list": asks_list, "gap_s": gap_s,
                    })
                    prev = ob_results.get(cid)
                    if prev is None:
                        ob_results[cid] = {
                            "best_ask":    ba_book,
                            "best_bid":    bb_book,
                            "event_type":  "book",
                            "gap_s":       gap_s,
                            "source_file": fname,
                        }
            except Exception:
                pass

    return n_rows


import shutil as _shutil

# Sequential loop: cached files first (frees ~39 GB), then download remaining.
# Polars is already multi-threaded internally (Rayon), so Python-level parallelism
# causes silent crashes. Sequential is correct here.
cached_files  = [f for f in needed_sorted
                 if (CACHE_DIR / f).exists() and (CACHE_DIR / f).stat().st_size > 5_000_000]
missing_files = [f for f in needed_sorted if f not in set(cached_files)]

print(f"  {len(cached_files)} already cached, {len(missing_files)} to download")
print(f"  Processing cached files first to free disk, then downloading remainder.", flush=True)

ordered_files = cached_files + missing_files
n_total = len(ordered_files)

for i, fname in enumerate(ordered_files):
    local = CACHE_DIR / fname
    already_cached = local.exists() and local.stat().st_size > 5_000_000

    if not already_cached:
        if SKIP_DOWNLOAD:
            not_found.add(fname)
            continue
        ok, _ = download_file(fname)
        if not ok:
            not_found.add(fname)
            continue

    process_ob_file(fname, delete_after=True)

    if (i + 1) % 10 == 0 or (i + 1) == n_total:
        free_gb = _shutil.disk_usage(CACHE_DIR).free / 1e9
        print(f"  [{i+1}/{n_total}] ob_results={len(ob_results):,}  "
              f"not_found={len(not_found)}  disk_free={free_gb:.1f} GB", flush=True)

if not _probed["done"]:
    print("""
No orderbook files could be read (none cached, none downloadable).
→ Download the files listed in NEEDED_FILES.txt to orderbook_cache/ and re-run.
""")
    raise SystemExit(0)

n_pc      = sum(1 for r in ob_results.values() if r["event_type"] == "price_change")
n_bk      = sum(1 for r in ob_results.values() if r["event_type"] == "book")
n_no_data = N_USABLE - len(ob_results)
print(f"\n  Files not found / failed: {len(not_found)}")
print(f"  Orderbook data: {len(ob_results):,} markets found")
print(f"    price_change: {n_pc:,} | book fallback: {n_bk:,} | no data: {n_no_data:,}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 5 — Build spread_adjusted_dataset.parquet
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 5: Building spread_adjusted_dataset")
print("=" * 60)

rows = []
for m in usable_rows:
    cid = m["condition_id"]
    ob  = ob_results.get(cid)
    sp  = m["snapshot_price"]
    rec = {
        "condition_id":      cid,
        "favored_token_id":  m["favored_token_id"],
        "print_price":       sp,
        "volume_num":        m["volume_num"],
        "t_7d_unix":         m["t_7d_unix"],
        "closed_time_unix":  m["closed_time_unix"],
        "favored_won":       m["favored_won"],
        "category":          cid_cat.get(cid, "unknown"),
        "bucket_index":      m.get("bucket_index"),
        "no_orderbook_data": ob is None,
        "best_ask":          ob["best_ask"] if ob else None,
        "best_bid":          ob["best_bid"] if ob else None,
        "spread":            (ob["best_ask"] - ob["best_bid"]
                              if ob and ob["best_ask"] is not None and ob["best_bid"] is not None
                              else None),
        "ask_premium":       (ob["best_ask"] - sp if ob and ob["best_ask"] is not None else None),
        "ob_event_type":     ob["event_type"] if ob else None,
        "ask_event_gap_s":   ob["gap_s"] if ob else None,
    }
    rows.append(rec)

df_spread = pl.DataFrame(rows)
df_spread.write_parquet(RUNG1_DIR / "spread_adjusted_dataset.parquet")
print(f"  Saved {len(df_spread):,} rows → spread_adjusted_dataset.parquet")

df_bt = df_spread.filter(~pl.col("no_orderbook_data") & pl.col("best_ask").is_not_null())
N_BT  = len(df_bt)
print(f"  Final backtest N (with orderbook data): {N_BT:,}")
if N_BT < 40:
    print(f"  🚨 UNDERPOWERED")
elif N_BT < 80:
    print(f"  ⚠️  UNDERPOWERED")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 6 — Edge computation
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("Phase 6: Edge computation")
print("=" * 60)

fw_list  = df_bt["favored_won"].to_list()
pp_list  = df_bt["print_price"].to_list()
ask_list = df_bt["best_ask"].to_list()
vol_list = df_bt["volume_num"].to_list()
cat_list = df_bt["category"].to_list()

K_bt = sum(fw_list)
N_bt = len(fw_list)
win_rate = K_bt / N_bt if N_bt > 0 else float("nan")

vw_denom     = sum(vol_list)
vw_print     = sum(p * v for p, v in zip(pp_list,  vol_list)) / vw_denom
vw_ask       = sum(a * v for a, v in zip(ask_list, vol_list)) / vw_denom

gross_edge_print = win_rate - vw_print
gross_edge_ask   = win_rate - vw_ask

fee_rates    = [CATEGORY_FEES.get(c, 0.04) for c in cat_list]
avg_fee_rate = sum(fee_rates) / len(fee_rates)
# Fee per dollar = feeRate × (1 − ask_price); ask is the entry price, no separate slippage
fee          = avg_fee_rate * (1 - vw_ask)
net_edge     = gross_edge_ask - fee

ci_lo, ci_hi = proportion_confint(K_bt, N_bt, alpha=0.05, method="wilson") if N_bt > 0 else (float("nan"), float("nan"))

print(f"  N={N_bt:,}  K={K_bt:,}  win_rate={win_rate:.4f}")
print(f"  VW print = {vw_print:.4f}   VW ask = {vw_ask:.4f}")
print(f"  Gross edge (print-based)  = {gross_edge_print:.4f}")
print(f"  Gross edge (ask-based)    = {gross_edge_ask:.4f}")
print(f"  Avg fee rate = {avg_fee_rate:.4f}   fee = {fee:.4f}")
print(f"  Net edge = {net_edge:.4f}")
print(f"  Win rate 95% CI: [{ci_lo:.4f}, {ci_hi:.4f}]")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 7 — Spread distribution stats
# ══════════════════════════════════════════════════════════════════════════════
ap_vals = [v for v in df_bt["ask_premium"].to_list() if v is not None]
sp_vals = [v for v in df_bt["spread"].to_list()      if v is not None]

def _stats(vals: list) -> dict:
    if not vals:
        return dict(mean=float("nan"), median=float("nan"), p90=float("nan"), max=float("nan"))
    return dict(
        mean=float(np.mean(vals)), median=float(np.median(vals)),
        p90=float(np.percentile(vals, 90)), max=float(np.max(vals)),
    )

ap_s = _stats(ap_vals)
sp_s = _stats(sp_vals)
print(f"\n  Ask premium: mean={ap_s['mean']:.4f}  median={ap_s['median']:.4f}  "
      f"p90={ap_s['p90']:.4f}  max={ap_s['max']:.4f}")
print(f"  Bid-ask spread: mean={sp_s['mean']:.4f}  median={sp_s['median']:.4f}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 8 — Liquidity depth check
# ══════════════════════════════════════════════════════════════════════════════
print("\n── Liquidity depth check ──")
depth_vals = []
for bd in book_depth_data:
    ba, asks = bd["best_ask"], bd["asks_list"]
    threshold = ba + 0.01
    try:
        d = sum(float(a[0]) * float(a[1]) for a in asks if float(a[0]) <= threshold)
        depth_vals.append(d)
    except Exception:
        pass

N_BOOK = len(depth_vals)
if N_BOOK > 0:
    d_min = float(np.min(depth_vals))
    d_p25 = float(np.percentile(depth_vals, 25))
    d_med = float(np.median(depth_vals))
    d_p75 = float(np.percentile(depth_vals, 75))
    d_max = float(np.max(depth_vals))
    print(f"  N with book events: {N_BOOK}")
    print(f"  Depth at <1¢ impact (USDC): "
          f"min=${d_min:.0f}  p25=${d_p25:.0f}  median=${d_med:.0f}  "
          f"p75=${d_p75:.0f}  max=${d_max:.0f}")
else:
    d_min = d_p25 = d_med = d_p75 = d_max = float("nan")
    print(f"  No book events in candidate set (book events are ~0.03% of archive rows)")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 9 — Verdict
# ══════════════════════════════════════════════════════════════════════════════
if N_BT < 40:
    verdict = "UNDERPOWERED"
elif net_edge > 0.01 and N_BT >= 80:
    verdict = "EDGE SURVIVES"
elif net_edge > 0:
    verdict = "EDGE MARGINAL"
else:
    verdict = "EDGE DOES NOT SURVIVE SPREADS"

print(f"\n  VERDICT: {verdict}")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 10 — Charts
# ══════════════════════════════════════════════════════════════════════════════
print("\n── Generating charts ──")


def wm(fig):
    fig.text(0.5, 0.005, LABEL, ha="center", fontsize=6, color="#999", style="italic")


# Chart 1: ask premium histogram
if ap_vals:
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.hist([v * 100 for v in ap_vals], bins=min(40, max(10, len(ap_vals) // 4)),
            color="steelblue", edgecolor="white", lw=0.4)
    ax.axvline(ap_s["mean"]   * 100, color="tomato", lw=1.5, ls="--",
               label=f"Mean = {ap_s['mean']*100:.2f}¢")
    ax.axvline(ap_s["median"] * 100, color="orange",  lw=1.5, ls="--",
               label=f"Median = {ap_s['median']*100:.2f}¢")
    ax.axvline(0, color="k", lw=0.8)
    ax.set_xlabel("Ask premium above print price (¢)", fontsize=11)
    ax.set_ylabel("Count", fontsize=11)
    ax.set_title(f"Rung 1 — Ask Premium Distribution\n"
                 f"92–98¢ low-volume candidates  N={N_BT:,}  |  {LABEL}", fontsize=9)
    ax.legend(fontsize=9)
    ax.grid(True, alpha=0.3, lw=0.5)
    wm(fig)
    fig.tight_layout()
    fig.savefig(RUNG1_DIR / "spread_distribution.png", dpi=150, bbox_inches="tight")
    fig.savefig(RUNG1_DIR / "spread_distribution.svg", bbox_inches="tight")
    plt.close(fig)
    print("  spread_distribution.png saved")

# Chart 2: edge comparison bar chart
fig, ax = plt.subplots(figsize=(7, 5))
vals   = [gross_edge_print, gross_edge_ask, net_edge]
labels = ["Gross edge\n(print)", "Gross edge\n(ask)", "Net edge\n(after fees)"]
cols   = ["steelblue", "cornflowerblue",
          "mediumseagreen" if net_edge > 0 else "tomato"]
ax.bar(labels, vals, color=cols, width=0.52, zorder=3)
ax.axhline(0, color="k", lw=1.2, ls="--")
for i, v in enumerate(vals):
    offset = 0.0008 if v >= 0 else -0.0008
    ax.text(i, v + offset, f"{v*100:.2f}¢",
            ha="center", va="bottom" if v >= 0 else "top", fontsize=12, fontweight="bold")
ax.set_ylabel("Edge per dollar", fontsize=11)
ax.set_title(f"Rung 1 — Edge Erosion: Print → Ask → Net\nN={N_BT:,}  |  {LABEL}", fontsize=9)
ax.grid(axis="y", alpha=0.3, lw=0.5, zorder=1)
wm(fig)
fig.tight_layout()
fig.savefig(RUNG1_DIR / "edge_comparison.png", dpi=150, bbox_inches="tight")
fig.savefig(RUNG1_DIR / "edge_comparison.svg", bbox_inches="tight")
plt.close(fig)
print("  edge_comparison.png saved")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 11 — Results JSON
# ══════════════════════════════════════════════════════════════════════════════
def _r(v, d=6):
    if isinstance(v, float) and (v != v or abs(v) == float("inf")):
        return None
    return round(float(v), d) if v is not None else None

results = {
    "label": LABEL,
    "candidate_set": {
        "stage4_definition": f"snapshot_price in [{SNAP_LO},{SNAP_HI}), volume_num <= {VOL_CUTOFF}",
        "volume_cutoff_source": "Stage 4 exploratory analysis — not pre-registered",
        "total_candidates_in_analysis_dataset": N_CAND_ALL,
        "usable_in_archive_coverage": N_USABLE,
        "out_of_archive_coverage": N_OUT_COV,
        "no_orderbook_data": n_no_data,
        "final_backtest_n": N_BT,
    },
    "spread_distribution": {
        "ask_premium_mean":      _r(ap_s["mean"]),
        "ask_premium_median":    _r(ap_s["median"]),
        "ask_premium_p90":       _r(ap_s["p90"]),
        "ask_premium_max":       _r(ap_s["max"]),
        "bid_ask_spread_mean":   _r(sp_s["mean"]),
        "bid_ask_spread_median": _r(sp_s["median"]),
    },
    "edge_comparison": {
        "gross_edge_print":           _r(gross_edge_print),
        "gross_edge_ask":             _r(gross_edge_ask),
        "avg_fee_rate":               _r(avg_fee_rate),
        "fee":                        _r(fee),
        "net_edge":                   _r(net_edge),
        "win_rate":                   _r(win_rate),
        "win_rate_ci_low":            _r(ci_lo),
        "win_rate_ci_high":           _r(ci_hi),
        "volume_weighted_mean_print": _r(vw_print),
        "volume_weighted_mean_ask":   _r(vw_ask),
    },
    "liquidity_check": {
        "n_markets_with_book_events": N_BOOK,
        "depth_1c_min":    _r(d_min, 2),
        "depth_1c_p25":    _r(d_p25, 2),
        "depth_1c_median": _r(d_med, 2),
        "depth_1c_p75":    _r(d_p75, 2),
        "depth_1c_max":    _r(d_max, 2),
    },
    "verdict": verdict,
}
(RUNG1_DIR / "spread_backtest_results.json").write_text(json.dumps(results, indent=2))
print("  spread_backtest_results.json saved")


# ══════════════════════════════════════════════════════════════════════════════
# Phase 12 — RUNG1_FINDINGS.md
# ══════════════════════════════════════════════════════════════════════════════
verdict_body = {
    "EDGE SURVIVES": (
        f"Net edge is {net_edge*100:.2f}¢ per dollar — above the 1¢ threshold. "
        f"Ask prices average only {ap_s['mean']*100:.2f}¢ (median {ap_s['median']*100:.2f}¢) "
        f"above prints in this candidate set, leaving a meaningful positive edge after fees. "
        f"This is consistent with proceeding to forward paper trading."
    ),
    "EDGE MARGINAL": (
        f"Net edge is {net_edge*100:.2f}¢ per dollar — positive but below the 1¢ threshold. "
        f"The spread erodes most of the gross gain. Further out-of-sample testing required "
        f"before drawing conclusions."
    ),
    "EDGE DOES NOT SURVIVE SPREADS": (
        f"Net edge is {net_edge*100:.2f}¢ per dollar — below zero. "
        f"The bid-ask spread (median {ap_s['median']*100:.2f}¢ above print) consumes the "
        f"gross mispricing entirely. This is the expected structural result for low-volume markets: "
        f"wider spreads offset the apparent calibration gap in the print-based analysis."
    ),
    "UNDERPOWERED": (
        f"Only {N_BT} markets have orderbook data. Any edge estimate is directional only "
        f"and should not be acted on regardless of sign. The archive's four-week coverage "
        f"window ({N_OUT_COV} of {N_CAND_ALL} candidates fall outside it) is the primary constraint."
    ),
}.get(verdict, "")

liq_para = (
    f"Book-depth events were available for {N_BOOK} markets in the candidate set. "
    f"Resting USDC available within 1¢ of best ask: min=${d_min:.0f}, p25=${d_p25:.0f}, "
    f"median=${d_med:.0f}, p75=${d_p75:.0f}, max=${d_max:.0f}. "
    + (f"At median depth ${d_med:.0f}, a $25 position "
       + ("fits" if d_med >= 25 else "would exhaust available liquidity")
       + " at <1¢ market impact."
       if not (d_med != d_med) else "")
    if N_BOOK > 0 else
    "No full-depth book events were found in the candidate set (book events are ~0.03% of archive rows). "
    "Depth-at-1¢-impact could not be measured directly."
)

md = f"""# Rung 1 — Spread-Adjusted Backtest

> Tests whether the Stage 4 low-volume favorite edge survives when measured against
> real ask prices instead of trade prints. This is the gate before any forward testing.
>
> {LABEL}

## Coverage

The Stage 4 candidate filter (snapshot_price 92–98¢, lifetime volume ≤ ${VOL_CUTOFF:,})
produces **{N_CAND_ALL:,} total candidates** in the analysis dataset.

The pmxt v2 orderbook archive starts {ARCHIVE_START_DT.strftime('%Y-%m-%dT%H:%M')} UTC.
Only markets with T-7d ≥ that date are usable here, corresponding to markets that closed
on or after approximately 2026-04-20.

| | Count |
|---|---|
| Total candidates (92–98¢, vol ≤ ${VOL_CUTOFF:,}) | {N_CAND_ALL:,} |
| Usable (T-7d ≥ archive start) | {N_USABLE:,} |
| Out of archive coverage | {N_OUT_COV:,} |
| No orderbook data found | {n_no_data:,} |
| **Final backtest N** | **{N_BT:,}** |

{'> ⚠️ **UNDERPOWERED**: Final N < 80. Results are directional only.' if N_BT < 80 else ''}

## The spread

The best ask at T-7d sat **{ap_s['mean']*100:.2f}¢** above the print price on average
(median {ap_s['median']*100:.2f}¢; p90 {ap_s['p90']*100:.2f}¢; max {ap_s['max']*100:.2f}¢).
The average bid-ask spread was {sp_s['mean']*100:.2f}¢ (median {sp_s['median']*100:.2f}¢).
These markets are low-volume by construction (≤ ${VOL_CUTOFF:,} lifetime), so spread
inflation relative to the broader market is expected.

**Chart:** `spread_distribution.png`

## The edge

| Measure | Value |
|---|---|
| Gross edge (print-based, same-subset baseline) | {gross_edge_print*100:.2f}¢ |
| Gross edge (ask-based) | {gross_edge_ask*100:.2f}¢ |
| Fee (avg {avg_fee_rate:.1%} × (1 − ask)) | {fee*100:.2f}¢ |
| **Net edge** | **{net_edge*100:.2f}¢** |
| Win rate | {win_rate:.4f} |
| Win rate 95% Wilson CI | [{ci_lo:.4f}, {ci_hi:.4f}] |
| N | {N_BT:,} |

Entry price shifted from {vw_print:.4f} (print) to {vw_ask:.4f} (ask) — a {(vw_ask-vw_print)*100:.2f}¢
increase in effective cost. Fee subtracted: {avg_fee_rate:.1%} × (1 − {vw_ask:.4f}) = {fee*100:.2f}¢.
Net edge after both: {net_edge*100:.2f}¢.

**Chart:** `edge_comparison.png`

## Liquidity

{liq_para}

## Verdict

**{verdict}**

{verdict_body}

## Caveats

- Archive coverage limits this to markets closing after ~2026-04-20. The {N_OUT_COV:,}
  candidates outside the archive window are excluded; results describe only the most
  recent four weeks of the Stage 4 set.
- The volume cutoff (${VOL_CUTOFF:,}) is from Stage 4 exploratory analysis, not pre-registered.
  This candidate set is doubly post-hoc.
- This is a historical backtest. It does not capture forward-looking decay, fill
  probability on resting limit orders, or adverse selection. Those require live testing.
- Orderbook events were matched within ±1 hour of T-7d. Sparse orderbook activity can
  produce stale ask readings.
"""

(RUNG1_DIR / "RUNG1_FINDINGS.md").write_text(md)
print("  RUNG1_FINDINGS.md saved")


print(f"""
╔══════════════════════════════════════════════════════════════════╗
║  RUNG 1 COMPLETE                                                 ║
║  Verdict:            {verdict:<41s}║
║  Final N:            {N_BT:<41,}║
║  Gross edge (ask):   {gross_edge_ask*100:<39.2f}¢ ║
║  Net edge:           {net_edge*100:<39.2f}¢ ║
║  Median ask premium: {ap_s["median"]*100:<39.2f}¢ ║
╚══════════════════════════════════════════════════════════════════╝
""")
