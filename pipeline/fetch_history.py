#!/usr/bin/env python3
"""
fetch_history.py — 20-year daily price history fetcher (single-pass or batched).

FIXES IN THIS VERSION (vs the batched-race version)
---------------------------------------------------
1. ORPHAN CLEANUP. After fetching, it sets data/history/<T>.json files aside whose
   ticker is no longer in tickers.txt (and isn't a required reference ticker):
   moved to data/archive/history/, never deleted (z373, archive_gone.py).
   This is what removes the equities you pulled out of TRAPP2-1's tickers.txt
   but whose history files lingered and kept feeding the app stale/wrong data.
   Cleanup runs ONLY on a full pass (--of 1) so a single stripe can't move
   another stripe's files. Disable with --no-prune.

2. NEVER TRUNCATES. Writing a ticker always MERGES the freshly-fetched bars with
   whatever is already on disk (union by date), so a short top-up run can never
   shrink a 20-year file. The 5-day nightly tail and the 20-year backfill write
   the same files safely. (This is why the nightly was appearing to overwrite
   20y history — a non-merging writer truncated it. This version can't.)

3. RELIABLE FULL PASS. Run with --of 1 (the default) to do the WHOLE universe in
   ONE job — no parallel push race that drops files. Batching is still available
   (--batch/--of) but the recommended workflow runs a single sequential job so
   every ticker lands in one commit.

USAGE
    python fetch_history.py                       # ALL tickers, one pass (recommended)
    python fetch_history.py --years 20            # explicit 20y
    python fetch_history.py --max-age-days 1      # incremental top-up (skip fresh)
    python fetch_history.py --batch 0 --of 4      # one stripe (legacy batched mode)
    python fetch_history.py --no-prune            # leave orphan files where they are
"""
import argparse
import json
import math
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import yfinance as yf


def _finite(obj):
    """NaN/±Inf → None (yfinance emits NaN closes on partial/holiday bars; bare
    NaN tokens make the file unparseable for the browser's JSON.parse)."""
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, dict):
        return {k: _finite(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_finite(v) for v in obj]
    return obj

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
TICKERS_FILE = DATA / "tickers.txt"
HISTORY_DIR = DATA / "history"
BARS_DIR = DATA / "bars"                         # z269: the book's own day tape (pipeline/fetch_intraday_bars.py)
MANIFEST = DATA / "history_manifest.json"

DEFAULT_YEARS = 20
SHORT_DAYS = 40                                  # z269: what a healthy stored file fetches (the split check needs >= 5 shared dates)
NAN_ROWS = {}                                    # z269: ticker -> {date: volume} - Yahoo's bars with no close (yet)
TAPE_FILLS = {}                                  # z269: ticker -> [dates] whose close came from the day tape


def log(*args):
    print("[fetch_history]", *args, flush=True)


# Reference tickers the signal engine REQUIRES — auto-merged with tickers.txt and
# NEVER treated as orphans during cleanup.
REQUIRED_REFERENCE_TICKERS = [
    "SPY", "QQQ", "DIA", "IWM",
    "^VIX", "^VIX9D", "^MOVE",
    "HYG", "LQD", "JNK", "EMB",
    "XLK", "XLF", "XLV", "XLE", "XLI", "XLP", "XLY", "XLU", "XLB", "XLRE", "XLC",
    "ES=F", "NQ=F", "YM=F", "RTY=F",
    "CL=F", "BZ=F", "NG=F", "RB=F", "HO=F",
    "GC=F", "SI=F", "HG=F", "PL=F", "PA=F",
    "ZC=F", "ZS=F", "ZW=F", "KC=F", "SB=F", "CC=F", "CT=F",
    "ZB=F", "ZN=F", "ZF=F", "ZT=F",
    "BTC-USD", "ETH-USD", "SOL-USD",
    "EURUSD=X", "GBPUSD=X", "USDJPY=X", "AUDUSD=X", "USDCAD=X", "USDCHF=X",
    "NZDUSD=X", "USDCNY=X", "USDINR=X", "USDMXN=X",
    "DX=F",
    "^GSPTSE", "^MERV", "^BVSP", "^MXX", "^FTSE", "^GDAXI", "^FCHI",
    "^STOXX50E", "^N225", "^HSI", "^AXJO", "^BSESN", "^KS11", "^TWII",
    "UUP",
    "TLT", "IEF", "SHY", "BND", "AGG", "GOVT", "TIP",
]


# z178 - listing symbols -> the form Yahoo, the SEC and every book use. Exchange lists (NYSE / Nasdaq "ACT"
# symbols, datahub.io, the app's CSV) write preferreds with "$" and share classes with ".": Yahoo has no
# "ABR$D" or "BRK.B", so those lines fetched nothing ("$" also breaks shell steps and file names). Normalized
# where tickers.txt is read, so the txt files can hold either form:
#   ABR$D -> ABR-PD (preferred)   BRK.B -> BRK-B (class)   XYZ.U -> XYZ-UN (unit)   XYZ.W / .WS -> XYZ-WT (warrant)
#   XYZ.R -> XYZ-RI (right)       exchange suffixes (.L .PA .SW .HK .T .TO ...) and everything else unchanged
def norm_symbol(t):
    import re as _re
    t = (t or "").strip().upper()
    if "$" in t:
        root, ser = t.split("$", 1)
        return f"{root}-P{ser}" if ser else f"{root}-P"
    m = _re.fullmatch(r"([A-Z]{1,5})\.(U|W|WS|R)", t)
    if m:
        return m.group(1) + {"U": "-UN", "W": "-WT", "WS": "-WT", "R": "-RI"}[m.group(2)]
    m = _re.fullmatch(r"([A-Z]{1,5})\.([A-C]|V)", t)
    if m:
        return f"{m.group(1)}-{m.group(2)}"
    return t


def load_tickers():
    if not TICKERS_FILE.exists():
        log(f"⚠ {TICKERS_FILE} missing — using reference tickers only")
        base = list(REQUIRED_REFERENCE_TICKERS)
    else:
        base = []
        for line in TICKERS_FILE.read_text().splitlines():
            t = norm_symbol(line.strip().split("#")[0])        # z178: ABR$D -> ABR-PD, BRK.B -> BRK-B
            if t:
                base.append(t)
        base = base + REQUIRED_REFERENCE_TICKERS
    seen, out = set(), []
    for t in base:
        if t not in seen:
            seen.add(t)
            out.append(t)
    return out


def existing_last_date(ticker):
    p = HISTORY_DIR / f"{ticker}.json"
    if not p.exists():
        return None
    try:
        data = json.loads(p.read_text())
        if isinstance(data, list) and data:
            return data[-1].get("date")
    except Exception:
        return None
    return None


def _split_like(r):
    """z166 - a day-to-day close ratio that looks like a split (x2, x10, x0.1 ... within 15 %), not a move."""
    if not r or r <= 0 or 0.55 < r < 1.8:
        return False
    big = r if r >= 1 else 1 / r
    return any(abs(big - f) / f <= 0.15 for f in (2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100, 200))


def needs_refetch(ticker):
    """z166 - the stored file's newest bars are broken: a bar with no close, or a split-like jump between the
    last closes (stored history on two share bases - PARA 10-26/27 after its 1-for-10). Re-fetch regardless of age."""
    p = HISTORY_DIR / f"{ticker}.json"
    try:
        data = json.loads(p.read_text())
    except Exception:
        return False
    tail = [b for b in data[-6:] if isinstance(b, dict)]
    if any(b.get("close") in (None, "", 0) or b.get("src") == "tape" for b in tail):   # z269: + a tape close to replace
        return True
    cl = [float(b["close"]) for b in tail if b.get("close")]
    return any(_split_like(cl[i] / cl[i - 1]) for i in range(1, len(cl)) if cl[i - 1] > 0)


def is_fresh(ticker, max_age_days):
    last = existing_last_date(ticker)
    if not last:
        return False
    if needs_refetch(ticker):
        return False
    try:
        last_dt = datetime.strptime(last, "%Y-%m-%d").date()
    except ValueError:
        return False
    return (datetime.now(timezone.utc).date() - last_dt).days <= max_age_days


def fetch_one(ticker, years, retries=2, days=None):
    """Return [{date, close, volume}] ascending, or None. Ends YESTERDAY (UTC).
    z269: days = a short window for a healthy stored file (write_merged keeps the rest). A bar whose close isn't a finite
    positive number is never returned - its date and volume go to NAN_ROWS[ticker]. Yahoo has a session's volume before
    its close: 'not close' let NaN through, _finite() wrote it as close: null, and fresh bars win per date - the nightly
    run wrote ~90 % of TRAPP2-4's newest rows that way every evening (12-19 to 12-23)."""
    last_err = None
    NAN_ROWS.pop(ticker, None)
    for attempt in range(retries + 1):
        try:
            today = datetime.now(timezone.utc).date()
            end = today                  # 'end' exclusive → last bar = yesterday
            start = end - timedelta(days=int(days) if days else int(years * 365.25) + 5)
            t = yf.Ticker(ticker)
            df = t.history(start=start.isoformat(), end=end.isoformat(),
                           interval="1d", auto_adjust=False)
            if df is None or df.empty:
                # brief backoff then retry — empty is often a transient throttle
                if attempt < retries:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                return None
            bars, nan_rows = [], {}
            for idx, row in df.iterrows():
                date_iso = idx.strftime("%Y-%m-%d") if hasattr(idx, "strftime") else str(idx)[:10]
                try:
                    vol = int(row["Volume"]) if row["Volume"] is not None else 0
                except (KeyError, ValueError, TypeError):
                    vol = 0
                try:
                    close = float(row["Close"])
                except (KeyError, ValueError, TypeError):
                    close = None
                if close is None or not math.isfinite(close) or close <= 0:     # z269: NaN passed 'not close'
                    nan_rows[date_iso] = vol
                    continue
                bars.append({"date": date_iso, "close": round(close, 4), "volume": vol})
            if nan_rows:
                NAN_ROWS[ticker] = nan_rows
            bars.sort(key=lambda b: b["date"])
            return bars if bars else None
        except Exception as e:
            last_err = e
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            log(f"  ✗ {ticker}: {e}")
            return None
    if last_err:
        log(f"  ✗ {ticker}: {last_err}")
    return None


def _pos(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) and x > 0 else None


def tape_row(ticker, day, volume=None):
    """z269: a settled session's close from the book's own day tape - data/bars/<day>/<T>.json 'oc' (the quote's price
    taken after that session, fetch_intraday_bars.py), else the next session's 'pc' (the same close, seen the morning
    after). -> {date, close, volume, src: 'tape'} or None. Yahoo's settled close replaces it on a later run."""
    def read(d):
        try:
            x = json.loads((BARS_DIR / d / f"{ticker}.json").read_text())
            return x if isinstance(x, dict) else None
        except Exception:
            return None
    doc = read(day)
    close = _pos((doc or {}).get("oc"))
    if close is None:
        try:
            later = sorted(q.name for q in BARS_DIR.iterdir() if q.is_dir() and q.name > day)
        except Exception:
            later = []
        if later:
            close = _pos((read(later[0]) or {}).get("pc"))
    if close is None:
        return None
    if not volume:
        try:
            volume = sum(int(b[5]) for b in ((doc or {}).get("b") or []) if isinstance(b, list) and len(b) > 5 and b[5])
        except (TypeError, ValueError):
            volume = 0
    return {"date": day, "close": round(close, 4), "volume": int(volume or 0), "src": "tape"}


def fill_from_tape(ticker, bars, today=None):
    """z269: the settled sessions Yahoo has no close for yet - its NaN rows, or a session newer than its last bar - take
    the day tape's close. Only sessions before today (UTC), the window fetch_one asks for, and only where a tape exists."""
    today = (today or datetime.now(timezone.utc).date()).isoformat()
    have = {b["date"] for b in bars}
    last = bars[-1]["date"] if bars else ""
    nan = NAN_ROWS.get(ticker) or {}
    try:
        tape_days = {q.name for q in BARS_DIR.iterdir() if q.is_dir() and len(q.name) == 10 and q.name[4] == q.name[7] == "-"}
    except Exception:
        tape_days = set()
    want = sorted(d for d in (set(nan) | {d for d in tape_days if d > last}) if d < today and d not in have)
    added = [r for r in (tape_row(ticker, d, nan.get(d)) for d in want) if r]
    if added:
        TAPE_FILLS[ticker] = [r["date"] for r in added]
        bars = sorted(list(bars) + added, key=lambda b: b["date"])
    return bars


def short_window(ticker):
    """z269: a stored file with enough history and no split-like jump in its newest closes fetches a short window - the
    merge keeps the rest and the z166 split check still has >= 5 shared dates - instead of 20 years every run (with the
    null rows, needs_refetch sent ~1,500 TRAPP2-4 names back to Yahoo for 20 years each, twice a day). None = full."""
    p = HISTORY_DIR / f"{ticker}.json"
    try:
        data = json.loads(p.read_text())
    except Exception:
        return None
    rows = [b for b in data if isinstance(b, dict) and b.get("date") and _pos(b.get("close"))] if isinstance(data, list) else []
    if len(rows) < 60:
        return None
    cl = [float(b["close"]) for b in rows[-6:]]
    if any(_split_like(cl[i] / cl[i - 1]) for i in range(1, len(cl))):
        return None
    try:
        age = (datetime.now(timezone.utc).date() - datetime.strptime(rows[-1]["date"], "%Y-%m-%d").date()).days
    except ValueError:
        return None
    return max(SHORT_DAYS, age + 10)


def write_merged(ticker, bars):
    """Union freshly-fetched bars with what's on disk; never drop existing bars."""
    out_path = HISTORY_DIR / f"{ticker}.json"
    existing = []
    if out_path.exists():
        try:
            prev = json.loads(out_path.read_text())
            if isinstance(prev, list):
                existing = prev
        except Exception:
            existing = []
    # z166: Yahoo's closes are split-adjusted, so after a split every stored bar is on the old basis. If the
    # fresh bars and the stored ones disagree by one consistent factor on the dates both have, that factor is the
    # split: rescale the stored bars the fresh fetch doesn't cover (older than its window) so the file has ONE basis.
    old = {b.get("date"): b for b in existing if isinstance(b, dict) and b.get("date")}
    ratios = sorted(float(b["close"]) / float(old[b["date"]]["close"]) for b in bars
                    if b.get("date") in old and old[b["date"]].get("close") and b.get("close"))
    if len(ratios) >= 5:
        k = ratios[len(ratios) // 2]
        agree = sum(1 for r in ratios if abs(r / k - 1) < 0.01) / len(ratios)
        if abs(k - 1) >= 0.03 and agree >= 0.8:
            n = 0
            for b in existing:
                if b.get("close"):
                    b["close"] = round(float(b["close"]) * k, 6)
                    if b.get("volume"):
                        b["volume"] = int(round(float(b["volume"]) / k))
                    n += 1
            log(f"  ↺ {ticker}: stored history was on another share basis (x{k:.4f} - a split); rescaled {n} bars")
    by_date = {}
    for b in existing:
        d = b.get("date")
        if d and b.get("close") not in (None, ""):          # a bar without a close is never kept over a real one
            by_date[d] = b
    for b in bars:                       # fresh settled history wins per date
        cur = by_date.get(b["date"])
        if b.get("src") == "tape" and cur and cur.get("close") and cur.get("src") != "tape":
            continue                     # z269: a tape close never replaces Yahoo's settled one
        by_date[b["date"]] = b
    merged = [by_date[d] for d in sorted(by_date.keys())]
    out_path.write_text(json.dumps(_finite(merged), separators=(",", ":")))
    return merged


def prune_orphans(valid_tickers):
    """Set aside the history files whose ticker is no longer listed: data/archive/history/, never deleted (z373). -> the list.
    A line's file may carry either form of its name (BRK.B / BRK-B). Nothing moves in a run that doesn't save the archive."""
    if not HISTORY_DIR.exists():
        return []
    try:
        import archive_gone as ag
    except ImportError:
        log("Orphans left where they are: pipeline/archive_gone.py isn't here, and no history is removed without a copy")
        return []
    names = ag.listed(TICKERS_FILE, valid_tickers)
    return ag.prune(ROOT, "history", names, log=log)


def load_manifest():
    if MANIFEST.exists():
        try:
            m = json.loads(MANIFEST.read_text())
            if isinstance(m, dict):
                return m
        except Exception:
            pass
    return {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", type=int, default=0, help="This batch's stripe index (0-based)")
    ap.add_argument("--of", type=int, default=1, help="Total number of batches (1 = full pass)")
    ap.add_argument("--years", type=int, default=DEFAULT_YEARS, help="Years of history to fetch")
    ap.add_argument("--max-age-days", type=int, default=4,
                    help="Skip a ticker whose stored history is at most this many days old")
    ap.add_argument("--force", action="store_true", help="Refetch even fresh tickers")
    ap.add_argument("--no-prune", action="store_true", help="Do NOT set orphan history files aside")
    args = ap.parse_args()

    if args.of < 1:
        args.of = 1
    if not (0 <= args.batch < args.of):
        log(f"⚠ --batch {args.batch} out of range for --of {args.of}; using 0")
        args.batch = 0

    all_tickers = load_tickers()
    tickers = [t for i, t in enumerate(all_tickers) if i % args.of == args.batch]

    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    full_pass = (args.of == 1)
    log(f"{'FULL PASS' if full_pass else f'Batch {args.batch+1}/{args.of}'}: "
        f"{len(tickers)} of {len(all_tickers)} tickers · {args.years}y → {HISTORY_DIR}")

    spans = {}
    successful, skipped_fresh, failed = [], [], []
    short = 0                                                  # z269

    for i, tic in enumerate(tickers, 1):
        if not args.force and is_fresh(tic, args.max_age_days):
            skipped_fresh.append(tic)
            last = existing_last_date(tic)
            if last:
                spans[tic] = {"last": last}
            continue
        days = None if args.force else short_window(tic)        # z269: a healthy file tops up, not 20 years again
        bars = fetch_one(tic, args.years, days=days)
        if not bars:
            failed.append(tic)
            continue
        bars = fill_from_tape(tic, bars)                         # z269: the newest close Yahoo doesn't have yet
        merged = write_merged(tic, bars)
        short += 1 if days else 0
        spans[tic] = {"first": merged[0]["date"], "last": merged[-1]["date"], "rows": len(merged)}
        successful.append(tic)
        if i % 20 == 0:
            log(f"  … {i}/{len(tickers)} · {len(successful)} fetched · "
                f"{len(skipped_fresh)} fresh-skip · {len(failed)} failed")
        time.sleep(0.08)

    # ----- ORPHAN CLEANUP (full pass only) -----
    removed = []
    if full_pass and not args.no_prune:
        removed = prune_orphans(all_tickers)
        if removed:
            log(f"Set aside {len(removed)} history file(s) of tickers no longer listed: "
                f"{', '.join(removed[:20])}{' …' if len(removed) > 20 else ''}")
        else:
            log("No history file to set aside.")
    elif not full_pass:
        log("(skipping orphan cleanup — only runs on a full pass, --of 1)")

    # ----- Per-batch manifest fragment (kept for legacy batched mode) -----
    if not full_pass:
        frag = HISTORY_DIR.parent / f"history_manifest.b{args.batch}.json"
        frag.write_text(json.dumps(_finite({
            "batch": args.batch, "of": args.of,
            "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "years": args.years, "by_ticker": spans,
        }), separators=(",", ":")))

    # ----- Rebuild the manifest -----
    # On a full pass the manifest is authoritative = exactly the spans we just
    # built (so pruned tickers drop out of the manifest too). In batched mode we
    # merge into the existing manifest as before.
    if full_pass:
        by_ticker = dict(spans)
    else:
        manifest = load_manifest()
        by_ticker = manifest.get("by_ticker", {})
        if not by_ticker and isinstance(manifest.get("tickers"), list):
            for t in manifest["tickers"]:
                by_ticker.setdefault(t, {})
        # drop any pruned tickers
        for t in removed:
            by_ticker.pop(t.upper(), None)
        for t, span in spans.items():
            prev = by_ticker.get(t, {})
            prev.update(span)
            by_ticker[t] = prev

    all_have_history = sorted(by_ticker.keys())
    new_manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "count": len(all_have_history),
        "years": args.years,
        "tickers": all_have_history,
        "by_ticker": by_ticker,
    }
    MANIFEST.write_text(json.dumps(new_manifest, separators=(",", ":")))

    log(f"Done. {len(successful)} fetched · {len(skipped_fresh)} fresh-skip · "
        f"{len(failed)} failed · {len(removed)} set aside · manifest has {len(all_have_history)} tickers")
    if failed:
        log(f"  Failed (will retry next run): {', '.join(failed[:30])}{' …' if len(failed) > 30 else ''}")
    nan_n = sum(1 for t in successful if NAN_ROWS.get(t))
    log(f"  z269: {short} short top-up(s) of {len(successful)} fetched · {nan_n} with a Yahoo bar that has no close yet (never written) · "
        f"{len(TAPE_FILLS)} newest close(s) from the day tape" + (": " + ", ".join(f"{t} {','.join(d)}" for t, d in list(TAPE_FILLS.items())[:12])
                                                                + (" …" if len(TAPE_FILLS) > 12 else "") if TAPE_FILLS else ""))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log(f"FATAL: {e}")
        sys.exit(1)
