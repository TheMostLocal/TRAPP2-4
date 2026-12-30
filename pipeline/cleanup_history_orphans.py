#!/usr/bin/env python3
"""
cleanup_history_orphans.py - set aside every file of a ticker that is no longer in data/tickers.txt.

z373: this used to DELETE price histories, and only those; the profile, financials and leadership of the same company
stayed behind. Now everything a ticker has here moves to data/archive/ (archive_gone.py): its price history, company
profile, financials and leadership, with a card saying when and why. Nothing is deleted, and the app still shows the old
chart next to what happened to the company.

The nightly and the daily history job do the same for histories by themselves, and the company-facts and leadership jobs for
theirs. This is the clean-up by hand that does all of it at once, and the only one that covers data/financials.

    python pipeline/cleanup_history_orphans.py          the list, nothing moves (DRY_RUN=true, the default)
    DRY_RUN=false ARCHIVE_GONE=1 python ...             moves them (the workflow does this; its commit has data/archive/)
    PRUNE_MANY=1                                        also when many of a folder's files have no line (a split, a big clean-up)

Stdlib only. Offline self-test: tests/test_archive_gone.py.
"""
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import archive_gone as ag  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
TICKERS_FILE = DATA / "tickers.txt"
HISTORY_DIR = DATA / "history"
MANIFEST = DATA / "history_manifest.json"

# Must match fetch_history.py's reference list so we never delete engine refs.
REQUIRED_REFERENCE_TICKERS = [
    "SPY", "QQQ", "DIA", "IWM", "^VIX", "^VIX9D", "^MOVE",
    "HYG", "LQD", "JNK", "EMB",
    "XLK", "XLF", "XLV", "XLE", "XLI", "XLP", "XLY", "XLU", "XLB", "XLRE", "XLC",
    "ES=F", "NQ=F", "YM=F", "RTY=F",
    "CL=F", "BZ=F", "NG=F", "RB=F", "HO=F",
    "GC=F", "SI=F", "HG=F", "PL=F", "PA=F",
    "ZC=F", "ZS=F", "ZW=F", "KC=F", "SB=F", "CC=F", "CT=F",
    "ZB=F", "ZN=F", "ZF=F", "ZT=F",
    "BTC-USD", "ETH-USD", "SOL-USD",
    "EURUSD=X", "GBPUSD=X", "USDJPY=X", "AUDUSD=X", "USDCAD=X", "USDCHF=X",
    "NZDUSD=X", "USDCNY=X", "USDINR=X", "USDMXN=X", "DX=F",
    "^GSPTSE", "^MERV", "^BVSP", "^MXX", "^FTSE", "^GDAXI", "^FCHI",
    "^STOXX50E", "^N225", "^HSI", "^AXJO", "^BSESN", "^KS11", "^TWII",
    "UUP", "TLT", "IEF", "SHY", "BND", "AGG", "GOVT", "TIP",
]


def log(*a):
    print("[cleanup]", *a, flush=True)


def load_valid():
    """Every name a listed line may have as a file, and the engine's own references. None: tickers.txt can't be read."""
    return ag.listed(TICKERS_FILE, REQUIRED_REFERENCE_TICKERS)


def drop_from_manifest(gone):
    """data/history_manifest.json without the tickers whose history was set aside."""
    try:
        m = json.loads(MANIFEST.read_text())
    except (OSError, ValueError):
        return
    bt = m.get("by_ticker", {}) if isinstance(m, dict) else {}
    bt = {t: v for t, v in bt.items() if t.upper() not in gone}
    m = dict(m if isinstance(m, dict) else {}, generated_at=datetime.now(timezone.utc).isoformat(timespec="seconds"), count=len(bt), tickers=sorted(bt), by_ticker=bt)
    MANIFEST.write_text(json.dumps(m, separators=(",", ":")))
    log(f"Manifest rewritten: {len(bt)} tickers remain.")


def main():
    dry = os.environ.get("DRY_RUN", "true").lower() != "false"
    valid = load_valid()
    if valid is None:
        log("data/tickers.txt can't be read - nothing to do")
        return 0
    seen, moved = {}, {}
    for kind in ("history", "company", "financials", "leadership"):
        gone, files = ag.orphans(ROOT, kind, valid)
        for p in gone:
            seen.setdefault(p.stem.upper(), []).append(kind)
        if not files:
            log(f"{kind}: no files here")
            continue
        log(f"{kind}: {len(files)} files, {len(gone)} of a ticker that isn't listed")
        if gone and dry:
            stop = ag.held_back(kind, gone, files, valid)
            if stop and "does not save" not in stop:
                log(f"  a real run would leave them: {stop}")
        elif gone:
            moved[kind] = ag.prune(ROOT, kind, valid, log=log)
    if seen:
        log("Not listed: " + ", ".join(f"{t} ({', '.join(k)})" for t, k in sorted(seen.items())))
    if dry:
        log(f"DRY RUN - nothing was moved. {len(seen)} ticker(s) would be set aside in data/archive/." if seen else "DRY RUN - nothing to set aside.")
        return 0
    if moved.get("history"):
        drop_from_manifest(set(moved["history"]))
    log(f"Done: {sum(len(v) for v in moved.values())} file(s) of {len(set(t for v in moved.values() for t in v))} ticker(s) set aside in data/archive/.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
