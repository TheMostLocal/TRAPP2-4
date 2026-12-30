#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE, TRAPP2, TRAPP2-2, TRAPP2-3, TRAPP2-4 (and TRAPP2-1 through t21/update.py)
#  >>> FILE PATH:   pipeline/archive_gone.py   (the same file everywhere)
#
#  z373 - A COMPANY'S FILES ARE SET ASIDE, NEVER DELETED. Collin 12-30: "If a ticker gets swallowed, the old name should
#  actually still be stored in the system". Until now taking a line out of data/tickers.txt lost that company for good: the
#  same night fetch_history.py deleted its price history, the next company-facts run its profile, then its leadership.
#
#  Every job that used to delete a file of a ticker that isn't in tickers.txt any more now calls this:
#      data/history/<T>.json                 -> data/archive/history/<T>.json
#      data/company/<T>.json                 -> data/archive/company/<T>.json
#      data/financials/<T>.json              -> data/archive/financials/<T>.json
#      data/leadership/by_ticker/<T>.json    -> data/archive/leadership/<T>.json
#      data/leadership/by_person/<slug>.json -> data/archive/people/<slug>.json
#  and writes data/archive/<T>.json: what was kept, when and why, its last price and its last row in master.json. The app
#  reads the old chart and financials there (symbols.js, z374), next to what happened to the company
#  (TRAPP2-ANALYTICS data/symbols/registry.json).
#
#  RULES
#    - moved, not copied: git stores the same bytes once, so the repository does not grow
#    - nothing in the archive is ever overwritten: a second, different file of that ticker gets the day in its name
#    - ONLY A JOB THAT SAVES THE ARCHIVE SETS FILES ASIDE. It says so with ARCHIVE_GONE=1 (the workflows whose commit step has
#      data/archive/). Any other run - an older workflow, a run by hand - leaves the files where they are and says so
#    - a tickers.txt that suddenly lacks many of the tickers looks cut short: over 25 files and a quarter of a folder waits for a
#      person (PRUNE_MANY=1, the clean-up workflow's second box)
#  Stdlib only. Offline self-test: tests/test_archive_gone.py.
# ============================================================
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

BUILD = "z373"
SCHEMA = "valuatio-archive/v1"
PLACES = {"history": ("history",), "company": ("company",), "financials": ("financials",), "leadership": ("leadership", "by_ticker"), "people": ("leadership", "by_person")}
MANY, SHARE = 25, 0.25
MIN_UNIVERSE = 20                              # a tickers.txt smaller than this looks cut short
KEEP_ROW = ("name", "price", "currency", "exchange", "sector", "industry", "marketCap", "mktCap", "country", "asOf", "updated", "quoteTime", "type")


def _say(m):
    print("[archive]", m, flush=True)


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def saves():
    """Does this job commit data/archive/?"""
    return os.environ.get("ARCHIVE_GONE") == "1"


def forms(line):
    """The names a tickers.txt line may have as a file: as written, and in the price sources' form (z178: ABR$D -> ABR-PD,
    BRK.B -> BRK-B). A file under either name belongs to the line."""
    t = str(line or "").split("#", 1)[0].strip().upper()
    if not t:
        return set()
    out = {t}
    if "$" in t:
        root, ser = t.split("$", 1)
        out.add(f"{root}-P{ser}")
    m = re.fullmatch(r"([A-Z]{1,5})\.(U|W|WS|R)", t)
    if m:
        out.add(m.group(1) + {"U": "-UN", "W": "-WT", "WS": "-WT", "R": "-RI"}[m.group(2)])
    m = re.fullmatch(r"([A-Z]{1,5})\.([A-C]|V)", t)
    if m:
        out.add(f"{m.group(1)}-{m.group(2)}")
    return out


def listed(tickers_file, extra=()):
    """Every name a line of tickers.txt may have, and the ones a job always needs. None: the file can't be read."""
    try:
        lines = Path(tickers_file).read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None
    out = set()
    for x in list(lines) + list(extra):
        out |= forms(x)
    return out


def _read(p, default=None):
    try:
        return json.loads(Path(p).read_text())
    except (OSError, ValueError):
        return default


def _about(kind, doc):
    """What the kept file holds, for its card."""
    if kind == "history" and isinstance(doc, list) and doc:
        rows = [r for r in doc if isinstance(r, dict) and r.get("date")]
        last = next((r for r in reversed(rows) if r.get("close") is not None), None)
        return {"rows": len(rows), "first": rows[0]["date"] if rows else None, "last": last["date"] if last else None, "close": last["close"] if last else None}
    if isinstance(doc, dict):
        return {k: doc.get(k) for k in ("updated", "fetchedAt", "name", "source") if doc.get(k)}
    return {}


def _row(data, tic):
    """Its last row in master.json, if it is still there."""
    m = _read(data / "master.json")
    rows = m if isinstance(m, list) else (m or {}).get("rows") or []
    r = next((r for r in rows if isinstance(r, dict) and str(r.get("ticker") or "").upper() == tic), None)
    return {k: r[k] for k in KEEP_ROW if r.get(k) not in (None, "")} if r else None


def set_aside(root, kind, path, why, now=None, log=_say):
    """Move one file into the archive and write the ticker's card. -> True when it is safe there."""
    data, path, now = Path(root) / "data", Path(path), now or now_iso()
    try:
        body = path.read_bytes()
        folder = data / "archive" / kind
        folder.mkdir(parents=True, exist_ok=True)
        dest = folder / path.name
        if dest.exists() and dest.read_bytes() != body:
            n = 1
            while dest.exists() and dest.read_bytes() != body:
                dest = folder / f"{path.stem}.{now[:10].replace('-', '')}{'' if n == 1 else f'-{n}'}.json"
                n += 1
        if dest.exists():
            path.unlink()                                              # the same bytes are in the archive already
        else:
            os.replace(path, dest)
        if dest.read_bytes() != body:
            raise OSError("the kept copy differs")
    except OSError as e:
        log(f"  ! {path.name} stays where it is: {e}")
        return False
    if kind == "people":
        return True
    tic = path.stem.upper()
    card = data / "archive" / f"{path.stem}.json"
    c = _read(card)
    if not isinstance(c, dict) or c.get("schema") != SCHEMA:
        if card.exists():                                              # z195's hand-made copy of a retired ticker: it keeps its content, under another name
            keep, n = card.with_name(f"{path.stem}.kept.json"), 1
            while keep.exists():
                n += 1
                keep = card.with_name(f"{path.stem}.kept{n}.json")
            os.replace(card, keep)
        c = {"schema": SCHEMA, "ticker": tic, "setAsideAt": now, "files": {}}
    try:
        doc = json.loads(body)
    except ValueError:
        doc = None
    entry = dict({"path": str(dest.relative_to(Path(root))), "at": now, "why": why}, **{k: v for k, v in _about(kind, doc).items() if v is not None})
    had = c["files"].get(kind)
    if had and had.get("path") != entry["path"]:
        c.setdefault("earlier", []).append(dict(had, kind=kind))
    c["files"][kind] = entry
    row = _row(data, tic)
    if row:
        c["lastRow"] = row
    if not c.get("name"):
        n = (row or {}).get("name") or (doc.get("name") if isinstance(doc, dict) else None)
        if n:
            c["name"] = n
    card.write_text(json.dumps(c, indent=1, ensure_ascii=False) + "\n")
    return True


def orphans(root, kind, valid):
    """-> (files of tickers that aren't listed, all the folder's files)"""
    d = (Path(root) / "data").joinpath(*PLACES[kind])
    files = [p for p in sorted(d.glob("*.json")) if not p.name.startswith("_")] if d.exists() else []
    return [p for p in files if p.stem.upper() not in valid], files


def held_back(kind, gone, files, valid):
    """Why these files are left alone, or None."""
    if valid is None or len(valid) < MIN_UNIVERSE:
        return f"tickers.txt has only {len(valid or ())} names and looks cut short"
    if len(gone) > MANY and len(gone) > SHARE * len(files) and os.environ.get("PRUNE_MANY") != "1":
        return f"{len(gone)} of {len(files)} {kind} files have no line in tickers.txt: that many waits for a person (the clean-up workflow with 'many' ticked)"
    if not saves():
        return "this job does not save data/archive/, and nothing is removed without a copy"
    return None


def prune(root, kind, valid, why="its line was taken out of data/tickers.txt", log=_say, now=None):
    """Set aside every file of `kind` whose ticker isn't in `valid` (upper case). -> the tickers moved."""
    valid = None if valid is None else {str(t).upper() for t in valid}
    gone, files = orphans(root, kind, valid or set())
    if not gone:
        return []
    stop = held_back(kind, gone, files, valid)
    names = ", ".join(p.stem for p in gone[:20]) + (" …" if len(gone) > 20 else "")
    if stop:
        said = f"{len(gone)} {kind} file(s) left where they are ({names}): {stop}"
        if "waits for a person" in stop or "cut short" in stop:
            print(f"::warning::{said}", flush=True)                    # an annotation on the run: it must open the line
        else:
            log(said)
        return []
    done = [p.stem.upper() for p in gone if set_aside(root, kind, p, why, now, log)]
    if done:
        log(f"{len(done)} {kind} file(s) set aside in data/archive/: {names}")
    return done
