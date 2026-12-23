# ============================================================
#  >>> DESTINATION: every GitHub book (TRAPP2, TRAPP2-2, TRAPP2-3, TRAPP2-4)
#  >>> FILE PATH:   tests/test_fetch_history.py
#  z269 - the history writer: no row without a close. Yahoo has a session's volume before its close; 'not close' let a
#  NaN through, _finite() wrote it as close: null and fresh bars win per date - TRAPP2-4's nightly run wrote ~90 % of its
#  newest rows that way every evening (12-19 to 12-23: GPGI 12-22 close null, volume 1,081,718). Now: a NaN close is never
#  a bar; the newest settled close comes from the book's own day tape (data/bars/<day>/<T>.json 'oc', else the next
#  session's 'pc') until Yahoo has it; a healthy stored file fetches a short window. Offline (yfinance stubbed), < 1 s.
# ============================================================
import json
import math
import sys
import tempfile
import types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipeline"))
if "yfinance" not in sys.modules:                       # the workflow installs it; the test never calls Yahoo
    sys.modules["yfinance"] = types.ModuleType("yfinance")

import fetch_history as fh  # noqa: E402

NAN = float("nan")


class Idx:
    def __init__(self, d):
        self.d = d

    def strftime(self, fmt):
        return self.d


class DF:
    def __init__(self, rows):
        self.rows = rows
        self.empty = not rows

    def iterrows(self):
        for d, c, v in self.rows:
            yield Idx(d), {"Close": c, "Volume": v}


def with_dirs(fn):
    def run():
        with tempfile.TemporaryDirectory() as d:
            old = (fh.HISTORY_DIR, fh.BARS_DIR)
            fh.HISTORY_DIR, fh.BARS_DIR = Path(d) / "history", Path(d) / "bars"
            fh.HISTORY_DIR.mkdir()
            fh.BARS_DIR.mkdir()
            fh.NAN_ROWS.clear()
            fh.TAPE_FILLS.clear()
            try:
                fn()
            finally:
                fh.HISTORY_DIR, fh.BARS_DIR = old
    run.__name__ = fn.__name__
    return run


def tape(day, t, **k):
    p = fh.BARS_DIR / day
    p.mkdir(parents=True, exist_ok=True)
    (p / f"{t}.json").write_text(json.dumps(dict({"date": day, "interval": "5m"}, **k)))


def fake_yahoo(rows, seen=None):
    def ticker(t):
        class T:
            def history(self, start, end, interval, auto_adjust):
                if seen is not None:
                    seen.append((t, start, end))
                return DF(rows)
        return T()
    fh.yf.Ticker = ticker


@with_dirs
def test_a_nan_close_is_never_a_bar():
    fake_yahoo([("2026-12-18", 16.92, 2087100), ("2026-12-21", 17.06, 1128900), ("2026-12-22", NAN, 1081718)])
    bars = fh.fetch_one("GPGI", 20, retries=0)
    assert [b["date"] for b in bars] == ["2026-12-18", "2026-12-21"], bars
    assert fh.NAN_ROWS["GPGI"] == {"2026-12-22": 1081718}
    fake_yahoo([("2026-12-22", NAN, 5)])
    assert fh.fetch_one("ZZZ", 20, retries=0) is None, "only no-close rows: nothing to write"
    assert fh.NAN_ROWS["ZZZ"] == {"2026-12-22": 5}
    fake_yahoo([("2026-12-21", 0.0, 9), ("2026-12-22", 5.5, float("nan"))])
    assert fh.fetch_one("V0", 20, retries=0) == [{"date": "2026-12-22", "close": 5.5, "volume": 0}], "a NaN volume is 0"


@with_dirs
def test_the_newest_close_from_the_day_tape():
    tape("2026-12-22", "GPGI", pc=17.06, oo=16.86, oc=17.23, b=[[1, 1, 1, 1, 1, 100], [2, 1, 1, 1, 1, 240136]])
    tape("2026-12-23", "GPGI", pc=17.23, oo=17.26, oc=None, b=[[3, 1, 1, 1, 1, 251]])
    fh.NAN_ROWS["GPGI"] = {"2026-12-22": 1081718}
    bars = [{"date": "2026-12-18", "close": 16.92, "volume": 2087100}, {"date": "2026-12-21", "close": 17.06, "volume": 1128900}]
    out = fh.fill_from_tape("GPGI", bars, today=date(2026, 12, 23))
    assert out[-1] == {"date": "2026-12-22", "close": 17.23, "volume": 1081718, "src": "tape"}, out[-1]
    assert len(out) == 3 and fh.TAPE_FILLS == {"GPGI": ["2026-12-22"]}, "today (12-23) is never filled - its session isn't settled"
    fh.TAPE_FILLS.clear()
    fh.NAN_ROWS.clear()
    out = fh.fill_from_tape("GPGI", bars, today=date(2026, 12, 23))
    assert out[-1]["close"] == 17.23 and out[-1]["volume"] == 240236, "no Yahoo volume: the tape's 5-minute sum"
    tape("2026-12-22", "NOOC", pc=10.0, oc=None, b=[])
    tape("2026-12-23", "NOOC", pc=10.4, oc=None, b=[])
    assert fh.tape_row("NOOC", "2026-12-22")["close"] == 10.4, "no 'oc': the next session's prior close"
    assert fh.tape_row("NONE", "2026-12-22") is None
    assert fh.fill_from_tape("NONE", bars, today=date(2026, 12, 23)) == bars, "no tape: nothing added"


@with_dirs
def test_merge_tape_never_beats_yahoo_and_yahoo_replaces_tape():
    p = fh.HISTORY_DIR / "GPGI.json"
    p.write_text(json.dumps([{"date": "2026-12-21", "close": 17.06, "volume": 1}, {"date": "2026-12-22", "close": None, "volume": 1081718}]))
    m = fh.write_merged("GPGI", [{"date": "2026-12-22", "close": 17.23, "volume": 1081718, "src": "tape"}])
    assert m[-1]["src"] == "tape" and m[-1]["close"] == 17.23 and all(b.get("close") for b in m), "the null row is gone"
    assert fh.needs_refetch("GPGI"), "a tape close in the tail asks Yahoo again"
    m = fh.write_merged("GPGI", [{"date": "2026-12-22", "close": 17.2, "volume": 1081800}])
    assert m[-1] == {"date": "2026-12-22", "close": 17.2, "volume": 1081800}, "Yahoo's settled close replaces the tape's"
    m = fh.write_merged("GPGI", [{"date": "2026-12-22", "close": 17.23, "volume": 5, "src": "tape"}])
    assert m[-1]["close"] == 17.2 and "src" not in m[-1], "a tape close never replaces Yahoo's"
    assert not fh.needs_refetch("GPGI")
    raw = p.read_text()
    assert "NaN" not in raw and "null" not in raw


@with_dirs
def test_short_window_for_a_healthy_file():
    days = [date(2026, 12, 22) - timedelta(days=i) for i in range(140)]
    rows = [{"date": d.isoformat(), "close": round(10 + i / 100, 4), "volume": 1} for i, d in enumerate(sorted(x for x in days if x.weekday() < 5))]
    (fh.HISTORY_DIR / "OK.json").write_text(json.dumps(rows))
    w = fh.short_window("OK")
    age = (datetime.now(timezone.utc).date() - date(2026, 12, 22)).days
    assert w == max(fh.SHORT_DAYS, age + 10), (w, age)
    (fh.HISTORY_DIR / "FEW.json").write_text(json.dumps(rows[:30]))
    assert fh.short_window("FEW") is None, "a short file fetches its full history"
    split = rows[:-1] + [dict(rows[-1], close=round(rows[-2]["close"] / 10, 4))]
    (fh.HISTORY_DIR / "SPLIT.json").write_text(json.dumps(split))
    assert fh.short_window("SPLIT") is None, "a split-like jump fetches everything again (z166)"
    assert fh.short_window("MISSING") is None
    seen = []
    fake_yahoo([("2026-12-22", 12.0, 1)], seen)
    fh.fetch_one("OK", 20, retries=0, days=40)
    fh.fetch_one("OK", 20, retries=0)
    (s1, e1), (s2, e2) = (datetime.fromisoformat(seen[0][1]), datetime.fromisoformat(seen[0][2])), (datetime.fromisoformat(seen[1][1]), datetime.fromisoformat(seen[1][2]))
    assert (e1 - s1).days == 40 and (e2 - s2).days > 7000, ((e1 - s1).days, (e2 - s2).days)


if __name__ == "__main__":                       # plain-python runner
    ok = fail = 0
    for name, fn in sorted((k, v) for k, v in dict(globals()).items() if k.startswith("test_") and callable(v)):
        try:
            fn()
            ok += 1
            print(f"PASS {name}")
        except Exception as ex:                  # noqa: BLE001
            fail += 1
            print(f"FAIL {name}: {type(ex).__name__} {ex}")
    print(f"\n{ok} passed, {fail} failed")
    sys.exit(1 if fail else 0)
