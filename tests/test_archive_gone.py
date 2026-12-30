#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-CORE, TRAPP2, TRAPP2-2, TRAPP2-3, TRAPP2-4
#  >>> FILE PATH:   tests/test_archive_gone.py   (the same file everywhere)
#
#  z373 - a ticker taken out of tickers.txt keeps its files: moved to data/archive/, never deleted (pipeline/archive_gone.py),
#  in every job that used to delete them. Each test runs the repo's own scripts on a made-up book in a temporary folder.
#  Stdlib only, no network: python tests/test_archive_gone.py
# ============================================================
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
PIPE = HERE / "pipeline"
NOW = "2026-12-30T20:00:00Z"
KEEP = [f"T{i:02d}" for i in range(30)]


def put(p, doc):
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(doc if isinstance(doc, str) else json.dumps(doc))
    return p


class Book(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.data = self.root / "data"
        (self.root / "pipeline").mkdir()
        for f in PIPE.glob("*.py"):
            shutil.copy(f, self.root / "pipeline")
        if (PIPE / "lib").is_dir():
            shutil.copytree(PIPE / "lib", self.root / "pipeline" / "lib")
        put(self.data / "tickers.txt", "# the book\n" + "\n".join(KEEP) + "\nBRK.B\nABR$D   # a preferred\n")
        for t in KEEP + ["BRK-B", "ABR-PD", "SPY", "GONE"]:
            put(self.data / "history" / f"{t}.json", [{"date": "2026-10-01", "close": 1.0}, {"date": "2026-12-10", "close": 14.0}, {"date": "2026-12-11", "close": None}])
        for t in KEEP + ["GONE"]:
            put(self.data / "company" / f"{t}.json", {"ticker": t, "name": f"{t} Corp"})
            put(self.data / "financials" / f"{t}.json", {"ticker": t, "updated": "2026-11-01"})
            put(self.data / "leadership" / "by_ticker" / f"{t}.json", {"ticker": t, "people": []})
        put(self.data / "company" / "_manifest.json", {"tickers": {}})
        put(self.data / "leadership" / "by_person" / "ann-gone.json", {"slug": "ann-gone"})
        put(self.data / "leadership" / "_manifest.json", {"index": [{"slug": "ann-gone", "tickers": ["GONE"]}, {"slug": "bob", "tickers": ["T01", "GONE"]}]})
        put(self.data / "master.json", {"rows": [{"ticker": "GONE", "name": "Gone Corp", "price": 13.99, "exchange": "NYQ", "bars": [1, 2]}, {"ticker": "T01", "price": 1}]})
        put(self.data / "history_manifest.json", {"count": 2, "years": 20, "tickers": ["GONE", "T01"], "by_ticker": {"GONE": {"rows": 3}, "T01": {"rows": 3}}})
        self.env = {k: os.environ.pop(k, None) for k in ("ARCHIVE_GONE", "PRUNE_MANY", "DRY_RUN")}

    def tearDown(self):
        for k, v in self.env.items():
            os.environ.pop(k, None)
            if v is not None:
                os.environ[k] = v
        self.tmp.cleanup()

    def load(self, name):
        for m in ("yfinance", "requests", "pandas"):
            try:
                __import__(m)
            except ImportError:
                sys.modules[m] = types.ModuleType(m)
        for m in ("archive_gone", name):
            sys.modules.pop(m, None)
        sys.path.insert(0, str(self.root / "pipeline"))
        try:
            spec = importlib.util.spec_from_file_location(name, self.root / "pipeline" / f"{name}.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            import archive_gone                                       # noqa: F401 - the book's own copy stays loaded
            return mod
        finally:
            sys.path.remove(str(self.root / "pipeline"))

    def names(self, *where):
        return {p.stem for p in self.data.joinpath(*where).glob("*.json") if not p.name.startswith("_")}

    def clean(self, **env):
        return subprocess.run([sys.executable, str(self.root / "pipeline" / "cleanup_history_orphans.py")], capture_output=True, text=True, env=dict(os.environ, **env))


class TheModule(Book):
    def test_the_file_is_moved_as_it_is_with_a_card(self):
        ag = self.load("archive_gone")
        p = self.data / "history" / "GONE.json"
        body = p.read_bytes()
        self.assertTrue(ag.set_aside(self.root, "history", p, "why", NOW, log=lambda m: None))
        self.assertFalse(p.exists())
        self.assertEqual((self.data / "archive" / "history" / "GONE.json").read_bytes(), body)
        c = json.loads((self.data / "archive" / "GONE.json").read_text())
        self.assertEqual((c["schema"], c["name"], c["setAsideAt"]), ("valuatio-archive/v1", "Gone Corp", NOW))
        self.assertEqual(c["files"]["history"], {"path": "data/archive/history/GONE.json", "at": NOW, "why": "why", "rows": 3, "first": "2026-10-01", "last": "2026-12-10", "close": 14.0})
        self.assertEqual(c["lastRow"], {"name": "Gone Corp", "price": 13.99, "exchange": "NYQ"})

    def test_nothing_in_the_archive_is_overwritten(self):
        ag = self.load("archive_gone")
        q = lambda doc, now: ag.set_aside(self.root, "history", put(self.data / "history" / "GONE.json", doc), "w", now, log=lambda m: None)
        for doc, now in (([1], NOW), ([2], NOW), ([3], NOW), ([3], "2027-01-05T00:00:00Z")):
            self.assertTrue(q(doc, now))
        kept = {p.name: json.loads(p.read_text()) for p in (self.data / "archive" / "history").glob("*.json")}
        self.assertEqual({json.dumps(v) for v in kept.values()}, {"[1]", "[2]", "[3]"})
        self.assertIn("GONE.20261230.json", kept)
        c = json.loads((self.data / "archive" / "GONE.json").read_text())
        self.assertEqual(json.loads((self.root / c["files"]["history"]["path"]).read_text()), [3])
        self.assertTrue(c["earlier"])

    def test_either_form_of_a_name_belongs_to_its_line(self):
        ag = self.load("archive_gone")
        self.assertEqual(ag.forms("brk.b  # class b"), {"BRK.B", "BRK-B"})
        self.assertEqual(ag.forms("ABR$D"), {"ABR$D", "ABR-PD"})
        self.assertEqual(ag.forms("NC.PA"), {"NC.PA"})
        self.assertEqual(ag.forms("# only a comment"), set())
        self.assertIsNone(ag.listed(self.data / "nothing.txt"))


class TheJobs(Book):
    def test_history_job(self):
        fh = self.load("fetch_history")
        refs = [t for t in fh.load_tickers()]
        self.assertEqual(fh.prune_orphans(refs), [], "a job that doesn't save the archive moves nothing")
        self.assertIn("GONE", self.names("history"))
        os.environ["ARCHIVE_GONE"] = "1"
        self.assertEqual(fh.prune_orphans(refs), ["GONE"])
        self.assertEqual(self.names("history"), set(KEEP) | {"BRK-B", "ABR-PD", "SPY"})
        self.assertEqual(self.names("archive", "history"), {"GONE"})

    def test_a_short_tickers_file_moves_nothing(self):
        fh = self.load("fetch_history")
        os.environ["ARCHIVE_GONE"] = "1"
        put(self.data / "tickers.txt", "T01\nT02\n")
        before = self.names("history")
        self.assertEqual(fh.prune_orphans(fh.load_tickers()), [])
        self.assertEqual(self.names("history"), before)
        os.environ["PRUNE_MANY"] = "1"                                 # a person said so
        self.assertGreater(len(fh.prune_orphans(fh.load_tickers())), 25)

    def test_company_job(self):
        cf = self.load("fetch_company_facts")
        self.assertEqual(cf.prune_orphans(KEEP), [])
        os.environ["ARCHIVE_GONE"] = "1"
        self.assertEqual(cf.prune_orphans(KEEP), ["GONE"])
        self.assertEqual(self.names("company"), set(KEEP))
        self.assertTrue((self.data / "company" / "_manifest.json").exists())
        self.assertEqual(self.names("archive", "company"), {"GONE"})

    def test_leadership_job(self):
        ct = self.load("fetch_ceo_tracker")
        (self.data / "company" / "GONE.json").unlink()
        ct.prune_orphans()
        self.assertIn("GONE", self.names("leadership", "by_ticker"), "left where it is without the archive")
        self.assertEqual(len(json.loads((self.data / "leadership" / "_manifest.json").read_text())["index"]), 2)
        os.environ["ARCHIVE_GONE"] = "1"
        ct.prune_orphans()
        self.assertEqual(self.names("leadership", "by_ticker"), set(KEEP))
        self.assertEqual(self.names("archive", "leadership"), {"GONE"})
        self.assertEqual(self.names("archive", "people"), {"ann-gone"})
        self.assertEqual(json.loads((self.data / "leadership" / "_manifest.json").read_text())["index"], [{"slug": "bob", "tickers": ["T01"]}])

    def test_no_script_deletes_a_company_file(self):
        for f in ("fetch_history.py", "fetch_company_facts.py", "fetch_ceo_tracker.py", "cleanup_history_orphans.py"):
            self.assertNotIn(".unlink(", (PIPE / f).read_text(), f)


class TheCleanUp(Book):
    def test_dry_run_lists_and_moves_nothing(self):
        r = self.clean()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("GONE (history, company, financials, leadership)", r.stdout)
        self.assertIn("1 ticker(s) would be set aside", r.stdout)
        self.assertFalse((self.data / "archive").exists())

    def test_a_real_run_moves_every_kind_and_fixes_the_manifest(self):
        r = self.clean(DRY_RUN="false", ARCHIVE_GONE="1")
        self.assertEqual(r.returncode, 0, r.stderr)
        for k, live in (("history", ("history",)), ("company", ("company",)), ("financials", ("financials",)), ("leadership", ("leadership", "by_ticker"))):
            self.assertEqual(self.names("archive", k), {"GONE"}, k)
            self.assertNotIn("GONE", self.names(*live))
        m = json.loads((self.data / "history_manifest.json").read_text())
        self.assertEqual((m["tickers"], m["count"], m["years"]), (["T01"], 1, 20))
        self.assertEqual(set(json.loads((self.data / "archive" / "GONE.json").read_text())["files"]), {"history", "company", "financials", "leadership"})
        self.assertIn("nothing to set aside", self.clean().stdout)

    def test_a_real_run_without_the_archive_moves_nothing(self):
        r = self.clean(DRY_RUN="false")
        self.assertIn("left where they are", r.stdout)
        self.assertIn("GONE", self.names("history"))
        self.assertFalse((self.data / "archive").exists())

    def test_an_older_hand_made_copy_keeps_its_content(self):
        """z195's habit: a retired ticker's data copied by hand to data/archive/<T>.json. The card takes that name; the copy stays."""
        put(self.data / "archive" / "GONE.json", {"note": "kept by hand", "marks": [83]})
        os.environ["ARCHIVE_GONE"] = "1"
        ag = self.load("archive_gone")
        self.assertTrue(ag.set_aside(self.root, "history", self.data / "history" / "GONE.json", "a test", log=lambda m: None))
        self.assertTrue(ag.set_aside(self.root, "company", self.data / "company" / "GONE.json", "a test", log=lambda m: None))
        self.assertEqual(json.loads((self.data / "archive" / "GONE.kept.json").read_text())["marks"], [83])
        self.assertEqual(sorted(json.loads((self.data / "archive" / "GONE.json").read_text())["files"]), ["company", "history"])


class TheWorkflows(unittest.TestCase):
    """A job may only set files aside when its commit step saves data/archive/."""
    def test_every_job_that_says_so_commits_the_archive(self):
        flows = sorted((HERE / ".github" / "workflows").glob("*.yml"))
        said = 0
        for f in flows:
            s = f.read_text()
            if "ARCHIVE_GONE" in s:
                said += 1
                self.assertRegex(s, r"ARCHIVE_GONE: ['\"]1['\"]", f.name)
                adds = [x for x in s.splitlines() if ("git add -A" in x or x.strip().startswith("OWN=")) and "data/" in x and not x.strip().startswith("#")]
                self.assertTrue(adds and all("data/archive/" in x for x in adds), f"{f.name}: {adds}")
        if (HERE / "data" / "tickers.txt").exists():                   # a book, not TRAPP2-CORE
            self.assertGreaterEqual(said, 6)


if __name__ == "__main__":
    unittest.main()
