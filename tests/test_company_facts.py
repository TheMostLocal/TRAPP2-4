#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-4
#  >>> FILE PATH:   tests/test_company_facts.py
#
#  z262 - the company-facts fetch finds the COMPANY (stdlib + requests stubbed, no network):
#    python tests/test_company_facts.py
#  The SEC's company number first; the text search keeps only a candidate that is the company; a match that isn't is
#  written as no entity; each run fetches a wrong file on hand again first. 12-22: UNH was the University of New Hampshire.
# ============================================================
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pipeline"))
import fetch_company_facts as fcf                                  # noqa: E402

ROWS = [{"ticker": "UNH", "name": "UnitedHealth Group Incorporated", "web_url": "https://www.unitedhealthgroup.com",
         "country": "United States", "industry": "Healthcare Plans"},
        {"ticker": "IBM", "name": "International Business Machines Corporation", "web_url": "https://www.ibm.com",
         "country": "United States"},
        {"ticker": "DELL", "name": "Dell Technologies Inc.", "web_url": "https://www.dell.com", "country": "United States"}]
UNH_FACTS = {"name": "UnitedHealth Group", "description": "American health care company", "website": "https://www.unitedhealthgroup.com",
             "executives": [{"name": "Stephen Hemsley", "role": "CEO"}], "board": [], "founders": [], "products": [], "countries": []}


class Resp:
    def __init__(self, code, body=None):
        self.status_code, self._b = code, body

    def json(self):
        return self._b


class Fetch(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        (self.tmp / "company").mkdir()
        (self.tmp / "master.json").write_text(json.dumps(ROWS))
        self.saved = (fcf.COMPANY_DIR, fcf.MASTER_FILE, fcf.TICKERS_FILE, fcf.requests.get, fcf.sparql_query,
                      fcf.fetch_company_facts, fcf.time.sleep, fcf.log, dict(fcf._CIK), fcf.MANIFEST_FILE)
        fcf.COMPANY_DIR, fcf.MASTER_FILE = self.tmp / "company", self.tmp / "master.json"
        fcf.MANIFEST_FILE = self.tmp / "company" / "_manifest.json"          # never the book's own manifest
        fcf.TICKERS_FILE = self.tmp / "tickers.txt"
        fcf.time.sleep = lambda s: None
        self.logs, self.queries = [], []
        fcf.log = lambda m: self.logs.append(str(m))
        fcf._CIK.clear()

    def tearDown(self):
        (fcf.COMPANY_DIR, fcf.MASTER_FILE, fcf.TICKERS_FILE, fcf.requests.get, fcf.sparql_query,
         fcf.fetch_company_facts, fcf.time.sleep, fcf.log, cik, fcf.MANIFEST_FILE) = self.saved
        fcf._CIK.clear()
        fcf._CIK.update(cik)

    def wire(self, ciks=None, sparql=None, search=None, facts=None):
        def get(url, params=None, headers=None, timeout=None):
            if "/data/sec/" in url:
                t = url.rsplit("/", 1)[1].replace(".json", "")
                return Resp(200, {"cik": (ciks or {})[t]}) if t in (ciks or {}) else Resp(404)
            if params and params.get("action") == "wbsearchentities":
                return Resp(200, {"search": (search or {}).get(params["search"], [])})
            return Resp(404)

        def sq(q, retries=4):
            self.queries.append(q)
            for key, ans in (sparql or {}).items():
                if key in q:
                    return ans
            return {"results": {"bindings": []}}
        fcf.requests.get, fcf.sparql_query = get, sq
        fcf.fetch_company_facts = lambda qid, t: dict((facts or {})[qid])

    @staticmethod
    def hit(qid, label):
        return {"results": {"bindings": [{"company": {"value": f"http://www.wikidata.org/entity/{qid}"},
                                          "companyLabel": {"value": label}}]}}

    def test_the_sec_number_first(self):
        self.wire(ciks={"UNH": 731766}, sparql={'"0000731766"': self.hit("Q2103926", "UnitedHealth Group")},
                  facts={"Q2103926": UNH_FACTS})
        ok, msg = fcf.fetch_ticker("UNH", fcf.row_for(fcf.load_rows(), "UNH"))
        self.assertTrue(ok, msg)
        d = json.loads((fcf.COMPANY_DIR / "UNH.json").read_text())
        self.assertEqual((d["qid"], d["matchedBy"], d["cik"], d["name"]), ("Q2103926", "cik", "0000731766", "UnitedHealth Group"))
        self.assertIn("wdt:P5531", self.queries[0])
        self.assertIn("by cik", msg)

    def test_the_search_keeps_only_the_company(self):
        uni = [{"id": "Q49207", "label": "University of New Hampshire", "description": "public research university in New Hampshire"}]
        self.wire(search={"UNH": uni}, sparql={"ASK": {"boolean": True}})
        ok, msg = fcf.fetch_ticker("UNH", fcf.row_for(fcf.load_rows(), "UNH"))
        self.assertFalse(ok)
        self.assertEqual(msg, "no Wikidata QID found")
        d = json.loads((fcf.COMPANY_DIR / "UNH.json").read_text())
        self.assertTrue(d["_noEntity"] and d["name"] is None)
        self.assertFalse(any(q.startswith("ASK") for q in self.queries), "the university never reached the business check")

    def test_a_match_that_is_not_the_company_is_written_as_none(self):
        self.wire(sparql={'wdt:P249 "DELL"': self.hit("Q5254041", "Dell Publishing")},
                  facts={"Q5254041": {"name": "Dell Publishing", "description": "American publisher of books, magazines and comic books",
                                      "website": "http://bantam-dell.atrandom.com/", "executives": [], "board": [],
                                      "founders": [], "products": [], "countries": []}})
        ok, msg = fcf.fetch_ticker("DELL", fcf.row_for(fcf.load_rows(), "DELL"))
        self.assertFalse(ok)
        self.assertIn("is not this company", msg)
        d = json.loads((fcf.COMPANY_DIR / "DELL.json").read_text())
        self.assertEqual((d["_noEntity"], d["_rejected"]["qid"], d["_rejected"]["how"]), (True, "Q5254041", "ticker"))

    def test_the_listing_query_is_us_only_and_live(self):
        self.wire()
        fcf.find_qid_for_ticker("BRK-B", {"name": "Berkshire Hathaway Inc."})
        q = next(x for x in self.queries if "pq:P249" in x and "VALUES ?ex" in x)
        self.assertIn('pq:P249 "BRK.B"', q)
        self.assertIn("wd:Q13677 wd:Q82059", q)
        self.assertIn("FILTER NOT EXISTS", q)
        self.queries.clear()
        fcf.find_qid_for_ticker("7203.T", {"name": "Toyota Motor Corporation"})
        self.assertFalse(any("VALUES ?ex" in x for x in self.queries), "a Tokyo listing skips the US query")

    def test_z263_the_facts_query_reads_current_officers_only(self):
        seen = []
        fcf.sparql_query = lambda q, retries=4: (seen.append(q) or {"results": {"bindings": []}})
        saved = self.saved[5]                                            # the real fetch_company_facts
        saved("Q37156", "IBM")
        q = seen[0]
        for prop, var in (("P169", "ceo"), ("P488", "chair"), ("P3320", "board")):
            self.assertIn(f"p:{prop} ?{var}St", q)
            self.assertIn(f"FILTER NOT EXISTS {{ ?{var}St pq:P582 ?{var}End }}", q)
            self.assertIn(f"FILTER(?{var}Rk != wikibase:DeprecatedRank)", q)
            self.assertNotIn(f"wdt:{prop} ", q)

    def test_z263_a_file_written_before_is_fetched_again_after_the_wrong_ones(self):
        rows = [dict(r) for r in ROWS] + [{"ticker": "KO", "name": "The Coca-Cola Company", "web_url": "https://www.coca-colacompany.com",
                                           "country": "United States"}]
        fcf.MASTER_FILE.write_text(json.dumps(rows))
        fresh = "2099-01-01T00:00:00Z"
        files = {"UNH": {"name": "University of New Hampshire", "description": "public research university", "website": "https://www.unh.edu/"},
                 "IBM": {"name": "IBM", "website": "https://www.ibm.com/"},
                 "KO": {"name": "The Coca-Cola Company", "website": "https://www.coca-colacompany.com/", "officers": "current", "matchedBy": "cik"},
                 "DELL": {"ticker": "DELL", "_noEntity": True, "name": None}}
        for t, d in files.items():
            (fcf.COMPANY_DIR / f"{t}.json").write_text(json.dumps(dict(d, ticker=t, fetchedAt=fresh)))
        fcf.TICKERS_FILE.write_text("IBM\nKO\nUNH\nDELL\n")
        calls = []
        saved_ft = fcf.fetch_ticker
        fcf.fetch_ticker = lambda t, row=None: (calls.append(t) or (True, "ok"))
        sys.modules["human_corrections"] = types.SimpleNamespace(apply_leadership_to_dir=lambda d, t: {})
        try:
            fcf.main()
        finally:
            fcf.fetch_ticker = saved_ft
            sys.modules.pop("human_corrections", None)
        self.assertEqual(calls, ["UNH", "IBM"], "the wrong file first, then the one written before z263; KO (current) and the marker left")
        self.assertTrue(any("z263: 1 profile(s) written before z263" in m for m in self.logs), self.logs)

    def test_each_run_fetches_a_wrong_file_first(self):
        (fcf.COMPANY_DIR / "UNH.json").write_text(json.dumps({"ticker": "UNH", "qid": "Q49207", "name": "University of New Hampshire",
                                                              "description": "public research university", "website": "https://www.unh.edu/",
                                                              "fetchedAt": "2099-01-01T00:00:00Z"}))
        (fcf.COMPANY_DIR / "IBM.json").write_text(json.dumps({"ticker": "IBM", "qid": "Q37156", "name": "IBM", "website": "https://www.ibm.com/",
                                                              "officers": "current", "fetchedAt": "2099-01-01T00:00:00Z"}))
        fcf.TICKERS_FILE.write_text("IBM\nUNH\n")
        calls = []
        saved_ft = fcf.fetch_ticker
        fcf.fetch_ticker = lambda t, row=None: (calls.append((t, (row or {}).get("name"))) or (True, "ok"))
        sys.modules["human_corrections"] = types.SimpleNamespace(apply_leadership_to_dir=lambda d, t: {})
        try:
            fcf.main()
        finally:
            fcf.fetch_ticker = saved_ft
            sys.modules.pop("human_corrections", None)
        self.assertEqual(calls, [("UNH", "UnitedHealth Group Incorporated")], "the wrong file re-fetched, IBM's left fresh")
        self.assertTrue(any("1 profile(s) on file are not their company - fetched again first: UNH" in m for m in self.logs), self.logs)


if __name__ == "__main__":
    unittest.main(verbosity=1)
