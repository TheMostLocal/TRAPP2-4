#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-4 (and TRAPP2-5, TRAPP2-6)
#  >>> FILE PATH:   tests/test_push_size.py
#
#  z379 - WHAT MADE THIS REPOSITORY GROW 180 TO 300 MB A WEEK. A push packs each changed file against an earlier version,
#  and Git picks that version by a short hash of the file's name. About 600 of the 1,612 data/history/<T>.json files share
#  their hash with others, so each of them was sent and stored whole every night though one row had changed: 20.6 MB for the
#  history commit of 12-30, 0.1 MB with pack.usePathWalk (each file against its own earlier version).
#  Every job that pushes says so before its push; the quote loop's pushes are TRAPP2-CORE's intraday_loop.sh.
#  Offline: python3 tests/test_push_size.py
# ============================================================
import re
import unittest
from pathlib import Path

FLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"


class PushSize(unittest.TestCase):
    def test_every_job_that_pushes_packs_by_path(self):
        seen = 0
        for p in sorted(FLOWS.glob("*.yml")):
            code = [ln for ln in p.read_text().splitlines() if not ln.lstrip().startswith("#")]
            push = next((i for i, ln in enumerate(code) if re.search(r"\bgit push\b", ln)), None)
            if push is None:
                continue
            seen += 1
            self.assertTrue(any("git config pack.usePathWalk true" in ln for ln in code[:push]), f"{p.name}: set it before the push")
        self.assertGreaterEqual(seen, 9)


if __name__ == "__main__":
    unittest.main()
