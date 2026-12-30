# TRAPP2-4 - financials, real estate, and NYSE names without a sector

Book repo #5 of Valuatio (TRAPP2), the same pipeline as TRAPP2-3. It started (z178, 2026-11-07) with the NYSE-listed equities
that weren't in the app: 1,622 tickers. On 2026-12-30 it was split, so that no book holds more than 800 (z377 to z379, z409):
**497 tickers** (`data/tickers.txt`) stay here.

| Book | Sectors |
|---|---|
| TRAPP2-4 | Financial Services, Real Estate, listed names without a sector, 12 Korean small caps (`.KS` KOSPI / `.KQ` KOSDAQ, z230) |
| TRAPP2-5 | Industrials, Energy, Basic Materials, Utilities |
| TRAPP2-6 | Technology, Healthcare, Consumer Cyclical, Consumer Defensive, Communication Services |

A ticker is in **one** book only. The scripts in `pipeline/` and `tests/` are the same files in all three: change them together.
Preferreds, notes / debentures, closed-end funds, ETFs / ETNs, structured trusts and SPAC units / warrants / rights are not here
(they need a different kind of research than a company).

Symbols may be written as the exchange lists them — `BF.A`, `ABR$D` — the pipeline reads them as Yahoo's `BF-A`,
`ABR-PD`, and each row keeps `symbolListed`.

## What runs (UTC; a few minutes after TRAPP2-3 so the same sources aren't hit twice at once)

| Workflow | When | Does |
|---|---|---|
| Intraday Quotes + 15-min Tape | weekdays, hourly starts 08-23 at :07; loops every 15 min (offset 7 min) | quotes + tape + Supabase live (shared scripts from TRAPP2-CORE), queues its own next run |
| Nightly Full Refresh | daily 01:07 | quotes + fundamentals for every ticker (6 in parallel; profiles every 48-96 h), history top-up |
| Mid-Day Refresh | weekdays 08:14 / 11:39 ET | FRED macro, signals, regime |
| Refresh 20-Year History | daily 07:57 | 20 years of daily bars; afterwards only the new day |
| Refresh Financial Statements | Mondays 09:17 | statements for every ticker |
| Company Facts (Monthly) | 1st, 04:33 | Wikidata company facts |
| Leadership History A-G / H-M / N-Z | Mondays 09:23 / 10:23 / 11:23 | CEO / leadership careers |
| Cleanup History Orphans | by hand | removes history for tickers taken out of tickers.txt |

## Set up (once)

1. **Secrets** (Settings → Secrets and variables → Actions), the same values the other books use:
   `ALPACA_KEY_ID`, `ALPACA_SECRET_KEY`, `SUPABASE_LIVE_URL`, `SUPABASE_LIVE_KEY`, `FRED_API_KEY`.
2. **First fill**, in this order (Actions → … → Run workflow): *Refresh 20-Year History* (≈ 1-2 h the first time),
   *Nightly Full Refresh*, *Company Facts Refresh*, then the three *Leadership History* workflows.
3. **Heartbeat:** add TRAPP2-4 to the GitHub token the Supabase heartbeat uses (repository access), then re-run
   `TRAPP2-ANALYTICS/supabase/heartbeat.sql` so the intraday loop is started from Supabase too.

## Size

About five times TRAPP2-3: ~1,600 history files (≈ 250-400 MB once 20 years are in), a ~4 MB `master.json`.
GitHub's guidance is under 1 GB per repository; if this book grows past ~2,500 tickers, split it.
