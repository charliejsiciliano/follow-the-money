# Follow the Money

Interactive flow charts of every S&P 500 company's income statement, balance sheet and cash flow statement, built for students.

**Site:** https://charliejsiciliano.github.io/follow-the-money/

## How it works

- `scripts/build.py` reads each company's 10-K filings from SEC EDGAR (fiscal 2009 onward), parses the income statement, balance sheet and cash flow statement tables, checks that they add up, and writes one JSON file per company to `data/companies/`.
- The S&P 500 list and company background come from Wikipedia.
- `.github/workflows/update.yml` runs the pipeline every Tuesday and Friday, commits new data and redeploys the site. Already-processed filings are cached in `cache/raw/`, so routine runs only download new 10-Ks.
- `index.html` is the whole site. It loads `data/index.json` and one company file at a time.

## Running it

- Automatic: nothing to do.
- Manual: Actions tab → Update data → Run workflow (arguments such as `--tickers AAPL,MSFT` or `--all`).
- Locally: `pip install -r scripts/requirements.txt`, then `SEC_USER_AGENT="Your Name you@example.com" python scripts/build.py --tickers AAPL`.

The SEC requires a contact email in the User-Agent of automated requests; the workflow reads it from the `SEC_USER_AGENT` repository secret.

Educational project. Not investment advice.
