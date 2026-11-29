#!/usr/bin/env python3
"""
Follow the Money data pipeline.

Builds one JSON file per S&P 500 company (fiscal 2009 onward) from SEC EDGAR 10-K filings.
  * S&P 500 list and company background: Wikipedia
  * Financial statements: the "R" pages SEC renders for every XBRL 10-K (the same statement
    tables you see when you open a filing's financial report viewer on sec.gov)

Incremental: filings already parsed are cached in cache/raw and skipped on later runs, so the
weekly job only downloads new 10-Ks. Mapping fixes can be re-applied from the cache with --remap.

Usage:
  SEC_USER_AGENT="Name email@example.com" python scripts/build.py --tickers AAPL,NVDA
  python scripts/build.py --all --budget-min 330
  python scripts/build.py --all --remap
"""
import argparse
import datetime as dt
import gzip
import json
import os
import re
import sys
import time
import traceback
from pathlib import Path

import requests
from lxml import etree
from lxml import html as lhtml

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
COS = DATA / "companies"
RAW = ROOT / "cache" / "raw"
MIN_FY = 2009
PARSER_VERSION = 7
# Companies whose current SEC registrant was created by a reorganization. Earlier 10-Ks were filed
# under the predecessor's CIK. The name check guards against a wrong CIK.
PREDECESSORS = {
    "GOOGL": [(1288776, "google")], "GOOG": [(1288776, "google")],
    "XOM": [(34088, "exxon")],
    "DIS": [(1001039, "disney")],
    "MDT": [(64670, "medtronic")],
    "CI": [(701221, "cigna")],
    "AVGO": [(1649338, "broadcom"), (1441634, "avago")],
    "ETN": [(31277, "eaton")],
    "BG": [(1144519, "bunge")],
    "BLK": [(1364742, "blackrock")],
    "APA": [(6769, "apache")],
    "APO": [(1411494, "apollo")],
    "MRVL": [(1058057, "marvell")],
    "VTRS": [(1623613, "mylan"), (69499, "mylan")],
    "TPL": [(97517, "texas pacific")],
    "DOW": [(29915, "dow chemical")],
}
FEATURED = ["NVDA", "AAPL", "WMT", "MSFT", "AMZN", "GOOGL", "META", "TSLA", "JPM", "BRK.B",
            "KO", "XOM", "JNJ", "V", "COST", "NFLX", "DIS", "MCD", "NKE", "PG"]


class Blocked(Exception):
    pass


# ------------------------------------------------------------------------------------------
# HTTP
# ------------------------------------------------------------------------------------------
class Http:
    def __init__(self, ua, rate):
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": ua, "Accept-Encoding": "gzip, deflate"})
        self.gap = 1.0 / rate
        self.last = 0.0
        self.count = 0
        self.streak = 0

    def get(self, url, kind="text", tries=4):
        for i in range(tries):
            wait = self.gap - (time.time() - self.last)
            if wait > 0:
                time.sleep(wait)
            self.last = time.time()
            self.count += 1
            try:
                r = self.s.get(url, timeout=90)
            except requests.RequestException:
                time.sleep(5 * (i + 1))
                continue
            if r.status_code == 200:
                self.streak = 0
                if kind == "json":
                    return r.json()
                if kind == "bytes":
                    return r.content
                return r.text
            if r.status_code == 404:
                return None
            if r.status_code in (403, 429, 500, 502, 503, 504):
                self.streak += 1
                if self.streak >= 15:
                    raise Blocked(f"HTTP {r.status_code} repeated {self.streak} times (last: {url})")
                time.sleep([10, 30, 90, 180][min(i, 3)])
                continue
            return None
        return None


# ------------------------------------------------------------------------------------------
# S&P 500 list + Wikipedia background
# ------------------------------------------------------------------------------------------
def clean(s):
    return re.sub(r"\[[^\]]*\]", "", s or "").strip()


def load_sp500(wiki):
    url = ("https://en.wikipedia.org/w/api.php?action=parse&page=List_of_S%26P_500_companies"
           "&prop=text&format=json&formatversion=2")
    j = wiki.get(url, "json")
    if not j:
        raise RuntimeError("could not load S&P 500 list from Wikipedia")
    doc = lhtml.fromstring(j["parse"]["text"])
    tbl = doc.xpath('//table[@id="constituents"]')
    if not tbl:
        raise RuntimeError("constituents table not found")
    rows = tbl[0].xpath(".//tr")
    hdr = [c.text_content().strip().lower() for c in rows[0].xpath("./th")]

    def col(name):
        for i, h in enumerate(hdr):
            if name in h:
                return i
        return None

    ci = {k: col(k) for k in ("symbol", "security", "sector", "sub-industry", "headquarters", "date added", "cik", "founded")}
    out = []
    for tr in rows[1:]:
        cells = tr.xpath("./td|./th")
        if len(cells) < 4:
            continue

        def g(k):
            i = ci[k]
            return cells[i].text_content().strip() if i is not None and i < len(cells) else ""

        href = cells[ci["security"]].xpath(".//a/@href") if ci["security"] is not None else []
        title = href[0].split("/wiki/")[-1] if href and "/wiki/" in href[0] else None
        cik = re.sub(r"\D", "", g("cik"))
        out.append({
            "t": g("symbol").split()[0] if g("symbol") else "",
            "name": clean(g("security")), "sector": clean(g("sector")), "sub": clean(g("sub-industry")),
            "hq": clean(g("headquarters")), "added": clean(g("date added")),
            "cik": int(cik) if cik else None, "founded": clean(g("founded")), "wiki": title,
        })
    return [e for e in out if e["t"]]


def wiki_summary(wiki, title):
    if not title:
        return None
    j = wiki.get("https://en.wikipedia.org/api/rest_v1/page/summary/" + title, "json")
    if not j or "extract" not in j:
        return None
    return {
        "summary": j.get("extract", ""),
        "desc": j.get("description", ""),
        "url": ((j.get("content_urls") or {}).get("desktop") or {}).get("page") or "https://en.wikipedia.org/wiki/" + title,
    }


# ------------------------------------------------------------------------------------------
# EDGAR filing list
# ------------------------------------------------------------------------------------------
def company_filings(http, cik):
    j = http.get(f"https://data.sec.gov/submissions/CIK{cik:010d}.json", "json")
    if not j:
        return None, []
    meta = {
        "secName": j.get("name"), "sic": j.get("sic"), "sicDesc": j.get("sicDescription"),
        "fye": j.get("fiscalYearEnd"), "state": j.get("stateOfIncorporation"),
        "formerNames": [f.get("name") for f in (j.get("formerNames") or [])][:6],
        "exchanges": j.get("exchanges"),
    }
    blocks = [j["filings"]["recent"]]
    for f in j["filings"].get("files", []):
        if f.get("filingTo", "9999") < "2009-06-01":
            continue
        b = http.get("https://data.sec.gov/submissions/" + f["name"], "json")
        if b:
            blocks.append(b)
    out = {}
    for b in blocks:
        n = len(b.get("form", []))
        xb = b.get("isXBRL") or [1] * n
        ix = b.get("isInlineXBRL") or [0] * n
        for i in range(n):
            if b["form"][i] != "10-K" or b["filingDate"][i] < "2009-06-01" or not xb[i]:
                continue
            accn = b["accessionNumber"][i]
            out[accn] = {"accn": accn, "rd": b["reportDate"][i], "fd": b["filingDate"][i],
                         "doc": b["primaryDocument"][i], "ix": ix[i]}
    return meta, sorted(out.values(), key=lambda f: (f["fd"], f["accn"]))


# ------------------------------------------------------------------------------------------
# R page parsing
# ------------------------------------------------------------------------------------------
MON = {m: i + 1 for i, m in enumerate("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split())}


def pdate(s):
    m = re.search(r"([A-Z][a-z]{2})[a-z]*\.? (\d{1,2}), (\d{4})", s or "")
    if not m or m.group(1) not in MON:
        return None
    return f"{int(m.group(3)):04d}-{MON[m.group(1)]:02d}-{int(m.group(2)):02d}"


def kind_of(c):
    if re.search(r"PerShare", c, re.I):
        return "ps"
    if re.search(r"(NumberOf\w*Shares|SharesOutstanding|SharesIssued)", c, re.I):
        return "sh"
    return "m"


def num(s):
    if s is None:
        return None
    s = re.sub(r"\[\d+\]", "", s)
    s = re.sub(r"[$,\s €£]", "", s)
    if not s or s in ("-", "—", "–"):
        return None
    neg = s.startswith("(") and s.endswith(")")
    s = s.strip("()")
    try:
        v = float(s)
    except ValueError:
        return None
    return -v if neg else v


def scales(title):
    t = title or ""
    t2 = re.sub(r"shares? (data )?in \w+", "", t, flags=re.I)
    if re.search(r"in billions", t2, re.I):
        mon = 1e3
    elif re.search(r"in millions", t2, re.I):
        mon = 1.0
    elif re.search(r"in thousands", t2, re.I):
        mon = 1e-3
    else:
        mon = 1e-6
    m = re.search(r"shares? (data )?in (\w+)", t, re.I)
    if m:
        sh = {"thousands": 1e-3, "millions": 1.0, "billions": 1e3}.get(m.group(2).lower(), 1e-6)
    elif re.search(r"except (per )?share data|except share", t, re.I) and not re.search(r"except per share", t, re.I):
        sh = 1e-6
    else:
        sh = mon
    return mon, sh


def parse_r_htm(content):
    try:
        doc = lhtml.fromstring(content)
    except (etree.ParserError, ValueError):
        return None
    tbs = doc.xpath('//table[contains(concat(" ", normalize-space(@class), " "), " report ")]')
    if not tbs:
        return None
    tb = tbs[0]
    tl = tb.xpath('.//th[contains(@class,"tl")]')
    title = " ".join(tl[0].text_content().split()) if tl else ""
    mon, sh = scales(title)
    trs = tb.xpath("./tr|./thead/tr|./tbody/tr")
    hdr = [tr for tr in trs if tr.xpath("./th")]
    groups, dates = [], []
    if len(hdr) >= 2:
        for th in hdr[0].xpath('./th[contains(@class,"th")]'):
            groups += [" ".join(th.text_content().split())] * int(th.get("colspan") or 1)
        dates = [" ".join(th.text_content().split()) for th in hdr[1].xpath("./th")]
    elif hdr:
        dates = [" ".join(th.text_content().split()) for th in hdr[0].xpath('./th[contains(@class,"th")]')]
        groups = [""] * len(dates)
    cols = [{"g": groups[i] if i < len(groups) else "", "d": pdate(d)} for i, d in enumerate(dates)]
    rows = []
    for tr in trs:
        pl = tr.xpath('./td[contains(@class,"pl")]')
        if not pl:
            continue
        pl = pl[0]
        a = pl.xpath(".//a")
        m = re.search(r"defref_([^']+)'", a[0].get("onclick", "") if a else "")
        c = m.group(1) if m else ""
        lab = " ".join(pl.text_content().split())
        k = kind_of(c)
        sc = mon if k == "m" else (sh if k == "sh" else 1.0)
        vals = []
        for td in tr.xpath("./td"):
            if td is pl:
                continue
            cls = " " + (td.get("class") or "") + " "
            if not re.search(r" (nump|num|text|numn) ", cls):
                continue
            if "num" not in cls:
                vals.append(None)
                continue
            v = num(td.text_content())
            vals.append(None if v is None else round(v * sc, 4))
        rows.append([lab, c, vals])
    return {"title": title, "cols": cols, "rows": rows}


def parse_r_xml(content):
    try:
        d = etree.fromstring(content)
    except etree.XMLSyntaxError:
        return None
    title = (d.findtext("ReportName") or "") + " | " + (d.findtext("RoundingOption") or "")
    cols = []
    for c in d.findall("Columns/Column"):
        ls = [l.get("Label") for l in c.findall("Labels/Label")]
        cols.append({"g": ls[0] if len(ls) > 1 else "", "d": pdate(ls[-1] if ls else "")})
    rows = []
    for r in d.findall("Rows/Row"):
        lab = " ".join((r.findtext("Label") or "").split())
        c = (r.findtext("ElementName") or "").strip()
        if r.findtext("IsSegmentTitle") == "true":
            rows.append([lab, "SEGMENT|Axis=", []])
            continue
        k = kind_of(c)
        rev = -1 if r.findtext("IsReverseSign") == "true" else 1
        vals = []
        for cell in r.findall("Cells/Cell"):
            if cell.findtext("IsNumeric") != "true":
                vals.append(None)
                continue
            try:
                v = float(cell.findtext("NumericAmount")) * rev
            except (TypeError, ValueError):
                vals.append(None)
                continue
            vals.append(round(v, 4) if k == "ps" else round(v / 1e6, 4))
        rows.append([lab, c, vals])
    return {"title": title, "cols": cols, "rows": rows}


def parse_cover(content):
    out = {}
    text = content if isinstance(content, str) else content.decode("utf-8", "ignore")
    for key, pat in (("fyFocus", "dei_DocumentFiscalYearFocus"), ("periodEnd", "dei_DocumentPeriodEndDate")):
        m = re.search(pat + r"[^<]*</a>\s*</td>\s*<td[^>]*>([^<]+)<", text)
        if not m:
            m = re.search(r"<ElementName>" + pat + r"</ElementName>[\s\S]*?<NonNumbericText>([^<]*)<", text)
        if m:
            out[key] = m.group(1).strip()
    return out


IS_RE = re.compile(r"statements? of (consolidated )?(net )?(operations|income|earnings)|income statements?|results of operations"
                   r"|statements? of (consolidated )?(comprehensive )?(income|earnings|operations)\b(?! \(parenthetical)", re.I)


def pick_reports(fs_bytes):
    try:
        d = etree.fromstring(fs_bytes)
    except etree.XMLSyntaxError:
        return {}
    reps = []
    for r in d.iter("Report"):
        reps.append({"sn": " ".join((r.findtext("ShortName") or "").split()), "ln": r.findtext("LongName") or "",
                     "fn": r.findtext("HtmlFileName") or r.findtext("XmlFileName"),
                     "cat": (r.findtext("MenuCategory") or "").lower(), "pos": int(r.findtext("Position") or 0)})
    bad = re.compile(r"parenthetical|\(details|\(tables|\(policies|details\)|schedule|supplemental|quarterly|segment", re.I)
    stm = [r for r in reps if r["cat"] == "statements"] or [r for r in reps if not re.search(r"\(details|\(tables|\(policies", r["ln"] + r["sn"], re.I)][:12]
    out = {}
    pure_is, comp_is = None, None
    comp_re = re.compile(r"statements? of (consolidated )?comprehensive (income|earnings|loss|\(loss\) income|income \(loss\))", re.I)
    for r in stm:
        sn = r["sn"]
        if not r["fn"] or bad.search(sn):
            continue
        if re.search(r"comprehensive", sn, re.I) and not re.search(r"(operations|income|earnings|loss) and (other )?comprehensive", sn, re.I):
            if comp_is is None and comp_re.search(sn) and not re.search(r"cash flow|balance|equity|changes in", sn, re.I):
                comp_is = r
        elif IS_RE.search(sn) and not re.search(r"cash flow|balance|financial (position|condition)|equity|changes in", sn, re.I):
            if pure_is is None:
                pure_is = r
        if "BS" not in out and re.search(r"balance sheets?|financial (position|condition)|statements? of condition", sn, re.I):
            out["BS"] = r
        if "CF" not in out and re.search(r"cash flows?", sn, re.I) and not re.search(r"parenthetical", sn, re.I):
            out["CF"] = r
    if pure_is or comp_is:
        out["IS"] = pure_is or comp_is
    out["_stm"] = [r for r in stm if r["fn"] and not re.search(r"parenthetical|\(details|\(tables|\(policies", r["sn"], re.I)]
    withfn = [r for r in reps if r["fn"]]
    # some filings file a statement under the wrong menu category, so the content check looks at the first reports of any category
    out["_any"] = [r for r in sorted(withfn, key=lambda r: r["pos"])[:14] if not re.search(r"parenthetical|\(details|\(tables|\(policies", r["sn"], re.I)]
    cover = [r for r in withfn if re.search(r"cover|document and entity", r["sn"], re.I)]
    if cover:
        out["COVER"] = cover[0]
    elif withfn:
        out["COVER"] = sorted(withfn, key=lambda r: r["pos"])[0]
    return out


def all_filings(http, e):
    meta, filings = company_filings(http, e["cik"])
    for f in filings:
        f["cik"] = e["cik"]
    first = min((f["fd"] for f in filings), default="9999")
    for pcik, must in PREDECESSORS.get(e["t"], []):
        pmeta, pf = company_filings(http, pcik)
        names = " ".join([(pmeta or {}).get("secName") or ""] + ((pmeta or {}).get("formerNames") or [])).lower()
        if not pmeta or must not in names:
            print(f"  predecessor {pcik} skipped (name check)")
            continue
        for f in pf:
            if f["fd"] < first:
                f["cik"] = pcik
                filings.append(f)
        if meta is None:
            meta = pmeta
    return meta, sorted(filings, key=lambda f: (f["fd"], f["accn"]))


def offline_filings(e):
    c = load_json(company_file(e["t"]), None)
    if not c:
        return None, []
    fl = [{"accn": a, "rd": v[0], "fd": v[1], "doc": v[2], "ix": v[3], "cik": v[5] if len(v) > 5 else e["cik"]}
          for a, v in c.get("filings", {}).items()]
    return c.get("sec"), sorted(fl, key=lambda f: (f["fd"], f["accn"]))


def fetch_filing(http, cik, f):
    base = f"https://www.sec.gov/Archives/edgar/data/{cik}/{f['accn'].replace('-', '')}/"
    fs = http.get(base + "FilingSummary.xml", "bytes")
    raw = {"accn": f["accn"], "v": PARSER_VERSION, "R": {}, "names": {}, "st": {}}
    if not fs:
        raw["err"] = "no FilingSummary"
        return raw
    reps = pick_reports(fs)
    if reps.get("COVER"):
        c = http.get(base + reps["COVER"]["fn"], "text")
        if c:
            raw["cover"] = parse_cover(c)
    def get(r):
        content = http.get(base + r["fn"], "bytes")
        if not content:
            return None
        p = parse_r_xml(content) if r["fn"].lower().endswith(".xml") else parse_r_htm(content)
        return p if p and p["rows"] else None

    used = set()
    for k in ("IS", "BS", "CF"):
        r = reps.get(k)
        if not r:
            continue
        p = get(r)
        if p:
            raw["st"][k], raw["R"][k], raw["names"][k] = p, r["fn"], r["sn"]
            used.add(r["fn"])
    raw["menu"] = [[r["sn"], r["fn"]] for r in reps.get("_stm", [])][:20]
    # content check: a missing statement, or an income statement that is really the comprehensive-income statement
    for k in ("IS", "BS", "CF"):
        if k in raw["st"] and not (k == "IS" and comp_only(raw["names"]["IS"]) and not has_concepts("IS", raw["st"]["IS"])):
            continue
        tries = 0
        seen = set()
        for r in reps.get("_stm", []) + reps.get("_any", []):
            if r["fn"] in seen:
                continue
            seen.add(r["fn"])
            if r["fn"] in used or tries >= 5 or re.search(r"equity|stockholders|shareholders|parenthetical|cover|audit", r["sn"], re.I):
                continue
            tries += 1
            p = get(r)
            if p and has_concepts(k, p):
                raw["st"][k], raw["R"][k], raw["names"][k] = p, r["fn"], r["sn"]
                used.add(r["fn"])
                break
    return raw


# ------------------------------------------------------------------------------------------
# Mapping statement rows -> standard keys
# ------------------------------------------------------------------------------------------
M = {
    "IS": {
        "rev": ["Revenues", "RevenuesNetOfInterestExpense", "RevenuesNetOfInterestExpenseAfterProvisionForLoanLoss"],
        "netSales": ["RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet", "SalesRevenueGoodsNet",
                     "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueServicesNet", "RegulatedAndUnregulatedOperatingRevenue",
                     "ElectricUtilityRevenue", "OperatingLeasesIncomeStatementLeaseRevenue", "RealEstateRevenueNet", "OilAndGasRevenue"],
        "cogs": ["CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold", "CostOfServices",
                 "CostOfGoodsAndServicesSoldExcludingDepreciationDepletionAndAmortization", "CostOfGoodsSoldExcludingDepreciationDepletionAndAmortization"],
        "gp": ["GrossProfit"],
        "rd": ["ResearchAndDevelopmentExpense", "ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost"],
        "sga": ["SellingGeneralAndAdministrativeExpense", "GeneralAndAdministrativeExpense"],
        "opInc": ["OperatingIncomeLoss"],
        "intInc": ["InterestAndDividendIncomeOperating", "InterestIncomeOperating", "InterestAndDividendIncomeSecurities"],
        "intExp": ["InterestExpense", "InterestExpenseOperating", "InterestExpenseNonoperating"],
        "nii": ["InterestIncomeExpenseNet", "InterestIncomeExpenseOperatingNet"],
        "prov": ["ProvisionForLoanLeaseAndOtherLosses", "ProvisionForLoanAndLeaseLosses", "ProvisionForCreditLossExpenseReversal",
                 "ProvisionForLoanLossesExpensed", "CreditLossExpenseReversal"],
        "nonIntInc": ["NoninterestIncome"],
        "nonIntExp": ["NoninterestExpense"],
        "prem": ["PremiumsEarnedNet", "PremiumsEarnedNetPropertyAndCasualty", "PremiumsEarnedNetLife", "PremiumsEarnedNetAccidentAndHealth"],
        "pretax": ["IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
                   "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
                   "IncomeLossFromContinuingOperationsBeforeIncomeTaxesDomestic", "IncomeLossBeforeIncomeTaxes"],
        "tax": ["IncomeTaxExpenseBenefit", "IncomeTaxExpenseBenefitContinuingOperations"],
        "discOps": ["IncomeLossFromDiscontinuedOperationsNetOfTax", "IncomeLossFromDiscontinuedOperationsNetOfTaxAttributableToReportingEntity",
                    "DiscontinuedOperationIncomeLossFromDiscontinuedOperationNetOfTax"],
        "niTotal": ["ProfitLoss", "IncomeLossFromContinuingOperationsIncludingPortionAttributableToNoncontrollingInterest"],
        "nciNI": ["NetIncomeLossAttributableToNoncontrollingInterest", "MinorityInterestInNetIncomeLossOfConsolidatedEntities"],
        "ni": ["NetIncomeLoss", "NetIncomeLossAvailableToCommonStockholdersBasic"],
        "epsB": ["EarningsPerShareBasic", "IncomeLossFromContinuingOperationsPerBasicShare", "EarningsPerShareBasicAndDiluted"],
        "epsD": ["EarningsPerShareDiluted", "EarningsPerShareBasicAndDiluted", "IncomeLossFromContinuingOperationsPerDilutedShare"],
        "shD": ["WeightedAverageNumberOfDilutedSharesOutstanding", "WeightedAverageNumberOfShareOutstandingBasicAndDiluted"],
        "dps": ["CommonStockDividendsPerShareDeclared", "CommonStockDividendsPerShareCashPaid"],
    },
    "BS": {
        "cash": ["CashAndCashEquivalentsAtCarryingValue", "CashAndDueFromBanks", "Cash", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"],
        "sti": ["AvailableForSaleSecuritiesCurrent", "AvailableForSaleSecuritiesDebtSecuritiesCurrent", "MarketableSecuritiesCurrent", "ShortTermInvestments"],
        "ar": ["AccountsReceivableNetCurrent", "ReceivablesNetCurrent", "AccountsNotesAndLoansReceivableNetCurrent", "AccountsReceivableNet"],
        "inv": ["InventoryNet", "InventoryFinishedGoodsNetOfReserves"],
        "ca": ["AssetsCurrent"],
        "lti": ["AvailableForSaleSecuritiesNoncurrent", "AvailableForSaleSecuritiesDebtSecuritiesNoncurrent", "MarketableSecuritiesNoncurrent", "LongTermInvestments"],
        "loans": ["LoansAndLeasesReceivableNetReportedAmount", "LoansAndLeasesReceivableNetOfDeferredIncome",
                  "FinancingReceivableExcludingAccruedInterestAfterAllowanceForCreditLoss", "LoansReceivableNetReportedAmount",
                  "FinancingReceivableAfterAllowanceForCreditLoss"],
        "ppe": ["PropertyPlantAndEquipmentNet", "PropertyPlantAndEquipmentAndFinanceLeaseRightOfUseAssetAfterAccumulatedDepreciationAndAmortization",
                "RealEstateInvestmentPropertyNet", "PublicUtilitiesPropertyPlantAndEquipmentNet"],
        "gw": ["Goodwill"],
        "intang": ["IntangibleAssetsNetExcludingGoodwill", "FiniteLivedIntangibleAssetsNet"],
        "ta": ["Assets"],
        "ap": ["AccountsPayableCurrent", "AccountsPayableAndAccruedLiabilitiesCurrent", "AccountsPayableTradeCurrent"],
        "stb": ["ShortTermBorrowings", "DebtCurrent", "LongTermDebtCurrent", "CommercialPaper", "LongTermDebtAndCapitalLeaseObligationsCurrent"],
        "cl": ["LiabilitiesCurrent"],
        "deposits": ["Deposits"],
        "ltd": ["LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations", "LongTermDebt", "ConvertibleDebtNoncurrent",
                "LongTermNotesPayable", "SeniorLongTermNotes", "UnsecuredLongTermDebt"],
        "tl": ["Liabilities"],
        "tempEq": ["RedeemableNoncontrollingInterestEquityCarryingAmount", "TemporaryEquityCarryingAmountAttributableToParent",
                   "TemporaryEquityCarryingAmountIncludingPortionAttributableToNoncontrollingInterests"],
        "re": ["RetainedEarningsAccumulatedDeficit"],
        "eq": ["StockholdersEquity"],
        "nci": ["MinorityInterest"],
        "eqTot": ["StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"],
        "tle": ["LiabilitiesAndStockholdersEquity"],
    },
    "CF": {
        "cfNI": ["ProfitLoss", "NetIncomeLoss"],
        "da": ["DepreciationDepletionAndAmortization", "DepreciationAmortizationAndAccretionNet", "DepreciationAndAmortization", "Depreciation"],
        "sbc": ["ShareBasedCompensation", "AllocatedShareBasedCompensationExpense"],
        "cfo": ["NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"],
        "capex": ["PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets", "PaymentsForCapitalImprovements",
                  "PaymentsToAcquireRealEstate", "PaymentsToDevelopRealEstateAssets", "PaymentsToAcquireOtherPropertyPlantAndEquipment"],
        "acq": ["PaymentsToAcquireBusinessesNetOfCashAcquired", "PaymentsToAcquireBusinessesGross"],
        "cfi": ["NetCashProvidedByUsedInInvestingActivities", "NetCashProvidedByUsedInInvestingActivitiesContinuingOperations"],
        "buyback": ["PaymentsForRepurchaseOfCommonStock", "PaymentsForRepurchaseOfEquity"],
        "div": ["PaymentsOfDividendsCommonStock", "PaymentsOfDividends", "PaymentsOfOrdinaryDividends"],
        "cff": ["NetCashProvidedByUsedInFinancingActivities", "NetCashProvidedByUsedInFinancingActivitiesContinuingOperations"],
        "fx": ["EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents", "EffectOfExchangeRateOnCashAndCashEquivalents",
               "EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsIncludingDisposalGroupAndDiscontinuedOperations"],
        "chg": ["CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
                "CashAndCashEquivalentsPeriodIncreaseDecrease",
                "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseExcludingExchangeRateEffect",
                "CashPeriodIncreaseDecrease", "CashAndCashEquivalentsPeriodIncreaseDecreaseExcludingExchangeRateEffect"],
    },
}
SUM_KEYS = {"sbc", "stb", "capex", "acq"}
LABEL_RULES = {
    "IS": [
        ("rev", r"^(total )?(net )?(revenues?|sales)$|^total (net )?revenues?( and other income)?$|^net sales and (operating )?revenues?$|^total net sales$|^net revenues?$|^operating revenues?$|^total operating revenues?$"),
        ("cogs", r"^(total )?cost of (sales|revenues?|goods sold|products sold)( \(exclusive of [^)]*\))?$"),
        ("gp", r"^gross (profit|margin)$"),
        ("rd", r"^research(,)? (and|&) development( expenses?)?$|^technology (and|&) development$"),
        ("sga", r"(selling|sales|marketing),? general,? and administrative"),
        ("opInc", r"^(operating income|income from operations|operating (income|loss|profit)( \(loss\))?|income \(loss\) from operations|operating income \(loss\))$"),
        ("pretax", r"before (provision for |\(?benefit\)? ?|\(?provision\)? ?)?(for )?income tax"),
        ("tax", r"^(provision for|\(?benefit from\)?|provision \(benefit\) for|\(benefit\) provision for|\(provision\) benefit for)? ?income tax(es)?( expense)?( \(benefit\))?( provision)?$"),
        ("ni", r"^net (income|earnings)( \(loss\))?( attributable to (?!.*(noncontrolling|non-controlling|minority|redeemable))[a-z0-9 .,&'-]+)?$"),
    ],
    "CF": [
        ("capex", r"(purchases? (of|related to)|payments? for|additions to|acquisitions? of|investments? in) (property|plant|premises|fixed assets|capital assets|equipment)|^capital expenditures"),
        ("cfo", r"^net cash (provided by|from|generated by|\(used in\) provided by|provided by \(used in\)) operating"),
        ("cfi", r"^net cash (used in|provided by|\(used in\)|from).{0,20}investing"),
        ("cff", r"^net cash (used in|provided by|\(used in\)|from).{0,20}financing"),
        ("buyback", r"^(repurchases?|purchases?) of (common|treasury|company|class [a-z] common|our common) (stock|shares)|^share repurchases?|^common stock repurchased"),
        ("div", r"^(cash )?dividends paid|^payments? of (cash )?dividends|^dividends paid to (shareholders|stockholders)"),
        ("da", r"^depreciation"),
        ("fx", r"^effect of (foreign )?(currency )?exchange rate"),
    ],
    "BS": [
        ("ta", r"^total assets$"),
        ("tle", r"^total liabilities(,)?( (and|&)| redeemable).*(equity|deficit)"),
        ("eq", r"^total ([a-z' ]+ )?(stockholders|shareholders|shareowners)['’]? equity$"),
        ("tl", r"^total liabilities$"),
        ("ca", r"^total current assets$"),
        ("cl", r"^total current liabilities$"),
    ],
}


IS_KEYS = set(sum((M["IS"][k] for k in ("rev", "netSales", "cogs", "opInc", "pretax", "intInc", "prem")), []))
CHECK = {"IS": IS_KEYS, "BS": {"Assets", "LiabilitiesAndStockholdersEquity"},
         "CF": set(M["CF"]["cfo"] + M["CF"]["cff"])}


def has_concepts(k, p):
    return any(re.sub(r"^us-gaap_", "", c) in CHECK[k] for _, c, _ in p["rows"] if "Axis=" not in c)


def comp_only(name):
    return bool(re.search(r"comprehensive", name or "", re.I)) and not re.search(r"(operations|income|earnings|loss) and (other )?comprehensive", name or "", re.I)


def deficient(raw):
    n = raw.get("names", {})
    return any(k not in n for k in ("IS", "BS", "CF")) or (comp_only(n.get("IS")) and not has_concepts("IS", raw["st"]["IS"]))


def map_rows(st, rows, ci):
    """Map one column of a statement. Returns dict with vals, labs, idx (key -> position in seq), seq, seg."""
    vals, labs, idx, seq, seg, used_c, by_label = {}, {}, {}, [], {}, {}, set()
    dim, member = False, None
    rev_c = set(M["IS"]["rev"] + M["IS"]["netSales"])
    for lab, c, vs in rows:
        if "Axis=" in c:
            dim = True
            member = re.sub(r"\s*\[Member\]\s*$", "", lab).strip()
            continue
        v = vs[ci] if ci < len(vs) else None
        if v is None:
            continue
        cs = re.sub(r"^us-gaap_", "", c)
        if dim:
            if st == "IS" and member and member not in seg and (cs in rev_c or (re.search(r"Revenue|Sales", cs) and not re.search(r"Cost|Expense|Deferred|PerShare|Receivable|Tax", cs))):
                seg[member] = v
            continue
        pos = len(seq)
        seq.append([lab, v, cs])
        hit = False
        for k, cands in M[st].items():
            if cs in cands:
                hit = True
                if k in vals and k in by_label:
                    by_label.discard(k)
                    vals[k], labs[k], idx[k], used_c[k] = v, lab, pos, cs
                    break
                if k in vals and k not in SUM_KEYS and used_c.get(k) in cands and cands.index(cs) < cands.index(used_c[k]) \
                        and k in ("cfo", "cfi", "cff", "chg", "ni", "niTotal"):
                    # e.g. total operating cash flow listed after the continuing-operations subtotal
                    vals[k], labs[k], idx[k], used_c[k] = v, lab, pos, cs
                    break
                if k in vals:
                    if k in SUM_KEYS and used_c.get(k) != cs:
                        vals[k] = round(vals[k] + v, 4)
                        used_c[k] = cs
                    break
                vals[k], labs[k], idx[k], used_c[k] = v, lab, pos, cs
                break
        if not hit and not c.startswith("us-gaap_"):
            ll = lab.lower().replace("’", "'")
            for k, pat in LABEL_RULES.get(st, []):
                if k not in vals and re.search(pat, ll):
                    vals[k], labs[k], idx[k] = v, lab, pos
                    by_label.add(k)
                    break
    return {"vals": vals, "labs": labs, "idx": idx, "seq": seq, "seg": seg}


def col_ok(st, col):
    if not col.get("d"):
        return False
    if st == "BS":
        return True
    g = col.get("g") or ""
    return not g or bool(re.search(r"12 Months|52 Weeks|53 Weeks|Year Ended|Fiscal Year|Annual", g, re.I))


def fy_from(date, ref_date, ref_fy):
    return ref_fy - round((dt.date.fromisoformat(ref_date) - dt.date.fromisoformat(date)).days / 365.25)


# ------------------------------------------------------------------------------------------
# Statement line extraction (uses the filing's own lines, validated by sums)
# ------------------------------------------------------------------------------------------
TOTAL_RE = re.compile(r"^(total|subtotal)\b|^(costs and expenses|operating (costs and )?expenses|expenses|"
                      r"total costs? and expenses|benefits, losses and expenses|revenues?|net revenues?)$", re.I)
SKIP_C = {"OperatingExpenses", "CostsAndExpenses", "BenefitsLossesAndExpenses", "OperatingCostsAndExpenses",
          "Revenues", "NoninterestExpense", "NoninterestIncome", "InterestExpense", "InterestAndDividendIncomeOperating"}
INCOME_RE = re.compile(r"\b(income|gains?|earnings|benefit|credit|recover(y|ies)|reversal)\b", re.I)
EXPENSE_RE = re.compile(r"\b(expenses?|loss(es)?|costs?|charges?|impairments?|provision)\b", re.I)


def _tol(v):
    return min(1.01, max(0.0011, abs(v) * 0.0005))


def collapse(rows, signed=False):
    """Drop subtotal rows. A row equal to the sum of 2+ rows right before it is a subtotal.
    Unsigned sections keep the components unless a component has the opposite sign
    (e.g. PP&E gross less accumulated depreciation), in which case the net line is kept."""
    out = []
    for lab, v, c in rows:
        done = False
        s = 0.0
        for j in range(len(out) - 1, -1, -1):
            s += out[j][1]
            if len(out) - j >= 2 and v != 0 and abs(s - v) <= _tol(v):
                comps = out[j:]
                if not signed and any((x[1] < 0) != (v < 0) for x in comps if x[1] != 0):
                    out = out[:j] + [[lab, v, c]]
                done = True
                break
        if done:
            continue
        if TOTAL_RE.search(lab):
            continue
        out.append([lab, v, c])
    return out


def near(a, b):
    return b is not None and abs(a - b) <= max(1.5, abs(b) * 0.002)


def section(seq, s, e, target, signed=False, min_lines=1, flip=False, flip_all=False):
    """Lines strictly between positions s and e whose sum equals target.
    e=None: take lines after s until the running total reaches target."""
    if target is None or s is None:
        return None
    cands = []
    if e is not None:
        if e <= s + 1:
            return None
        cands.append(seq[s + 1:e])
    else:
        cands += [seq[s + 1:k + 1] for k in range(s + 1, min(len(seq), s + 60))]
    for rows in cands:
        lines = collapse(rows, signed)
        if len(lines) < min_lines:
            continue
        tot = sum(x[1] for x in lines)
        if near(tot, target):
            return [[x[0], x[1]] for x in lines]
        if flip_all and near(-tot, target):
            return [[x[0], -x[1]] for x in lines]
        if flip:
            # lines like "Other income" shown as positive inside an expense list reduce expenses
            fl = [[x[0], -x[1] if (INCOME_RE.search(x[0]) and not EXPENSE_RE.search(x[0])) else x[1]] for x in lines]
            if near(sum(x[1] for x in fl), target):
                return fl
    return None


# ------------------------------------------------------------------------------------------
# Build year records
# ------------------------------------------------------------------------------------------
def build_years(filings, raws):
    snaps = {}
    eps_cols = {}
    ordered = sorted(filings, key=lambda f: (f["fd"], f["accn"]))
    for f in ordered:
        raw = raws.get(f["accn"])
        if not raw or not raw.get("st"):
            continue
        cover = raw.get("cover", {})
        ref_date = pdate(cover.get("periodEnd", "")) or f.get("rd") or None
        if not ref_date:
            continue
        try:
            dt.date.fromisoformat(ref_date)
        except ValueError:
            continue
        fyf = re.sub(r"\D", "", cover.get("fyFocus", ""))[:4]
        ref_fy = int(fyf) if fyf else None
        if not ref_fy or abs(ref_fy - int(ref_date[:4])) > 1:
            ref_fy = int(ref_date[:4])
        f["fy"] = ref_fy
        for st, p in raw["st"].items():
            ncol = max([len(r[2]) for r in p["rows"]] + [0])
            if len(p["cols"]) != ncol:
                dated = [c for c in p["cols"] if c.get("d")]
                if len(dated) == ncol:
                    p["cols"] = dated
            for ci, col in enumerate(p["cols"]):
                if not col_ok(st, col):
                    continue
                fy = fy_from(col["d"], ref_date, ref_fy)
                own = fy == ref_fy and abs((dt.date.fromisoformat(col["d"]) - dt.date.fromisoformat(ref_date)).days) < 20
                m = map_rows(st, p["rows"], ci)
                if not m["vals"]:
                    continue
                if st == "IS" and "epsD" in m["vals"]:
                    eps_cols.setdefault(f["accn"], {})[fy] = m["vals"]["epsD"]
                if fy < MIN_FY:
                    continue
                prev = snaps.get((fy, st))
                if prev and (prev["own"] or not own):
                    continue
                snaps[(fy, st)] = {"m": m, "own": own, "accn": f["accn"], "R": raw["R"].get(st), "name": raw["names"].get(st)}
    years = {}
    for (fy, st), s in snaps.items():
        y = years.setdefault(fy, {"v": {}, "m": {}, "src": {}})
        y["v"].update(s["m"]["vals"])
        y["m"][st] = s["m"]
        y["src"][st] = s
    # split-adjusted EPS: restated comparatives in later 10-Ks, chained back from the newest year
    fys = sorted(years)
    adj = {}
    for fy in reversed(fys):
        orig = years[fy]["v"].get("epsD")
        if orig is None:
            continue
        best = None
        for f in ordered:
            L = f.get("fy")
            if L is None or L <= fy or L not in adj:
                continue
            cols = eps_cols.get(f["accn"], {})
            rest, own = cols.get(fy), cols.get(L)
            if rest is None or not own:
                continue
            best = rest * adj[L] / own
        adj[fy] = best if best is not None else orig
        years[fy]["v"]["epsAdj"] = round(adj[fy], 4)
    return years


def derive(y):
    v, mm = y["v"], y["m"]
    # statements sometimes show expenses in parentheses; expenses are positive here
    if v.get("nonIntExp") is not None and v["nonIntExp"] < 0 and v.get("prov") is not None:
        v["prov"] = -v["prov"]
    for k in ("cogs", "rd", "sga", "intExp", "nonIntExp"):
        if v.get(k) is not None:
            v[k] = abs(v[k])
    if v.get("tax") is not None and v.get("pretax") is not None:
        tgt = (v["niTotal"] if v.get("niTotal") is not None else v.get("ni"))
        if tgt is not None:
            # a few filings present pretax income or taxes with the wrong sign; pick the signs that reconcile to net income
            tgt -= v.get("discOps") or 0
            p0, t0 = v["pretax"], v["tax"]
            tol0 = max(1.0, abs(tgt) * 0.002)
            combos = [(1, 1), (1, -1), (-1, 1), (-1, -1)]
            errs = [abs(p0 * a - t0 * b - tgt) for a, b in combos]
            pick = next((i for i, e in enumerate(errs) if e <= tol0), None)
            if pick is None and errs[1] + 0.5 < errs[0]:
                pick = 1
            if pick:
                v["pretax"], v["tax"] = p0 * combos[pick][0], t0 * combos[pick][1]
    g = v.get
    o, L, flags = {}, {}, []
    IS, BS, CF = mm.get("IS"), mm.get("BS"), mm.get("CF")

    # ---------------- income statement ----------------
    if IS and g("rev") is None and g("netSales") is None and not (g("intInc") is not None and (g("nonIntInc") is not None or g("nonIntExp") is not None)):
        # industry-specific revenue tags (pre-2018 filings especially): take the largest revenue-like line above the first cost line
        iidx = IS["idx"]
        stop = min([iidx[k] for k in ("cogs", "rd", "sga", "opInc", "pretax") if k in iidx] or [len(IS["seq"])])
        best = None
        for i, (lab, val, cs) in enumerate(IS["seq"][:stop]):
            revlike = (re.search(r"Revenue|Sales", cs) and not re.search(r"Cost|Expense|Deferred|PerShare|Receivable|Tax|Provision", cs)) \
                or re.search(r"revenue|sales", lab, re.I) and not re.search(r"cost|expense|provision", lab, re.I)
            if revlike and val > 0 and (best is None or val >= best[1]):
                best = (i, val)
        if best:
            v["rev"] = best[1]
            iidx["rev"] = best[0]
            IS["labs"]["rev"] = IS["seq"][best[0]][0]
        elif len(IS.get("seg") or {}) >= 1 and all(x > 0 for x in IS["seg"].values()):
            v["rev"] = round(sum(IS["seg"].values()), 4)
    rev = g("rev") if g("rev") is not None else g("netSales")
    rev_key = "rev" if g("rev") is not None else "netSales"
    bank = g("intInc") is not None and (g("nonIntInc") is not None or g("nonIntExp") is not None)
    if rev is None and bank:
        rev = (g("nii") if g("nii") is not None else g("intInc") - abs(g("intExp") or 0)) + (g("nonIntInc") or 0)
        o["revCalc"] = True
    o["rev"] = rev
    for k in ("netSales", "cogs", "gp", "rd", "sga", "opInc", "pretax", "tax", "ni", "niTotal", "discOps", "epsD", "epsB", "epsAdj",
              "dps", "intInc", "nii", "prov", "nonIntInc", "nonIntExp", "prem"):
        if g(k) is not None:
            o[k] = g(k)
    if g("niTotal") is not None and g("ni") is not None:
        o["nciNI"] = round(g("niTotal") - g("ni"), 4)
    elif g("nciNI") is not None:
        o["nciNI"] = abs(g("nciNI"))
    tpl = "bank" if bank else ("std" if (g("cogs") is not None or g("gp") is not None) else "simple")
    o["tpl"] = tpl
    seq, idx = (IS["seq"], IS["idx"]) if IS else ([], {})
    rev_i = idx.get(rev_key)
    end_key = "opInc" if g("opInc") is not None and "opInc" in idx else "pretax"
    end_i, end_v = idx.get(end_key), g(end_key)
    if tpl == "std":
        if g("gp") is not None and rev is not None and (g("cogs") is None or abs(rev - g("cogs") - g("gp")) > max(2, abs(rev) * 0.002)):
            o["cogs"] = round(rev - g("gp"), 4)
            o["cogsCalc"] = True
        gp = g("gp")
        o["gpCalc"] = gp is None
        if gp is None and rev is not None:
            gp = rev - o["cogs"]
        o["gp"] = round(gp, 4) if gp is not None else None
        if gp is not None and g("opInc") is not None:
            o["otherOp"] = round(gp - g("opInc") - (g("rd") or 0) - (g("sga") or 0), 4)
    if g("pretax") is not None and g("opInc") is not None:
        o["nonop"] = round(g("pretax") - g("opInc"), 4)
    if tpl == "simple" and rev is not None and end_v is not None:
        o["costs"] = round(rev - end_v, 4)
    if bank:
        ie = abs(g("intExp")) if g("intExp") is not None else (g("intInc") - g("nii") if g("nii") is not None else None)
        o["intExp"] = ie
        if g("pretax") is not None and ie is not None:
            o["grossRev"] = round(g("intInc") + (g("nonIntInc") or 0), 4)
            o["otherExp"] = round(o["grossRev"] - ie - (g("prov") or 0) - (g("nonIntExp") or 0) - g("pretax"), 4)
    if g("pretax") is not None and g("tax") is not None and g("ni") is not None:
        bl = g("ni") - (g("pretax") - g("tax"))
        o["otherBelow"] = round(bl - (g("discOps") or 0) + (o.get("nciNI") or 0), 4)
    # filing's own lines
    if IS and rev is not None and rev_i is not None and not bank:
        r = section(seq, -1, rev_i, rev, signed=True, min_lines=2)
        if r:
            L["rev"] = r
        if end_i is not None and end_i > rev_i:
            if tpl == "std" and o.get("gp") is not None:
                gp_i = idx.get("gp")
                if gp_i is not None and rev_i < gp_i < end_i:
                    r = section(seq, gp_i, end_i, o["gp"] - end_v, signed=True, flip=True, flip_all=True)
                else:
                    cg = idx.get("cogs")
                    rows = [x for k2, x in enumerate(seq[rev_i + 1:end_i], rev_i + 1)
                            if k2 != cg and not (cg is not None and k2 < cg and re.match(r"total", seq[cg][0], re.I))]
                    r = section([None] + rows + [None], 0, len(rows) + 1, o["gp"] - end_v, signed=True, flip=True, flip_all=True)
            else:
                r = section(seq, rev_i, end_i, rev - end_v, signed=True, flip=True, flip_all=True)
            if r:
                L["opx"] = r
    seg = IS["seg"] if IS else {}
    if rev and len(seg) >= 2:
        # keep the first set of members that adds up to revenue
        items = list(seg.items())
        for n in range(len(items), 1, -1):
            sub = items[:n]
            if near(sum(x[1] for x in sub), rev):
                L["seg"] = [[a, b] for a, b in sub]
                break

    # ---------------- balance sheet ----------------
    for k in ("cash", "sti", "ar", "inv", "ca", "lti", "ppe", "gw", "intang", "ta", "ap", "cl", "ltd", "re", "eq", "nci", "tle",
              "tempEq", "deposits", "loans"):
        if g(k) is not None:
            o[k] = g(k)
    if g("ta") is not None:
        if g("eq") is None and g("eqTot") is not None:
            o["eq"] = round(g("eqTot") - (g("nci") or 0), 4)
            o["eqCalc"] = True
        eq_tot = g("eqTot") if g("eqTot") is not None else (g("eq") or 0) + (g("nci") or 0)
        o["eqTot"] = round(eq_tot, 4)
        tl = g("tl")
        o["tlCalc"] = tl is None
        tle = g("tle") if g("tle") is not None else g("ta")
        if tl is None:
            tl = tle - eq_tot - (g("tempEq") or 0)
        o["tl"] = round(tl, 4)
        o["debtST"] = round(g("stb") or 0, 4)
        bseq, bidx = (BS["seq"], BS["idx"]) if BS else ([], {})
        ta_i, ca_i, cl_i, tl_i = bidx.get("ta"), bidx.get("ca"), bidx.get("cl"), bidx.get("tl")
        if g("ca") is not None and g("cl") is not None:
            o["bsType"] = "classified"
            o["otherCA"] = round(g("ca") - sum(g(k) or 0 for k in ("cash", "sti", "ar", "inv")), 4)
            o["otherNCA"] = round(g("ta") - g("ca") - sum(g(k) or 0 for k in ("lti", "ppe", "gw", "intang")), 4)
            o["otherCL"] = round(g("cl") - (g("ap") or 0) - o["debtST"], 4)
            o["otherNCL"] = round(tl - g("cl") - (g("ltd") or 0), 4)
            if ta_i is not None and ca_i is not None and ca_i < ta_i:
                L["ca"] = section(bseq, -1, ca_i, g("ca"))
                L["nca"] = section(bseq, ca_i, ta_i, g("ta") - g("ca"))
                if cl_i is not None and cl_i > ta_i:
                    L["cl"] = section(bseq, ta_i, cl_i, g("cl"))
                    L["ncl"] = section(bseq, cl_i, tl_i if (tl_i and tl_i > cl_i) else None, round(tl - g("cl"), 4))
        else:
            o["bsType"] = "unclassified"
            o["otherA"] = round(g("ta") - sum(g(k) or 0 for k in ("cash", "loans", "ppe", "gw", "intang")), 4)
            o["debtAll"] = round(o["debtST"] + (g("ltd") or 0), 4)
            o["otherL"] = round(tl - (g("deposits") or 0) - o["debtAll"] - (g("ap") or 0), 4)
            if ta_i is not None:
                L["a"] = section(bseq, -1, ta_i, g("ta"), min_lines=2)
                L["l"] = section(bseq, ta_i, tl_i if (tl_i and tl_i > ta_i) else None, o["tl"], min_lines=2)

    # ---------------- cash flow ----------------
    for k in ("cfo", "cfi", "cff", "fx", "chg", "da", "sbc", "cfNI"):
        if g(k) is not None:
            o[k] = g(k)
    if g("cfo") is not None:
        for k in ("capex", "acq", "buyback", "div"):
            o[k] = abs(g(k) or 0)
        o["fcf"] = round(g("cfo") - o["capex"], 4)
        o["otherOpCF"] = round(g("cfo") - (g("cfNI") or 0) - (g("da") or 0) - (g("sbc") or 0), 4)
        cseq, cidx = (CF["seq"], CF["idx"]) if CF else ([], {})
        secs = sorted((i, k) for k, i in (("op", cidx.get("cfo")), ("inv", cidx.get("cfi")), ("fin", cidx.get("cff"))) if i is not None)
        prev = -1
        for i, k in secs:
            L[k] = section(cseq, prev, i, g({"op": "cfo", "inv": "cfi", "fin": "cff"}[k]), signed=True, min_lines=2 if k == "op" else 1)
            prev = i
        if g("cfi") is not None:
            o["otherInv"] = round(g("cfi") + o["capex"] + o["acq"], 4)
        if g("cff") is not None:
            o["otherFin"] = round(g("cff") + o["buyback"] + o["div"], 4)
    if g("shD") is not None and g("epsD") and g("ni"):
        implied = g("ni") / g("epsD")
        s = min((g("shD") * f for f in (1, 1e3, 1e6, 1e-3)), key=lambda x: abs(x - implied))
        if abs(s - implied) <= abs(implied) * 0.06:
            o["shD"] = round(s, 3)

    # ---------------- checks ----------------
    tol = lambda base: max(2.0, abs(base or 0) * 0.002)
    if o.get("ta") is not None and g("tle") is not None and abs(o["ta"] - g("tle")) > tol(o["ta"]):
        flags.append("Total assets do not equal total liabilities + equity")
    if g("pretax") is not None and g("tax") is not None and g("ni") is not None and abs(o.get("otherBelow", 0)) > max(tol(g("ni")) * 5, abs(g("pretax")), abs(g("ni"))):
        flags.append("Pretax income minus taxes does not fully reconcile to net income (other items below the line)")
    if all(g(k) is not None for k in ("cfo", "cfi", "cff", "chg")):
        d = g("cfo") + g("cfi") + g("cff") - g("chg")
        lim = max(5.0, (abs(g("cfo")) + abs(g("cfi")) + abs(g("cff"))) * 0.08)
        if abs(d + (g("fx") or 0)) > lim and abs(d) > lim:
            flags.append("Cash flow sections do not add up to the change in cash (often cash from discontinued operations, shown as Other adjustments)")
    if rev is None:
        flags.append("Revenue not found")
    o["flags"] = flags
    L = {k: [[a, round(b, 4)] for a, b in x] for k, x in L.items() if x}
    if L:
        o["L"] = L
    return {k: (round(x, 4) if isinstance(x, float) else x) for k, x in o.items() if x is not None}


def assemble(entry, meta, filings, raws, profile):
    years_raw = build_years(filings, raws)
    years, labels = {}, {}
    for fy in sorted(years_raw):
        y = years_raw[fy]
        o = derive(y)
        src = y["src"]
        o["src"] = {
            "R": [src[k]["R"] if k in src else None for k in ("IS", "BS", "CF")],
            "acc": [src[k]["accn"] if k in src else None for k in ("IS", "BS", "CF")],
            "own": [bool(src[k]["own"]) if k in src else None for k in ("IS", "BS", "CF")],
            "names": [src[k]["name"] if k in src else None for k in ("IS", "BS", "CF")],
        }
        for st, s in src.items():
            labels.update({k: l for k, l in s["m"]["labs"].items()})
        years[str(fy)] = o
    fmap = {f["accn"]: [f["rd"], f["fd"], f["doc"], f["ix"], f.get("fy"), f.get("cik", entry["cik"])] for f in filings if f["accn"] in raws}
    latest = years[max(years, key=int)] if years else {}
    return {
        "t": entry["t"], "name": entry["name"], "cik": entry["cik"], "sector": entry["sector"], "sub": entry["sub"],
        "hq": entry["hq"], "founded": entry["founded"], "added": entry["added"], "profile": profile, "sec": meta,
        "tpl": latest.get("tpl", "std"), "bsType": latest.get("bsType"), "labels": labels, "filings": fmap, "years": years,
    }


# ------------------------------------------------------------------------------------------
# Storage
# ------------------------------------------------------------------------------------------
def load_json(p, default):
    try:
        return json.loads(Path(p).read_text())
    except (OSError, ValueError):
        return default


def dumps(obj, compact=True):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False) if compact else json.dumps(obj, indent=1, ensure_ascii=False)


def save_if_changed(p, obj, compact=True):
    p = Path(p)
    s = dumps(obj, compact)
    if p.exists() and p.read_text() == s:
        return False
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(s)
    return True


def load_raw(cik):
    try:
        with gzip.open(RAW / f"{cik}.json.gz", "rt") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}


def save_raw(cik, obj):
    RAW.mkdir(parents=True, exist_ok=True)
    with open(RAW / f"{cik}.json.gz", "wb") as fh, gzip.GzipFile(fileobj=fh, mode="wb", mtime=0) as gz:
        gz.write(json.dumps(obj, separators=(",", ":"), sort_keys=True).encode())


def company_file(t):
    return COS / (t.replace(".", "-") + ".json")


def write_index(sp):
    primary = {}
    for e in sp:
        if e["cik"] and e["cik"] not in primary and company_file(e["t"]).exists():
            primary[e["cik"]] = e["t"]
    idx = []
    for e in sp:
        rec = {"t": e["t"], "n": e["name"], "s": e["sector"], "sub": e["sub"]}
        c = load_json(company_file(e["t"]), None)
        if c and c.get("years"):
            ys = sorted(int(y) for y in c["years"])
            last = c["years"][str(ys[-1])]
            rec.update({"y0": ys[0], "y1": ys[-1], "rev": last.get("rev"), "ni": last.get("ni"), "tpl": c.get("tpl")})
            prev = c["years"].get(str(ys[-1] - 1), {})
            if last.get("rev") and prev.get("rev"):
                rec["g"] = round(last["rev"] / prev["rev"] - 1, 4)
        elif primary.get(e["cik"]) and primary[e["cik"]] != e["t"]:
            rec["alias"] = primary[e["cik"]]
        else:
            rec["pending"] = True
        idx.append(rec)
    save_if_changed(DATA / "index.json", {"companies": idx})


def git_checkpoint(msg):
    if not os.environ.get("CI"):
        return
    os.system("git add -A data cache >/dev/null 2>&1 && git commit -qm " + json.dumps(msg) + " >/dev/null 2>&1; "
              "git pull -q --rebase -X ours origin main >/dev/null 2>&1; git push -q origin HEAD:main >/dev/null 2>&1")


# ------------------------------------------------------------------------------------------
# Main
# ------------------------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tickers", default="")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--remap", action="store_true", help="rebuild from cache; only fetch filings not cached yet")
    ap.add_argument("--force", action="store_true", help="refetch filings even if cached")
    ap.add_argument("--budget-min", type=float, default=330)
    ap.add_argument("--rate", type=float, default=6.0)
    ap.add_argument("--profiles", action="store_true", help="refresh Wikipedia summaries")
    ap.add_argument("--checkpoint-every", type=int, default=40)
    ap.add_argument("--offline", action="store_true", help="rebuild from cache only, no network (for local testing)")
    a = ap.parse_args()

    ua = os.environ.get("SEC_USER_AGENT", "").strip()
    if a.offline:
        ua = ua or "offline offline@example.com"
    if "@" not in ua:
        sys.exit("Set SEC_USER_AGENT to 'Name email@example.com' (SEC fair-access rule).")
    t_start = time.time()
    deadline = t_start + a.budget_min * 60
    http = Http(ua, a.rate)
    wiki = Http("FollowTheMoney/1.0 (student finance project; " + ua.split()[-1] + ")", 3.0)

    try:
        if a.offline:
            raise RuntimeError("offline")
        sp = load_sp500(wiki)
        if len(sp) < 450:
            raise RuntimeError(f"only {len(sp)} rows parsed")
        save_if_changed(DATA / "sp500.json", sp, compact=False)
    except Exception as e:
        print("WARN S&P list:", e)
        sp = load_json(DATA / "sp500.json", [])
    if not sp:
        sys.exit("No S&P 500 list available")

    by_t = {e["t"]: e for e in sp}
    seen, uniq = set(), []
    for e in sp:
        if e["cik"] and e["cik"] not in seen:
            seen.add(e["cik"])
            uniq.append(e)
    if a.tickers:
        want = [t.strip().upper() for t in a.tickers.split(",") if t.strip()]
        todo = [by_t[t] for t in want if t in by_t]
        miss = [t for t in want if t not in by_t]
        if miss:
            print("Not in the S&P 500 list:", miss)
    elif a.all:
        pri = {t: i for i, t in enumerate(FEATURED)}
        todo = sorted(uniq, key=lambda e: (pri.get(e["t"], 999), e["t"]))
    else:
        sys.exit("Pass --tickers or --all")

    profiles = load_json(DATA / "profiles.json", {})
    report = load_json(DATA / "report.json", {})
    report.pop("_blocked", None)
    done, blocked, out_of_time = 0, False, False
    for i, e in enumerate(todo):
        if time.time() > deadline:
            out_of_time = True
            print(f"Time budget reached after {done} companies; the next run continues from the cache.")
            break
        t0, req0 = time.time(), http.count
        if a.offline and not company_file(e["t"]).exists():
            continue
        try:
            if not a.offline and (a.profiles or e["t"] not in profiles):
                p = wiki_summary(wiki, e.get("wiki"))
                if p:
                    profiles[e["t"]] = p
            meta, filings = offline_filings(e) if a.offline else all_filings(http, e)
            if meta is None:
                report[e["t"]] = {"status": "error", "msg": "no EDGAR submissions"}
                continue
            raws = load_raw(e["cik"])
            fetched = 0
            for f in filings:
                r = raws.get(f["accn"])
                if a.offline or (r and (a.remap or (not a.force and (r.get("v", 0) >= PARSER_VERSION or (r.get("v", 0) >= 5 and not deficient(r)))))):
                    continue
                if time.time() > deadline:
                    break
                raws[f["accn"]] = fetch_filing(http, f.get("cik", e["cik"]), f)
                fetched += 1
            if fetched:
                save_raw(e["cik"], raws)
            comp = assemble(e, meta, filings, raws, profiles.get(e["t"]))
            save_if_changed(company_file(e["t"]), comp)
            fl = {fy: y["flags"] for fy, y in comp["years"].items() if y.get("flags")}
            lines = sum(1 for y in comp["years"].values() for k in ("opx", "ca", "cl", "inv", "fin", "a", "l") if k in y.get("L", {}))
            report[e["t"]] = {"status": "ok", "years": len(comp["years"]), "fetched": fetched, "tpl": comp["tpl"],
                              "bs": comp["bsType"], "lines": lines, "flagged": fl, "secs": round(time.time() - t0, 1)}
            done += 1
            print(f"[{i + 1}/{len(todo)}] {e['t']:6s} years={len(comp['years']):2d} new={fetched:2d} tpl={comp['tpl']:6s} "
                  f"lines={lines:3d} flags={len(fl)} req={http.count - req0} {time.time() - t0:.0f}s", flush=True)
        except Blocked as b:
            print("SEC appears to be blocking requests:", b)
            report["_blocked"] = str(b)
            blocked = True
            break
        except Exception as ex:
            traceback.print_exc()
            report[e["t"]] = {"status": "error", "msg": f"{type(ex).__name__}: {ex}"[:300]}
        if done and done % a.checkpoint_every == 0:
            save_if_changed(DATA / "profiles.json", profiles, compact=False)
            save_if_changed(DATA / "report.json", report, compact=False)
            write_index(sp)
            git_checkpoint(f"Data update: {done} companies processed")
    save_if_changed(DATA / "profiles.json", profiles, compact=False)
    report["_last_run"] = {"when": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"), "companies": done,
                           "requests": http.count, "minutes": round((time.time() - t_start) / 60, 1),
                           "blocked": blocked, "incomplete": out_of_time}
    save_if_changed(DATA / "report.json", report, compact=False)
    write_index(sp)
    ready = sum(1 for e in sp if company_file(e["t"]).exists())
    save_if_changed(DATA / "status.json", {"when": report["_last_run"]["when"], "companies": ready}, compact=False)
    print(f"Done: {done} companies, {http.count} SEC requests, {(time.time() - t_start) / 60:.1f} min")


if __name__ == "__main__":
    main()
