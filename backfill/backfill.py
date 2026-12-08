"""One-time historical backfill of public Taiwan market data.

Raw responses are stored unchanged (gzip JSON bundles, one per source per month)
so parsing can be improved later without downloading again.
Usage: python3 backfill.py SOURCE --hours 5
"""
import argparse, gzip, json, os, re, sys, time, urllib.parse, urllib.request, urllib.error
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "data" / "raw"
UA = {"User-Agent": "Mozilla/5.0 (compatible; personal-research-backfill)"}
START = date(2004, 2, 11)
TODAY = date.today()

TWSE = "https://www.twse.com.tw/rwd/zh/"
TPEX = "https://www.tpex.org.tw/www/zh-tw/"
# name: (url template, first date, last date or None, pause seconds)
DAILY = {
    "twse_price":  (TWSE + "afterTrading/MI_INDEX?date={d}&type=ALLBUT0999&response=json", START, None),
    "twse_t86":    (TWSE + "fund/T86?date={d}&selectType=ALLBUT0999&response=json", date(2012, 5, 2), None),
    "twse_twt38u": (TWSE + "fund/TWT38U?date={d}&response=json", START, date(2012, 5, 1)),
    "twse_twt43u": (TWSE + "fund/TWT43U?date={d}&response=json", START, date(2012, 5, 1)),
    "twse_twt44u": (TWSE + "fund/TWT44U?date={d}&response=json", START, date(2012, 5, 1)),
    "twse_bfi82u": (TWSE + "fund/BFI82U?dayDate={d}&type=day&response=json", START, None),
    "twse_margin": (TWSE + "marginTrading/MI_MARGN?date={d}&selectType=ALL&response=json", START, None),
    "twse_sbl":    (TWSE + "marginTrading/TWT93U?date={d}&response=json", START, None),
    "twse_val":    (TWSE + "afterTrading/BWIBBU_d?date={d}&selectType=ALL&response=json", START, None),
    "tpex_price":  (TPEX + "afterTrading/dailyQuotes?date={D}&response=json", date(2007, 7, 2), None),
    "tpex_insti":  (TPEX + "insti/dailyTrade?type=Daily&sect=AL&date={D}&response=json", START, None),
    "tpex_margin": (TPEX + "margin/balance?date={D}&response=json", START, None),
    "tpex_val":    (TPEX + "afterTrading/peQryDate?date={D}&response=json", date(2007, 7, 2), None),
    "tpex_sbl":    (TPEX + "margin/sbl?date={D}&response=json", date(2010, 1, 4), None),
}
YEARLY = {
    "twse_exright": TWSE + "exRight/TWT49U?startDate={y}0101&endDate={y}1231&response=json",
    "tpex_exright": TPEX + "bulletin/exDailyQ?startDate={y}/01/01&endDate={y}/12/31&response=json",
}
YAHOO = {  # one request each, full daily history (OTC index comes from TPEx official data, not Yahoo)
    "TAIEX": "^TWII", "SP500": "^GSPC", "NASDAQ": "^IXIC", "SOX": "^SOX",
    "VIX": "^VIX", "US10Y": "^TNX", "US3M": "^IRX", "USDTWD": "TWD=X", "DXY": "DX-Y.NYB",
    "BTC": "BTC-USD", "GOLD": "GC=F", "OIL": "CL=F", "TSM_ADR": "TSM", "NIKKEI": "^N225", "KOSPI": "^KS11",
}

def fetch(url, tries=6):
    wait = 20
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
                body = r.read().decode("utf-8", "replace")
            if body.lstrip().startswith("<"):
                raise ValueError("html response (possibly rate limited)")
            return body
        except Exception as e:
            print(f"  retry {i+1}/{tries} after {wait}s: {e}", flush=True)
            time.sleep(wait)
            wait = min(wait * 2, 600)
    return None

KEEP_CODE = re.compile(r"^(\d{4}|00\d{2,4}[A-Z]?)$")

def slim(source, body):
    """TPEx quotes include ~13k warrant rows per day; keep stocks and ETFs only."""
    if source != "tpex_price":
        return body
    try:
        d = json.loads(body)
        for t in d.get("tables") or []:
            if isinstance(t, dict) and t.get("data"):
                t["data"] = [r for r in t["data"] if KEEP_CODE.match(str(r[0]).strip())]
        return json.dumps(d, ensure_ascii=False, separators=(",", ":"))
    except Exception:
        return body

RECENT = 0   # >0: daily mode — only the last RECENT trading days (incl. today), one small file per day

def bundle_path(source, day):
    if RECENT:
        return ROOT / source / f"{day:%Y}" / f"{day.isoformat()}.json.gz"
    return ROOT / source / f"{day:%Y}" / f"{day:%Y-%m}.json.gz"

def load(path):
    return json.loads(gzip.decompress(path.read_bytes())) if path.exists() else {}

def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(gzip.compress(json.dumps(data, ensure_ascii=False, sort_keys=True).encode()))
    tmp.replace(path)

def trading_days(deadline):
    """Trading days from TWSE monthly market summary (FMTQIK), cached in data/raw/calendar."""
    path = ROOT / "calendar" / "fmtqik.json.gz"
    cache = load(path)
    m = date(START.year, START.month, 1)
    while m <= TODAY and time.time() < deadline:
        key = f"{m:%Y-%m}"
        current = (m.year, m.month) == (TODAY.year, TODAY.month)
        if key not in cache or current:
            body = fetch(TWSE + f"afterTrading/FMTQIK?date={m:%Y%m}01&response=json")
            if body:
                cache[key] = body
                save(path, cache)
            time.sleep(3)
        m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
    days = []
    for body in cache.values():
        try:
            for row in json.loads(body).get("data") or []:
                y, mo, d = row[0].strip().split("/")
                days.append(date(int(y) + 1911, int(mo), int(d)))
        except Exception:
            pass
    return sorted(set(x for x in days if x >= START))

def run_daily(source, deadline, pause):
    tpl, first, last = DAILY[source]
    days = [d for d in trading_days(deadline) if d >= first and (last is None or d <= last) and d < TODAY
            and YEARS[0] <= d.year <= YEARS[1]]
    if RECENT:
        days = [d for d in trading_days(deadline) if d >= first and (last is None or d <= last) and d <= TODAY][-RECENT:]
        month_done = lambda d: d.isoformat() in load(ROOT / source / f"{d:%Y}" / f"{d:%Y-%m}.json.gz")
        days = [d for d in days if not month_done(d)]
    print(f"{source}: {len(days)} trading days in range", flush=True)
    done = fetched = failed = 0
    current_path, bundle = None, None
    for day in days:
        if time.time() > deadline:
            print("time budget reached; will resume next run", flush=True)
            break
        path = bundle_path(source, day)
        if path != current_path:
            if bundle is not None and current_path is not None:
                save(current_path, bundle)
            current_path, bundle = path, load(path)
        key = day.isoformat()
        if key in bundle:
            done += 1
            continue
        body = fetch(tpl.format(d=f"{day:%Y%m%d}", D=f"{day:%Y/%m/%d}"))
        if body is not None and RECENT and not re.search(r'"data":\s*\[\s*\[', body):
            body = None          # not published yet: leave the day missing so the next run retries
        if body is None:
            failed += 1
        else:
            bundle[key] = slim(source, body)
            fetched += 1
            if fetched % 20 == 0:
                save(path, bundle)
                print(f"  {key} fetched={fetched}", flush=True)
        time.sleep(pause)
    if bundle is not None and current_path is not None:
        save(current_path, bundle)
    remaining = len(days) - done - fetched
    print(f"{source}: already={done} fetched={fetched} failed={failed} remaining={remaining}", flush=True)
    return remaining

YEARS = (0, 9999)

def run_monthly_taiex_tr(deadline, pause):
    """TAIEX total-return index (MFI94U), monthly pages 2004-02..2009-01 (MI_INDEX has it from 2009)."""
    path = ROOT / "twse_mfi94u" / "monthly.json.gz"
    data = load(path)
    m = date(2004, 2, 1)
    while m <= date(2009, 1, 1):
        key = f"{m:%Y-%m}"
        if key not in data and time.time() < deadline:
            body = fetch(TWSE + f"TAIEX/MFI94U?date={m:%Y%m}01&response=json")
            if body:
                data[key] = body
                save(path, data)
            time.sleep(pause)
        m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
    return 60 - len(data) if len(data) < 60 else 0

def run_yearly(source, deadline, pause):
    path = ROOT / source / "yearly.json.gz"
    data = load(path)
    for y in range(START.year, TODAY.year + 1):
        if time.time() > deadline:
            return 1
        if str(y) in data and y != TODAY.year:
            continue
        body = fetch(YEARLY[source].format(y=y))
        if body:
            data[str(y)] = body
            save(path, data)
        time.sleep(pause)
    return 0

def run_yahoo(deadline):
    """Save after every symbol and respect the time budget, so a blocked or slow
    Yahoo never loses what was already fetched. Returns symbols still missing."""
    path = ROOT / "intl" / "yahoo.json.gz"
    data = load(path)
    for name, sym in YAHOO.items():
        if time.time() > deadline:
            print("time budget reached; will resume next run", flush=True)
            break
        if name in data:
            continue
        url = ("https://query1.finance.yahoo.com/v8/finance/chart/" + urllib.request.quote(sym)
               + "?period1=946684800&period2=" + str(int(time.time())) + "&interval=1d&events=div%2Csplit")
        body = fetch(url, tries=3)  # Yahoo often blocks CI runners: give up quickly, retry next run
        if body:
            data[name] = body
            save(path, data)
            print(f"  {name} ok", flush=True)
        time.sleep(2)
    missing = [n for n in YAHOO if n not in data]
    print(f"yahoo: have={len(YAHOO) - len(missing)} missing={missing}", flush=True)
    return len(missing)

def run_yahoo_recent(deadline):
    """Daily: last 3 months per symbol in a small separate file (keeps the full-history file unchanged)."""
    path = ROOT / "intl" / "recent.json.gz"
    data = {}
    for name, sym in YAHOO.items():
        if time.time() > deadline:
            break
        body = fetch("https://query1.finance.yahoo.com/v8/finance/chart/" + urllib.request.quote(sym)
                     + "?range=3mo&interval=1d", tries=3)
        if body:
            data[name] = body
        time.sleep(2)
    if data:
        save(path, data)
    return 0 if len(data) == len(YAHOO) else len(YAHOO) - len(data)

def run_tdcc():
    """TDCC shareholding distribution (集保戶股權分散表): only the latest week is published, so keep each week."""
    req = urllib.request.Request("https://opendata.tdcc.com.tw/getOD.ashx?id=1-5", headers=UA)
    with urllib.request.urlopen(req, timeout=120) as r:
        body = r.read()
    text = body.decode("utf-8-sig", "replace")
    first = text.splitlines()[1].split(",")[0].strip()          # data date, e.g. 20261204
    path = ROOT / "tdcc" / f"{first[:4]}" / f"{first}.csv.gz"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(gzip.compress(body))
        print("tdcc saved", first, flush=True)
    return 0

def out_dir(source):
    return ROOT / ("intl" if source == "yahoo" else source)

FINMIND = "https://api.finmindtrade.com/api/v4/data?"

def otc_codes_before(end_day="2014-12-31"):
    codes = set()
    for f in sorted((ROOT / "tpex_price").rglob("*.json.gz")):
        if f.name[:7] > end_day[:7]:
            continue
        for raw in load(f).values():
            try:
                for t in json.loads(raw).get("tables") or []:
                    for r in (t.get("data") or []) if isinstance(t, dict) else []:
                        c = str(r[0]).strip()
                        if re.match(r"^\d{4}$", c):
                            codes.add(c)
            except Exception:
                pass
    return sorted(codes)

def run_finmind(source, deadline, pause):
    """Fill gaps the exchanges no longer serve: OTC per-stock institutional flows before 2014-12,
    and TAIEX futures institutional positions (TAIFEX only serves ~3 years)."""
    out_dir = ROOT / source
    out_dir.mkdir(parents=True, exist_ok=True)
    if source == "finmind_futures":
        jobs = [("TX", dict(dataset="TaiwanFuturesInstitutionalInvestors", data_id="TX", start_date="2004-01-01"))]
    else:
        jobs = [(c, dict(dataset="TaiwanStockInstitutionalInvestorsBuySell", data_id=c,
                         start_date="2007-07-01", end_date="2014-12-31")) for c in otc_codes_before()]
    left = 0
    for name, params in jobs:
        path = out_dir / f"{name}.json.gz"
        if path.exists():
            continue
        if time.time() > deadline:
            left += 1
            continue
        body = fetch(FINMIND + urllib.parse.urlencode(params))
        if body and '"status":200' in body.replace(" ", ""):
            path.write_bytes(gzip.compress(body.encode()))
        else:
            print("  finmind failed", name, (body or "")[:200], flush=True)
            left += 1
            if body and ("limit" in body.lower() or "402" in body):
                time.sleep(3700)
        time.sleep(pause)
    print(f"{source}: {len(jobs)} jobs, remaining {left}", flush=True)
    return left

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("source")
    ap.add_argument("--hours", type=float, default=5.0)
    ap.add_argument("--pause", type=float, default=3.0)
    ap.add_argument("--recent", type=int, default=0, help="daily mode: last N trading days incl. today")
    ap.add_argument("--years", default="0-9999", help="limit daily sources to a year range, e.g. 2007-2012")
    a = ap.parse_args()
    deadline = time.time() + a.hours * 3600
    YEARS = tuple(int(x) for x in a.years.split("-"))
    RECENT = a.recent
    if a.source in DAILY:
        left = run_daily(a.source, deadline, a.pause)
    elif a.source in YEARLY:
        left = run_yearly(a.source, deadline, a.pause)
    elif a.source.startswith("finmind_"):
        left = run_finmind(a.source, deadline, max(a.pause, 13))
    elif a.source == "twse_mfi94u":
        left = run_monthly_taiex_tr(deadline, a.pause)
    elif a.source == "tdcc":
        left = run_tdcc()
    elif a.source == "yahoo" and RECENT:
        left = run_yahoo_recent(deadline)
    elif a.source == "yahoo":
        left = run_yahoo(deadline)
    else:
        sys.exit("unknown source")
    Path("remaining.txt").write_text(str(left))
    if left == 0 and a.years == "0-9999" and not RECENT:  # marker lets the workflow skip this source and stop once all are done
        out_dir(a.source).mkdir(parents=True, exist_ok=True)
        (out_dir(a.source) / "DONE").write_text(datetime.utcnow().isoformat(timespec="seconds") + "Z\n")
        print(f"{a.source}: complete, wrote DONE marker", flush=True)
