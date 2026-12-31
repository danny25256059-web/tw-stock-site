"""Monthly revenue (MOPS t21sc03 pages, listed + OTC, domestic + foreign). One gz per market/month in data/raw/mops_revenue.
The pages carry company code, revenue, and the official industry heading. python3 backfill/revenue.py [first_year]"""
import gzip, sys, time, urllib.request, urllib.error
from datetime import date
from pathlib import Path
OUT = Path(__file__).resolve().parent.parent / "data" / "raw" / "mops_revenue"
UA = {"User-Agent": "Mozilla/5.0 (compatible; personal-research-backfill)"}
HOSTS = ["https://mopsov.twse.com.tw", "https://mops.twse.com.tw"]

def get(path):
    """bytes, or None when the page does not exist"""
    err = None
    for i in range(5):
        missing = 0
        for h in HOSTS:
            try:
                with urllib.request.urlopen(urllib.request.Request(h + path, headers=UA), timeout=60) as r:
                    b = r.read()
                if len(b) > 3000: return b
                missing += 1; err = f"{h} short {len(b)} {b[:80]!r}"
            except urllib.error.HTTPError as e:
                err = f"{h} {e}"; missing += e.code == 404
            except Exception as e:
                err = f"{h} {e}"
        if missing == len(HOSTS): return None
        time.sleep(15 * (i + 1))
    print("FAILED", path, err, flush=True); return None

def main(y0):
    OUT.mkdir(parents=True, exist_ok=True); t = date.today(); n = 0
    for y in range(y0, t.year + 1):
        for m in range(1, 13):
            if (y, m) >= (t.year, t.month): break
            for mk in ("sii", "otc"):
                got = 0
                for suf in ("_0", "_1", ""):
                    if suf == "" and got: continue
                    f = OUT / f"{mk}_{y}-{m:02d}{suf}.html.gz"
                    if f.exists(): got += 1; continue
                    b = get(f"/nas/t21/{mk}/t21sc03_{y-1911}_{m}{suf}.html")
                    time.sleep(1.5)
                    if b: f.write_bytes(gzip.compress(b, 9)); got += 1; n += 1
                if not got: print("MISSING", mk, y, m, flush=True)
        print(y, "files so far", n, flush=True)
main(int(sys.argv[1]) if len(sys.argv) > 1 else 2005)
