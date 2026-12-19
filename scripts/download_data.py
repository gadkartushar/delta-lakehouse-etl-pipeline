"""Download the public source files into data/raw/.

  python scripts/download_data.py --months 2025-01 2025-02 --zones --xml

Check each URL in a browser if a download fails: public sites move files around.
"""
import argparse
import re
import urllib.request
from pathlib import Path

TRIPS_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
XML_URL = "https://data.cityofnewyork.us/api/v3/views/v6kb-cqej/query.xml?accessType=DOWNLOAD"


def fetch(url: str, dest: Path) -> None:
    if dest.exists():
        print(f"already have {dest.name}")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading {url}")
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (lakehouse-dq-pipeline)"})
    with urllib.request.urlopen(req, timeout=600) as resp, open(dest, "wb") as out:
        while chunk := resp.read(1 << 20):
            out.write(chunk)
    print(f"saved {dest} ({dest.stat().st_size / 1e6:.1f} MB)")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--months", nargs="*", default=[], help="YYYY-MM values")
    p.add_argument("--zones", action="store_true", help="taxi zone lookup CSV")
    p.add_argument("--xml", action="store_true", help="TLC industry indicators XML")
    p.add_argument("--dest", default="data/raw")
    a = p.parse_args()
    dest = Path(a.dest)
    for m in a.months:
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", m):
            p.error(f"invalid month {m!r}; use YYYY-MM, e.g. 2025-01")
        fetch(TRIPS_URL.format(month=m), dest / f"yellow_tripdata_{m}.parquet")
    if a.zones:
        fetch(ZONES_URL, dest / "taxi_zone_lookup.csv")
    if a.xml:
        fetch(XML_URL, dest / "tlc_industry_indicators.xml")


if __name__ == "__main__":
    main()
