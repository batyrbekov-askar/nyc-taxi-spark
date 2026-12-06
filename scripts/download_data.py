"""
Скачивает данные NYC Taxi (TLC) в data/raw/.
"""
from pathlib import Path
from urllib.request import urlretrieve

from config import RAW_TRIPS, RAW_ZONES, TAXI_TYPE, TRIP_MONTHS, ZONES_URL, local_path, trip_url


def download(url: str, target: Path) -> None:
    if target.exists():
        print(f"[skip] {target.name} уже скачан")
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    print(f"[download] {url}")
    urlretrieve(url, target)
    print(f"[ok] {target.name}: {target.stat().st_size / 1024 / 1024:.1f} MB")


def main() -> None:
    for month in TRIP_MONTHS:
        download(trip_url(month), local_path(RAW_TRIPS) / f"{TAXI_TYPE}_tripdata_{month}.parquet")

    download(ZONES_URL, local_path(RAW_ZONES) / "taxi_zone_lookup.csv")


if __name__ == "__main__":
    main()