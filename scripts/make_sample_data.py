"""Generate a small, synthetic month of yellow-taxi trips in the exact TLC file format.

Used by ``make demo`` and CI, so the whole pipeline runs with no download and no cloud
account. It deliberately includes the defects found in the real data (duplicates,
zero distances, refunds, clock errors, bad zone ids) so every quality rule is exercised.

    python scripts/make_sample_data.py --month 2024-01 --rows 50000
"""

from __future__ import annotations

import argparse
import random
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
ZONES_SEED = ROOT / "dbt" / "nyc_taxi" / "seeds" / "taxi_zone_lookup.csv"

# Busy zones get most trips, like the real data (132 = JFK, 161/237 = Midtown/Upper East Side).
POPULAR_ZONES = [132, 138, 161, 162, 186, 230, 236, 237, 48, 79, 142, 170, 234, 68, 249]

SCHEMA = pa.schema(
    [
        ("VendorID", pa.int32()),
        ("tpep_pickup_datetime", pa.timestamp("us")),
        ("tpep_dropoff_datetime", pa.timestamp("us")),
        ("passenger_count", pa.int64()),
        ("trip_distance", pa.float64()),
        ("RatecodeID", pa.int64()),
        ("store_and_fwd_flag", pa.string()),
        ("PULocationID", pa.int32()),
        ("DOLocationID", pa.int32()),
        ("payment_type", pa.int64()),
        ("fare_amount", pa.float64()),
        ("extra", pa.float64()),
        ("mta_tax", pa.float64()),
        ("tip_amount", pa.float64()),
        ("tolls_amount", pa.float64()),
        ("improvement_surcharge", pa.float64()),
        ("total_amount", pa.float64()),
        ("congestion_surcharge", pa.float64()),
        ("Airport_fee", pa.float64()),
    ]
)


def _zone(rng: random.Random) -> int:
    return rng.choice(POPULAR_ZONES) if rng.random() < 0.7 else rng.randint(1, 263)


def make_trip(rng: random.Random, start: datetime, days: int) -> dict:
    pickup = start + timedelta(seconds=rng.randint(0, days * 86400 - 1))
    distance = round(rng.lognormvariate(0.6, 0.8), 2)
    minutes = max(1.0, distance * rng.uniform(2.5, 6.0) + rng.uniform(0, 8))
    fare = round(3.0 + distance * 2.5 + minutes * 0.7, 2)
    payment = rng.choices([1, 2, 3, 4], weights=[75, 20, 3, 2])[0]
    tip = round(fare * rng.uniform(0.1, 0.3), 2) if payment == 1 else 0.0
    pu, do = _zone(rng), _zone(rng)
    airport_fee = 1.75 if 132 in (pu, do) else 0.0
    extras = 1.0 + 0.5 + 1.0 + 2.5  # extra, mta_tax, improvement_surcharge, congestion
    return {
        "VendorID": rng.choice([1, 2]),
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + timedelta(minutes=minutes),
        "passenger_count": rng.choices([1, 2, 3, 4, None], weights=[70, 15, 5, 5, 5])[0],
        "trip_distance": distance,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": pu,
        "DOLocationID": do,
        "payment_type": payment,
        "fare_amount": fare,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": tip,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": round(fare + tip + extras + airport_fee, 2),
        "congestion_surcharge": 2.5,
        "Airport_fee": airport_fee,
    }


def inject_defect(rng: random.Random, trip: dict, kind: str, start: datetime) -> dict:
    t = dict(trip)
    if kind == "zero_distance":
        t["trip_distance"] = 0.0
    elif kind == "refund":
        t["fare_amount"], t["total_amount"] = -abs(t["fare_amount"]), -abs(t["total_amount"])
    elif kind == "clock_error":
        t["tpep_dropoff_datetime"] = t["tpep_pickup_datetime"] - timedelta(minutes=5)
    elif kind == "wrong_month":
        t["tpep_pickup_datetime"] = start - timedelta(days=rng.randint(1, 400))
        t["tpep_dropoff_datetime"] = t["tpep_pickup_datetime"] + timedelta(minutes=12)
    elif kind == "bad_zone":
        t["PULocationID"] = 999
    return t


DEFECTS = {  # share of rows
    "zero_distance": 0.012,
    "refund": 0.008,
    "clock_error": 0.003,
    "wrong_month": 0.002,
    "bad_zone": 0.002,
}
DUPLICATE_SHARE = 0.01


def generate(year: int, month: int, rows: int, seed: int = 42) -> pa.Table:
    rng = random.Random(seed)
    start = datetime(year, month, 1)
    nxt = datetime(year + month // 12, month % 12 + 1, 1)
    days = (nxt - start).days

    trips = []
    for _ in range(rows):
        trip = make_trip(rng, start, days)
        roll, cumulative = rng.random(), 0.0
        for kind, share in DEFECTS.items():
            cumulative += share
            if roll < cumulative:
                trip = inject_defect(rng, trip, kind, start)
                break
        trips.append(trip)
    trips += [dict(t) for t in rng.sample(trips, int(rows * DUPLICATE_SHARE))]
    rng.shuffle(trips)
    return pa.Table.from_pylist(trips, schema=SCHEMA)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--month", default="2024-01", help="YYYY-MM")
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--lake", type=Path, default=ROOT / "data" / "lake")
    args = parser.parse_args()

    year, month = (int(x) for x in args.month.split("-"))
    label = f"{year:04d}-{month:02d}"
    trips_path = args.lake / "raw" / "yellow" / label / f"yellow_tripdata_{label}.parquet"
    trips_path.parent.mkdir(parents=True, exist_ok=True)
    table = generate(year, month, args.rows)
    pq.write_table(table, trips_path)

    zones_path = args.lake / "raw" / "zones" / "taxi_zone_lookup.csv"
    zones_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(ZONES_SEED, zones_path)
    print(f"Wrote {table.num_rows} synthetic trips to {trips_path}")


if __name__ == "__main__":
    main()
