"""Generate synthetic reference data: customers, towers, stores, tower->zone map.

The tower->zone table is precomputed with a haversine check so the streaming job
does a cheap broadcast join instead of computing distances per event.

Usage:
    python -m geo_campaign.reference_data --out data/reference
    python -m geo_campaign.reference_data --upload-bucket <bucket>
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import math
import random
from pathlib import Path

from geo_campaign.geo import METRES_PER_DEGREE_LAT, haversine_m

# Harare, Zimbabwe (synthetic data only; store names and positions are invented).
CENTER = (-17.8292, 31.0522)
STORES = [
    ("S001", "CBD Flagship", -17.8292, 31.0522),
    ("S002", "Avondale Shops", -17.8040, 31.0350),
    ("S003", "Borrowdale Mall", -17.7690, 31.0950),
    ("S004", "Eastlea Outlet", -17.8250, 31.0950),
    ("S005", "Highfield Kiosk", -17.8700, 30.9900),
]
STORE_RADIUS_M = 1000
SEGMENTS = (["prepaid"] * 6) + (["postpaid"] * 3) + ["enterprise"]
AGE_BANDS = ["18-24", "25-34", "35-44", "45-54", "55+"]

FILES = {
    "customers": [
        "customer_id",
        "msisdn_hash",
        "segment",
        "age_band",
        "marketing_opt_in",
        "home_tower",
    ],
    "towers": ["tower_id", "lat", "lon"],
    "stores": ["store_id", "store_name", "lat", "lon", "radius_m"],
    "tower_zones": ["tower_id", "store_id", "store_name", "distance_m"],
}


def _point_within(
    rng: random.Random, lat: float, lon: float, radius_m: float
) -> tuple[float, float]:
    """Uniform random point inside a circle (small-area approximation)."""
    angle = rng.uniform(0, 2 * math.pi)
    dist = radius_m * math.sqrt(rng.random())
    d_lat = dist * math.cos(angle) / METRES_PER_DEGREE_LAT
    d_lon = dist * math.sin(angle) / (METRES_PER_DEGREE_LAT * math.cos(math.radians(lat)))
    return lat + d_lat, lon + d_lon


def generate(n_customers: int = 1000, n_towers: int = 50, seed: int = 42) -> dict[str, list[dict]]:
    rng = random.Random(seed)
    min_towers = 2 * len(STORES)
    if n_towers < min_towers:
        raise ValueError(f"n_towers must be >= {min_towers} so every store has coverage")

    stores = [
        {"store_id": sid, "store_name": name, "lat": lat, "lon": lon, "radius_m": STORE_RADIUS_M}
        for sid, name, lat, lon in STORES
    ]

    # Two towers deliberately inside each store zone, the rest scattered across the city.
    points: list[tuple[float, float]] = []
    for s in stores:
        for _ in range(2):
            points.append(_point_within(rng, s["lat"], s["lon"], s["radius_m"] * 0.8))
    while len(points) < n_towers:
        points.append((CENTER[0] + rng.uniform(-0.08, 0.08), CENTER[1] + rng.uniform(-0.10, 0.10)))
    towers = [
        {"tower_id": f"T{i:03d}", "lat": round(lat, 6), "lon": round(lon, 6)}
        for i, (lat, lon) in enumerate(points, start=1)
    ]

    tower_zones = []
    for t in towers:
        for s in stores:
            dist = haversine_m(t["lat"], t["lon"], s["lat"], s["lon"])
            if dist <= s["radius_m"]:
                tower_zones.append(
                    {
                        "tower_id": t["tower_id"],
                        "store_id": s["store_id"],
                        "store_name": s["store_name"],
                        "distance_m": round(dist, 1),
                    }
                )

    customers = []
    for i in range(1, n_customers + 1):
        customers.append(
            {
                "customer_id": f"C{i:05d}",
                # Hashed stand-in for the phone number: no raw PII in the pipeline.
                "msisdn_hash": hashlib.sha256(f"msisdn-{i}-{seed}".encode()).hexdigest()[:16],
                "segment": rng.choice(SEGMENTS),
                "age_band": rng.choice(AGE_BANDS),
                "marketing_opt_in": str(rng.random() < 0.7).lower(),
                "home_tower": rng.choice(towers)["tower_id"],
            }
        )
    return {"customers": customers, "towers": towers, "stores": stores, "tower_zones": tower_zones}


def write_csvs(out_dir: Path, data: dict[str, list[dict]]) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    for name, columns in FILES.items():
        path = out_dir / f"{name}.csv"
        with path.open("w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=columns, lineterminator="\n")
            writer.writeheader()
            writer.writerows(data[name])
        paths.append(path)
    return paths


def upload(paths: list[Path], bucket: str, prefix: str) -> None:
    import boto3  # imported lazily so local generation needs no AWS libs

    s3 = boto3.client("s3")
    for path in paths:
        key = f"{prefix.rstrip('/')}/{path.stem}/{path.name}"
        s3.upload_file(str(path), bucket, key)
        print(f"uploaded s3://{bucket}/{key}")


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--customers", type=int, default=1000)
    p.add_argument("--towers", type=int, default=50)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", type=Path, default=Path("data/reference"))
    p.add_argument("--upload-bucket", help="also upload the CSVs to this S3 bucket")
    p.add_argument("--prefix", default="reference/")
    args = p.parse_args()

    data = generate(args.customers, args.towers, args.seed)
    paths = write_csvs(args.out, data)
    print(
        f"wrote {len(data['customers'])} customers, {len(data['towers'])} towers, "
        f"{len(data['stores'])} stores, {len(data['tower_zones'])} tower-zone links to {args.out}"
    )
    if args.upload_bucket:
        upload(paths, args.upload_bucket, args.prefix)


if __name__ == "__main__":
    main()
