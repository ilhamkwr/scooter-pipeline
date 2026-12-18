"""Extract, transform, and load scooter trip CSV data."""

import csv
import json
from pathlib import Path
from typing import Dict, Iterable, List

REQUIRED_COLUMNS = {"trip_id", "scooter_id", "start_time", "duration_min", "distance_km"}


def extract(csv_path: Path) -> List[Dict[str, str]]:
    """Read trip rows from a CSV file, validating the header."""
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = REQUIRED_COLUMNS - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"missing columns in {csv_path}: {sorted(missing)}")
        return list(reader)


def transform(rows: Iterable[Dict[str, str]]) -> List[Dict[str, object]]:
    """Normalize each trip row to typed values."""
    trips = []
    for row in rows:
        duration = float(row["duration_min"])
        distance = float(row["distance_km"])
        trips.append(
            {
                "trip_id": row["trip_id"],
                "scooter_id": row["scooter_id"],
                "start_time": row["start_time"],
                "duration_min": duration,
                "distance_km": distance,
                "avg_speed_kmh": round(distance / (duration / 60.0), 2) if duration > 0 else 0.0,
            }
        )
    return trips


def summarize(trips: List[Dict[str, object]]) -> Dict[str, object]:
    """Aggregate trip metrics overall and per scooter."""
    per_scooter: Dict[str, Dict[str, float]] = {}
    for t in trips:
        s = per_scooter.setdefault(t["scooter_id"], {"trips": 0, "distance_km": 0.0, "duration_min": 0.0})
        s["trips"] += 1
        s["distance_km"] += t["distance_km"]
        s["duration_min"] += t["duration_min"]

    for s in per_scooter.values():
        s["distance_km"] = round(s["distance_km"], 2)
        s["duration_min"] = round(s["duration_min"], 2)

    return {
        "total_trips": len(trips),
        "total_distance_km": round(sum(t["distance_km"] for t in trips), 2),
        "total_duration_min": round(sum(t["duration_min"] for t in trips), 2),
        "per_scooter": per_scooter,
    }


def load(payload: Dict[str, object], output_path: Path) -> Path:
    """Write the summary payload as JSON."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, sort_keys=True)
    return output_path


def run(input_csv: Path, output_json: Path) -> Dict[str, object]:
    """Run the full extract -> transform -> load pipeline."""
    trips = transform(extract(input_csv))
    summary = summarize(trips)
    load(summary, output_json)
    return summary
