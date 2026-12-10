"""Save Chicago inspection snapshots for the Snowflake pipeline"""

import argparse
from collections import Counter
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import uuid

from dotenv import dotenv_values

if __package__:
    from .source_io import build_api_session, get_json, write_json_atomic
else:
    from source_io import build_api_session, get_json, write_json_atomic

PROJECT_DIR = Path(__file__).resolve().parents[1]
WORK_DIR = Path(os.environ.get("CROM_WORK_DIR") or PROJECT_DIR).expanduser().resolve()
DATASET_ID = "4ijn-s7e5"
DATA_URL = f"https://data.cityofchicago.org/resource/{DATASET_ID}.json"
METADATA_URL = f"https://data.cityofchicago.org/api/views/{DATASET_ID}.json"
DEFAULT_START = "2024-01-01"
FIELDS = (
    "inspection_id", "dba_name", "aka_name", "license_", "facility_type", "risk",
    "address", "city", "state", "zip", "inspection_date", "inspection_type",
    "results", "violations", "latitude", "longitude",
)
KNOWN_RESULTS = {"Pass", "Pass w/ Conditions", "Fail", "Out of Business", "No Entry",
                 "Business Not Located", "Not Ready"}


def settings():
    return {**dotenv_values(WORK_DIR / ".env"), **os.environ}


def atomic_json(path, content):
    write_json_atomic(path, content, overwrite=True)


def file_sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def usable_license(value):
    value = str(value or "").strip()
    return bool(value) and value.isascii() and value.isdigit() and int(value) > 0


def build_session():
    return build_api_session(settings().get("SOCRATA_APP_TOKEN_CHI"))


def source_state(session, start_date):
    metadata = get_json(session, METADATA_URL)
    available = {column.get("fieldName") for column in metadata.get("columns", [])}
    if metadata.get("id") != DATASET_ID or set(FIELDS) - available:
        raise ValueError("Chicago dataset identity or required fields changed")
    where = f"inspection_date >= '{start_date}T00:00:00'"
    rows = get_json(session, DATA_URL, {
        "$select": "count(*) as row_count,min(inspection_date) as first_date,"
                   "max(inspection_date) as last_date",
        "$where": where,
    })
    if not isinstance(rows, list) or len(rows) != 1:
        raise ValueError("Unexpected Chicago coverage response")
    coverage = rows[0]
    state = {"dataset_id": DATASET_ID, "start_date": start_date,
             "rows_updated_at": metadata.get("rowsUpdatedAt"),
             "row_count": int(coverage["row_count"]),
             "first_date": coverage.get("first_date"), "last_date": coverage.get("last_date")}
    if state["row_count"] <= 0 or not all(state[k] for k in ("rows_updated_at", "first_date", "last_date")):
        raise ValueError("Chicago source is empty or has no usable version/date coverage")
    state["source_version"] = hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()
    return state


def download_snapshot(session, path, state, page_size):
    """Page through inspection IDs and check the full download before saving the snapshot"""
    count = 0
    last_id = -1
    first_date = last_date = None
    results, facilities, types = Counter(), Counter(), Counter()
    restaurants = missing_license = potential_duplicates = 0
    fingerprints = set()
    partial = path.with_suffix(path.suffix + ".part")
    partial.parent.mkdir(parents=True, exist_ok=True)
    with partial.open("x", encoding="utf-8") as handle:
        while count < state["row_count"]:
            page = get_json(session, DATA_URL, {
                "$select": ",".join(FIELDS), "$order": "inspection_id ASC", "$limit": page_size,
                "$where": f"inspection_date >= '{state['start_date']}T00:00:00' AND inspection_id > {last_id}",
            })
            if not isinstance(page, list) or not page or len(page) > page_size:
                raise ValueError("Chicago returned an empty/invalid page before the expected count")
            for row in page:
                if not isinstance(row, dict):
                    raise ValueError("Chicago returned a non-object row")
                source_id = str(row.get("inspection_id", ""))
                if not source_id.isascii() or not source_id.isdigit() or int(source_id) <= last_id:
                    raise ValueError("Chicago inspection IDs are missing, duplicated, or unordered")
                last_id = int(source_id)
                inspection_date = row.get("inspection_date")
                if not inspection_date or date.fromisoformat(inspection_date[:10]) < date.fromisoformat(state["start_date"]):
                    raise ValueError("Chicago returned an invalid or out-of-window inspection date")
                first_date = min(first_date, inspection_date) if first_date else inspection_date
                last_date = max(last_date, inspection_date) if last_date else inspection_date
                results[row.get("results") or "(missing)"] += 1
                facilities[row.get("facility_type") or "(missing)"] += 1
                types[row.get("inspection_type") or "(missing)"] += 1
                if (row.get("facility_type") or "").strip().upper() == "RESTAURANT" and (row.get("city") or "").strip().upper() == "CHICAGO" and (row.get("state") or "").strip().upper() == "IL":
                    restaurants += 1
                    missing_license += not usable_license(row.get("license_"))
                # Keep matching reports under different IDs and flag them for review
                fingerprint = json.dumps({k: v for k, v in row.items() if k != "inspection_id"}, sort_keys=True)
                potential_duplicates += fingerprint in fingerprints
                fingerprints.add(fingerprint)
                handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
                count += 1
            print(f"Downloaded {count:,} of {state['row_count']:,} Chicago inspections")
    if count != state["row_count"] or first_date != state["first_date"] or last_date != state["last_date"]:
        raise ValueError("Chicago snapshot count/date coverage differs from source coverage")
    if source_state(session, state["start_date"]) != state:
        raise ValueError("Chicago source changed during extraction; rerun for a fresh snapshot")
    partial.rename(path)
    return {"source_rows": count, "distinct_inspection_ids": count,
            "restaurant_rows_in_chicago": restaurants,
            "restaurant_rows_without_usable_license": missing_license,
            "potential_duplicate_reports": potential_duplicates,
            "results": dict(results), "facility_types": dict(facilities), "inspection_types": dict(types),
            "unknown_results": sorted(set(results) - KNOWN_RESULTS)}


def validate_manifest(path):
    """Check the saved file against its manifest before reuse or loading"""
    content = json.loads(path.read_text(encoding="utf-8"))
    if content.get("status") != "succeeded" or content.get("dataset_id") != DATASET_ID:
        raise ValueError("Expected a successful Chicago snapshot manifest")
    uuid.UUID(content["batch_id"])
    date.fromisoformat(content["source"]["start_date"])
    relative = Path(content["snapshot_path"])
    snapshot = (WORK_DIR / relative).resolve()
    if relative.is_absolute() or not snapshot.is_relative_to((WORK_DIR / "data/raw/chicago_inspections").resolve()):
        raise ValueError("Snapshot path must be inside data/raw/chicago_inspections")
    if file_sha256(snapshot) != content["snapshot_sha256"]:
        raise ValueError("Saved Chicago snapshot checksum differs from its manifest")
    return content, snapshot


def extract(start_date=DEFAULT_START, page_size=5000):
    """Reuse a checked snapshot when the source has not changed"""
    date.fromisoformat(start_date)
    if not 1 <= page_size <= 50000:
        raise ValueError("Page size must be between 1 and 50000")
    with build_session() as session:
        state = source_state(session, start_date)
        for manifest_path in sorted((WORK_DIR / "data/manifests").glob("chicago_inspections_*.json"), reverse=True):
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if manifest.get("status") == "succeeded" and manifest.get("source", {}).get("source_version") == state["source_version"]:
                validate_manifest(manifest_path)
                print(f"Chicago source version already saved: {manifest_path.name}")
                return manifest_path
        batch_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        snapshot = WORK_DIR / "data/raw/chicago_inspections" / now.date().isoformat() / f"full_{batch_id}.jsonl"
        manifest_path = WORK_DIR / "data/manifests" / f"chicago_inspections_{now.date()}_{batch_id}.json"
        try:
            profile = download_snapshot(session, snapshot, state, page_size)
            manifest = {"status": "succeeded", "dataset_id": DATASET_ID, "batch_id": batch_id,
                        "source": state, "data_url": DATA_URL, "metadata_url": METADATA_URL,
                        "extracted_at_utc": datetime.now(timezone.utc).isoformat(),
                        "snapshot_path": str(snapshot.relative_to(WORK_DIR)), "snapshot_sha256": file_sha256(snapshot),
                        "profile": profile,
                        "checks": {"source_unchanged": True, "ids_unique": True, "rows_reconciled": True}}
            atomic_json(manifest_path, manifest)
            print(f"CHICAGO EXTRACTION: PASS ({profile['source_rows']:,} rows)")
            return manifest_path
        except Exception as error:
            atomic_json(manifest_path, {"status": "failed", "dataset_id": DATASET_ID, "batch_id": batch_id,
                                       "source": state, "error_type": type(error).__name__})
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date", default=DEFAULT_START)
    parser.add_argument("--page-size", type=int, default=5000)
    args = parser.parse_args()
    try:
        print(extract(args.start_date, args.page_size))
    except Exception as error:
        print(f"CHICAGO EXTRACTION: FAIL ({type(error).__name__}); previous successful snapshots are unchanged")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
