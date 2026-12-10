"""Load the checked Chicago snapshot into Snowflake and export the dashboard data"""

import argparse
from contextlib import closing
import csv
from datetime import datetime, timezone
import io
from pathlib import Path
import re
import tempfile
import uuid

import snowflake.connector
from snowflake.connector.util_text import split_statements

if __package__:
    from .pull_chicago_inspections import PROJECT_DIR, WORK_DIR, atomic_json, file_sha256, settings, validate_manifest
else:
    from pull_chicago_inspections import PROJECT_DIR, WORK_DIR, atomic_json, file_sha256, settings, validate_manifest

EXPORTS = {
    "outcome_trends.csv": "V_OUTCOME_TRENDS",
    "recurring_issues.csv": "V_RECURRING_ISSUES",
    "establishment_history.csv": "V_ESTABLISHMENT_HISTORY",
    "data_quality.csv": "V_DATA_QUALITY",
}


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError("Use simple unquoted Snowflake database/warehouse identifiers")
    return value.upper()


def connection_options(config):
    options = {"login_timeout": 30, "network_timeout": 90,
               "session_parameters": {"QUERY_TAG": "chicago_restaurant_operations"}}
    named = config.get("SNOWFLAKE_CONNECTION_NAME")
    if named:
        options["connection_name"] = named
    else:
        missing = [key for key in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER") if not config.get(key)]
        if missing:
            raise ValueError("Set " + ", ".join(missing) + " locally, or SNOWFLAKE_CONNECTION_NAME")
        options.update(account=config["SNOWFLAKE_ACCOUNT"], user=config["SNOWFLAKE_USER"])
        if config.get("SNOWFLAKE_PRIVATE_KEY_FILE"):
            options["private_key_file"] = config["SNOWFLAKE_PRIVATE_KEY_FILE"]
            options["authenticator"] = "SNOWFLAKE_JWT"
            if config.get("SNOWFLAKE_PRIVATE_KEY_FILE_PWD"):
                options["private_key_file_pwd"] = config["SNOWFLAKE_PRIVATE_KEY_FILE_PWD"]
        elif config.get("SNOWFLAKE_PASSWORD"):
            options["password"] = config["SNOWFLAKE_PASSWORD"]
            options["authenticator"] = config.get("SNOWFLAKE_AUTHENTICATOR") or "snowflake"
            if config.get("SNOWFLAKE_PASSCODE"):
                options["passcode"] = config["SNOWFLAKE_PASSCODE"]
        else:
            options["authenticator"] = config.get("SNOWFLAKE_AUTHENTICATOR") or "externalbrowser"
    if config.get("SNOWFLAKE_ROLE"):
        options["role"] = config["SNOWFLAKE_ROLE"]
    return options


def execute_script(cursor, name, database, warehouse, batch_id=None):
    text = (PROJECT_DIR / "sql/snowflake" / name).read_text(encoding="utf-8")
    values = {"DATABASE": identifier(database), "WAREHOUSE": identifier(warehouse)}
    if batch_id:
        values["BATCH_ID"] = str(uuid.UUID(batch_id))
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    if "{{" in text:
        raise ValueError("Unresolved SQL template value")
    results = []
    for statement, _ in split_statements(io.StringIO(text)):
        cursor.execute(statement)
        if name == "checks.sql":
            results.extend(cursor.fetchall())
    return results


def publish_snapshot(connection, manifest, snapshot, database, warehouse):
    """Publish the raw data and model together so a failed check keeps the previous results available"""
    batch_id = manifest["batch_id"]
    source = manifest["source"]
    count = source["row_count"]
    with connection.cursor() as cursor:
        cursor.execute("SELECT BATCH_ID, SNAPSHOT_SHA256, SOURCE_ROW_COUNT FROM RAW.CHICAGO_BATCHES "
                       "WHERE SOURCE_VERSION = %s OR BATCH_ID = %s", (source["source_version"], batch_id))
        existing = cursor.fetchall()
        if existing:
            if len(existing) != 1 or tuple(existing[0]) != (batch_id, manifest["snapshot_sha256"], count):
                raise ValueError("Existing Snowflake batch disagrees with this snapshot")
            cursor.execute("SELECT BATCH_ID FROM ANALYTICS.CURRENT_BATCH")
            if cursor.fetchall() != [(batch_id,)]:
                raise ValueError("This batch is historical; refusing to replace a later published snapshot")
            cursor.execute("SELECT COUNT(*) FROM RAW.CHICAGO_INSPECTIONS WHERE BATCH_ID = %s", (batch_id,))
            if cursor.fetchone()[0] != count:
                raise ValueError("Previously loaded Snowflake batch no longer reconciles")
            checks = execute_script(cursor, "checks.sql", database, warehouse, batch_id)
            if any(failures != 0 for _, failures in checks):
                raise ValueError("Previously published model failed warehouse checks")
            return {"status": "already_loaded", "batch_id": batch_id, "row_count": count, "checks": dict(checks)}

        cursor.execute("SELECT B.EXTRACTED_AT FROM ANALYTICS.CURRENT_BATCH C "
                       "JOIN RAW.CHICAGO_BATCHES B ON C.BATCH_ID = B.BATCH_ID")
        current = cursor.fetchone()
        extracted_at = datetime.fromisoformat(manifest["extracted_at_utc"])
        if current and current[0] > extracted_at:
            raise ValueError("Refusing to publish an older extraction over a newer one")

        # Create the temporary table before BEGIN so Snowflake does not commit the model changes early
        cursor.execute("CREATE OR REPLACE TEMPORARY TABLE RAW.TEMP_CHICAGO_LOAD (RECORD VARIANT)")
        file_uri = ("file://" + str(snapshot.resolve())).replace("'", "''")
        cursor.execute(f"PUT '{file_uri}' @RAW.CHICAGO_FILES/{batch_id}/ AUTO_COMPRESS=TRUE OVERWRITE=FALSE")
        cursor.execute(f"COPY INTO RAW.TEMP_CHICAGO_LOAD FROM @RAW.CHICAGO_FILES/{batch_id}/ "
                       "FILE_FORMAT=(TYPE=JSON) ON_ERROR='ABORT_STATEMENT' FORCE=TRUE")
        cursor.execute("SELECT COUNT(*), COUNT(DISTINCT TRY_TO_NUMBER(RECORD:inspection_id::VARCHAR)) "
                       "FROM RAW.TEMP_CHICAGO_LOAD")
        if tuple(cursor.fetchone()) != (count, count):
            raise ValueError("Staged row count or inspection-ID count differs from snapshot")

        cursor.execute("BEGIN")
        try:
            cursor.execute("INSERT INTO RAW.CHICAGO_INSPECTIONS SELECT %s, RECORD FROM RAW.TEMP_CHICAGO_LOAD", (batch_id,))
            cursor.execute("INSERT INTO RAW.CHICAGO_BATCHES "
                           "(BATCH_ID,SOURCE_VERSION,SNAPSHOT_SHA256,SOURCE_ROW_COUNT,EXTRACTED_AT,START_DATE,DATA_THROUGH,POTENTIAL_DUPLICATE_REPORTS) "
                           "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                           (batch_id, source["source_version"], manifest["snapshot_sha256"], count,
                            extracted_at, source["start_date"], source["last_date"][:10],
                            manifest["profile"]["potential_duplicate_reports"]))
            execute_script(cursor, "transform.sql", database, warehouse, batch_id)
            checks = execute_script(cursor, "checks.sql", database, warehouse, batch_id)
            failed = [name for name, failures in checks if failures != 0]
            cursor.execute("SELECT COUNT(*) FROM RAW.CHICAGO_INSPECTIONS WHERE BATCH_ID = %s", (batch_id,))
            if cursor.fetchone()[0] != count:
                failed.append("raw_rows_reconcile")
            if failed:
                raise ValueError("Warehouse checks failed: " + ", ".join(failed))
            cursor.execute("COMMIT")
        except BaseException:
            cursor.execute("ROLLBACK")
            raise
    return {"status": "published", "batch_id": batch_id, "row_count": count, "checks": dict(checks)}


def export_csv(connection, batch_id, output_root=None):
    """Finish all CSV exports before publishing their delivery receipt"""
    output_root = Path(output_root) if output_root else WORK_DIR / "output" / "power-bi"
    output_root.mkdir(parents=True, exist_ok=True)
    exported_at = datetime.now(timezone.utc)
    name = f"{exported_at.strftime('%Y%m%dT%H%M%S%fZ')}_{batch_id}"
    receipt = {"batch_id": batch_id, "exported_at_utc": exported_at.isoformat(), "files": {}}
    inspection_total = 0
    with tempfile.TemporaryDirectory(prefix=".export_", dir=output_root) as temporary:
        temporary = Path(temporary)
        with connection.cursor() as cursor:
            for filename, view in EXPORTS.items():
                cursor.execute(f"SELECT * FROM ANALYTICS.{view} ORDER BY ALL")
                columns = [column[0].lower() for column in cursor.description]
                if "batch_id" not in columns:
                    raise ValueError("Export view must carry its source batch")
                batch_index = columns.index("batch_id")
                count = 0
                path = temporary / filename
                with path.open("w", newline="", encoding="utf-8") as handle:
                    writer = csv.writer(handle)
                    writer.writerow(columns)
                    while True:
                        rows = cursor.fetchmany(5000)
                        if not rows:
                            break
                        if any(row[batch_index] != batch_id for row in rows):
                            raise ValueError("Published batch changed during CSV export")
                        if filename == "outcome_trends.csv":
                            inspection_total += sum(int(row[columns.index("inspection_count")]) for row in rows)
                        writer.writerows(rows)
                        count += len(rows)
                receipt["files"][filename] = {"rows": count, "sha256": file_sha256(path)}
            cursor.execute("SELECT BATCH_ID FROM ANALYTICS.CURRENT_BATCH")
            if cursor.fetchall() != [(batch_id,)]:
                raise ValueError("Published batch changed during CSV export")
        if receipt["files"]["establishment_history.csv"]["rows"] == 0:
            raise ValueError("Refusing to publish an empty restaurant export")
        if inspection_total != receipt["files"]["establishment_history.csv"]["rows"]:
            raise ValueError("Outcome totals do not reconcile to exported inspection history")
        receipt["checks"] = {"batch_consistent": True, "outcome_history_counts_reconcile": True}
        atomic_json(temporary / "export_manifest.json", receipt)
        destination = output_root / name
        temporary.rename(destination)
    atomic_json(output_root / "latest.json", {**receipt, "directory": name})
    return destination


def run(manifest_path, bootstrap=False):
    """Load the saved snapshot and export the checked Snowflake reporting views as CSVs"""
    manifest, snapshot = validate_manifest(Path(manifest_path))
    config = settings()
    options = connection_options(config)
    database = identifier(config.get("SNOWFLAKE_DATABASE") or "CHICAGO_RESTAURANT_OPS")
    warehouse = identifier(config.get("SNOWFLAKE_WAREHOUSE") or "CHICAGO_OPS_WH")
    with closing(snowflake.connector.connect(**options)) as connection:
        with connection.cursor() as cursor:
            if bootstrap:
                execute_script(cursor, "setup.sql", database, warehouse)
            else:
                cursor.execute(f"USE DATABASE {database}")
                cursor.execute(f"USE WAREHOUSE {warehouse}")
            execute_script(cursor, "views.sql", database, warehouse)
        result = publish_snapshot(connection, manifest, snapshot, database, warehouse)
        destination = export_csv(connection, manifest["batch_id"])
    print(f"SNOWFLAKE: {result['status']} ({result['row_count']:,} source rows)")
    print(f"CSV exports: {destination}")
    return destination


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--bootstrap", action="store_true", help="Create the dedicated project objects on first run")
    args = parser.parse_args()
    try:
        run(args.manifest, args.bootstrap)
    except Exception as error:
        # Keep account details out of terminal errors
        detail = str(error) if isinstance(error, ValueError) else type(error).__name__
        print(f"SNOWFLAKE PIPELINE: FAIL ({detail})")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
