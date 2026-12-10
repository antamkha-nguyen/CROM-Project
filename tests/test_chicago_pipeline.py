"""Check snapshot reuse and failure recovery so refreshes keep the previous results available"""

import csv
from datetime import datetime, timezone
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

from ingest import pull_chicago_inspections as chicago
from ingest import load_snowflake as warehouse

BATCH = "00000000-0000-4000-8000-000000000001"


def source_state(count=2):
    return {"dataset_id": chicago.DATASET_ID, "start_date": "2024-01-01", "rows_updated_at": 123,
            "row_count": count, "first_date": "2024-01-02T00:00:00.000",
            "last_date": "2024-02-01T00:00:00.000", "source_version": "version-1"}


def reports():
    return [{"inspection_id": "1", "inspection_date": "2024-01-02T00:00:00.000",
             "facility_type": "Restaurant", "city": "CHICAGO", "state": "IL", "results": "Fail", "license_": "0"},
            {"inspection_id": "3", "inspection_date": "2024-02-01T00:00:00.000",
             "facility_type": "School", "city": "CHICAGO", "state": "IL", "results": "Pass", "license_": "10"}]


class ChicagoSnapshotTests(unittest.TestCase):
    def test_keyset_pagination_and_restaurant_profile(self):
        rows = reports()
        with TemporaryDirectory() as directory:
            snapshot = Path(directory) / "full.jsonl"
            with patch.object(chicago, "get_json", side_effect=[[rows[0]], [rows[1]]]) as fetch, \
                 patch.object(chicago, "source_state", return_value=source_state()), redirect_stdout(io.StringIO()):
                profile = chicago.download_snapshot(None, snapshot, source_state(), 1)
            self.assertEqual(len(snapshot.read_text().splitlines()), 2)
            self.assertIn("inspection_id > -1", fetch.call_args_list[0].args[2]["$where"])
            self.assertIn("inspection_id > 1", fetch.call_args_list[1].args[2]["$where"])
            self.assertEqual(profile["restaurant_rows_in_chicago"], 1)
            self.assertEqual(profile["restaurant_rows_without_usable_license"], 1)

    def test_duplicate_id_never_publishes_snapshot(self):
        rows = reports()
        rows[1]["inspection_id"] = "1"
        with TemporaryDirectory() as directory:
            snapshot = Path(directory) / "full.jsonl"
            with patch.object(chicago, "get_json", return_value=rows):
                with self.assertRaisesRegex(ValueError, "duplicated"):
                    chicago.download_snapshot(None, snapshot, source_state(), 2)
            self.assertFalse(snapshot.exists())
            self.assertTrue(snapshot.with_suffix(".jsonl.part").exists())

    def test_source_change_never_publishes_snapshot(self):
        with TemporaryDirectory() as directory:
            snapshot = Path(directory) / "full.jsonl"
            with patch.object(chicago, "get_json", return_value=reports()), \
                 patch.object(chicago, "source_state", return_value={**source_state(), "rows_updated_at": 999}), \
                 redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(ValueError, "changed"):
                    chicago.download_snapshot(None, snapshot, source_state(), 2)
            self.assertFalse(snapshot.exists())

    def test_early_empty_page_is_failure(self):
        with TemporaryDirectory() as directory, patch.object(chicago, "get_json", return_value=[]):
            with self.assertRaisesRegex(ValueError, "empty"):
                chicago.download_snapshot(None, Path(directory) / "full.jsonl", source_state(), 2)

    def test_different_ids_with_same_report_are_flagged_and_retained(self):
        rows = reports()
        rows[1] = {**rows[0], "inspection_id": "2"}
        state = {**source_state(), "last_date": rows[0]["inspection_date"]}
        with TemporaryDirectory() as directory, patch.object(chicago, "get_json", return_value=rows), \
             patch.object(chicago, "source_state", return_value=state), redirect_stdout(io.StringIO()):
            snapshot = Path(directory) / "full.jsonl"
            profile = chicago.download_snapshot(None, snapshot, state, 2)
            self.assertEqual(profile["potential_duplicate_reports"], 1)
            self.assertEqual(len(snapshot.read_text().splitlines()), 2)

    def test_usable_license_matches_the_documented_boundary(self):
        for value in (None, "", "0", "000", "-1", "1.5", "unknown", "１２"):
            with self.subTest(value=value):
                self.assertFalse(chicago.usable_license(value))
        for value in ("123", " 123 ", "00123"):
            self.assertTrue(chicago.usable_license(value))

    def test_unchanged_source_is_reused_and_tampering_is_rejected(self):
        with TemporaryDirectory() as directory, patch.object(chicago, "WORK_DIR", Path(directory)), \
             patch.object(chicago, "build_session", return_value=MagicMock()), \
             patch.object(chicago, "source_state", return_value=source_state()), \
             patch.object(chicago, "get_json", return_value=reports()) as fetch, redirect_stdout(io.StringIO()):
            first = chicago.extract()
            second = chicago.extract()
            self.assertEqual(first, second)
            self.assertEqual(fetch.call_count, 1)
            manifest = json.loads(first.read_text())
            snapshot = Path(directory) / manifest["snapshot_path"]
            snapshot.write_text(snapshot.read_text() + "{}\n")
            with self.assertRaisesRegex(ValueError, "checksum"):
                chicago.extract()

    def test_manifest_cannot_escape_the_raw_directory(self):
        with TemporaryDirectory() as directory, patch.object(chicago, "WORK_DIR", Path(directory)):
            path = Path(directory) / "bad.json"
            path.write_text(json.dumps({"status": "succeeded", "dataset_id": chicago.DATASET_ID,
                                       "batch_id": BATCH, "source": {"start_date": "2024-01-01"},
                                       "snapshot_path": "../../outside.jsonl"}))
            with self.assertRaisesRegex(ValueError, "inside"):
                chicago.validate_manifest(path)


class WarehousePublicationTests(unittest.TestCase):
    def make_cursor(self):
        cursor = MagicMock()
        cursor.fetchall.return_value = []
        cursor.fetchone.side_effect = [None, (2, 2), (2,)]
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value = cursor
        return connection, cursor

    def manifest(self):
        return {"batch_id": BATCH, "source": source_state(), "snapshot_sha256": "abc",
                "extracted_at_utc": datetime(2026, 1, 1, tzinfo=timezone.utc).isoformat(),
                "profile": {"potential_duplicate_reports": 0}}

    def test_failed_check_rolls_back_instead_of_committing(self):
        connection, cursor = self.make_cursor()
        with patch.object(warehouse, "execute_script", side_effect=[[], [("inspection_id_unique", 1)]]):
            with self.assertRaisesRegex(ValueError, "checks failed"):
                warehouse.publish_snapshot(connection, self.manifest(), Path("/tmp/snapshot.jsonl"), "OPS", "OPS_WH")
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertIn("BEGIN", statements)
        self.assertEqual(statements[-1], "ROLLBACK")
        self.assertNotIn("COMMIT", statements)

    def test_validated_load_commits_after_checks(self):
        connection, cursor = self.make_cursor()
        with patch.object(warehouse, "execute_script", side_effect=[[], [("inspection_id_unique", 0)]]):
            result = warehouse.publish_snapshot(connection, self.manifest(), Path("/tmp/snapshot.jsonl"), "OPS", "OPS_WH")
        self.assertEqual(result["status"], "published")
        self.assertEqual(cursor.execute.call_args.args[0], "COMMIT")

    def test_already_loaded_batch_does_not_insert_or_copy_again(self):
        connection, cursor = self.make_cursor()
        cursor.fetchall.side_effect = [[(BATCH, "abc", 2)], [(BATCH,)]]
        cursor.fetchone.side_effect = [(2,)]
        with patch.object(warehouse, "execute_script", return_value=[("ok", 0)]):
            result = warehouse.publish_snapshot(connection, self.manifest(), Path("/tmp/snapshot.jsonl"), "OPS", "OPS_WH")
        self.assertEqual(result["status"], "already_loaded")
        self.assertFalse(any(call.args[0].startswith(("INSERT", "PUT", "COPY", "BEGIN")) for call in cursor.execute.call_args_list))

    def test_staged_count_failure_happens_before_transaction(self):
        connection, cursor = self.make_cursor()
        cursor.fetchone.side_effect = [None, (1, 1)]
        with self.assertRaisesRegex(ValueError, "Staged row count"):
            warehouse.publish_snapshot(connection, self.manifest(), Path("/tmp/snapshot.jsonl"), "OPS", "OPS_WH")
        self.assertFalse(any(call.args[0] == "BEGIN" for call in cursor.execute.call_args_list))

    def test_newer_published_snapshot_cannot_be_downgraded(self):
        connection, cursor = self.make_cursor()
        cursor.fetchone.side_effect = [(datetime(2027, 1, 1, tzinfo=timezone.utc),)]
        with self.assertRaisesRegex(ValueError, "older extraction"):
            warehouse.publish_snapshot(connection, self.manifest(), Path("/tmp/snapshot.jsonl"), "OPS", "OPS_WH")
        self.assertFalse(any(call.args[0].startswith("PUT") for call in cursor.execute.call_args_list))

    def test_configuration_rejects_sql_identifiers_with_statements(self):
        with self.assertRaises(ValueError):
            warehouse.identifier("OPS; DROP DATABASE OTHER")
        self.assertEqual(warehouse.identifier("chicago_ops"), "CHICAGO_OPS")
        with self.assertRaisesRegex(ValueError, "SNOWFLAKE_ACCOUNT"):
            warehouse.connection_options({})
        self.assertEqual(warehouse.connection_options({"SNOWFLAKE_CONNECTION_NAME": "local"})["connection_name"], "local")


    def test_encrypted_key_configuration(self):
        options = warehouse.connection_options({"SNOWFLAKE_ACCOUNT": "example", "SNOWFLAKE_USER": "tester",
                                                "SNOWFLAKE_PRIVATE_KEY_FILE": "example.p8",
                                                "SNOWFLAKE_PRIVATE_KEY_FILE_PWD": "fixture"})
        self.assertEqual(options["authenticator"], "SNOWFLAKE_JWT")
        self.assertEqual(options["private_key_file_pwd"], "fixture")


class CsvExportTests(unittest.TestCase):
    def connection(self, broken=False):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.description = [("BATCH_ID",), ("VALUE",), ("INSPECTION_COUNT",)]
        rows = [("wrong" if broken else BATCH, "reported, text\nnext line", 1)]
        cursor.fetchmany.side_effect = [rows, [], rows, [], rows, [], rows, []]
        cursor.fetchall.return_value = [(BATCH,)]
        return connection

    def test_exports_publish_together_with_counts_and_checksums(self):
        with TemporaryDirectory() as directory, patch.object(warehouse, "WORK_DIR", Path(directory)):
            root = Path(directory) / "output" / "power-bi"
            destination = warehouse.export_csv(self.connection(), BATCH)
            self.assertEqual(destination.parent, root)
            latest = json.loads((root / "latest.json").read_text())
            self.assertEqual(latest["directory"], destination.name)
            self.assertEqual(set(latest["files"]), set(warehouse.EXPORTS))
            for filename, detail in latest["files"].items():
                self.assertEqual(detail["rows"], 1)
                self.assertEqual(detail["sha256"], chicago.file_sha256(destination / filename))
                with (destination / filename).open(newline="") as handle:
                    self.assertEqual(list(csv.reader(handle))[1][1], "reported, text\nnext line")

    def test_failed_export_preserves_previous_receipt_and_files(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            prior = warehouse.export_csv(self.connection(), BATCH, root)
            receipt = (root / "latest.json").read_bytes()
            with self.assertRaisesRegex(ValueError, "changed"):
                warehouse.export_csv(self.connection(broken=True), BATCH, root)
            self.assertEqual((root / "latest.json").read_bytes(), receipt)
            self.assertTrue((prior / "establishment_history.csv").exists())

    def test_export_count_mismatch_never_advances_receipt(self):
        with TemporaryDirectory() as directory:
            connection = self.connection()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.fetchmany.side_effect = [[(BATCH, "row", 3)], [], [(BATCH, "row", 1)], [],
                                           [(BATCH, "row", 1)], [], [(BATCH, "row", 1)], []]
            with self.assertRaisesRegex(ValueError, "do not reconcile"):
                warehouse.export_csv(connection, BATCH, Path(directory))
            self.assertFalse((Path(directory) / "latest.json").exists())


if __name__ == "__main__":
    unittest.main()
