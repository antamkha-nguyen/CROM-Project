"""Check the Snowflake metrics with fixture data inside a rolled-back transaction

Run after bootstrap with the real warehouse test enabled
RUN_SNOWFLAKE_INTEGRATION=1 python -m unittest discover -s tests -p test_snowflake_integration.py -v"""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
import unittest
import uuid

import snowflake.connector

from ingest.load_snowflake import connection_options, execute_script, identifier
from ingest.pull_chicago_inspections import settings


@unittest.skipUnless(os.environ.get("RUN_SNOWFLAKE_INTEGRATION") == "1", "Opt-in: requires the configured Snowflake warehouse")
class SnowflakeMetricIntegrationTests(unittest.TestCase):
    def test_metrics_against_independent_fixture_expectations(self):
        config = settings()
        database = identifier(config.get("SNOWFLAKE_DATABASE") or "CHICAGO_RESTAURANT_OPS")
        warehouse = identifier(config.get("SNOWFLAKE_WAREHOUSE") or "CHICAGO_OPS_WH")
        batch_id = str(uuid.uuid4())
        base = {"facility_type": "Restaurant", "city": "CHICAGO", "state": "IL",
                "inspection_date": "2025-01-02T00:00:00.000", "inspection_type": "Canvass",
                "zip": "60601", "risk": "Risk 1 (High)", "license_": "100", "dba_name": "TEST FIXTURE"}
        rows = [
            {**base, "inspection_id": "1", "results": "Pass", "violations": "10. ISSUE A - Comments: one | 10. ISSUE A - Comments: two | 20. ISSUE B"},
            {**base, "inspection_id": "2", "results": "Fail", "inspection_date": "2025-01-03T00:00:00.000", "violations": "10. ISSUE A"},
            {**base, "inspection_id": "3", "results": "Pass w/ Conditions", "license_": "0"},
            {**base, "inspection_id": "4", "results": "No Entry", "license_": "200", "zip": "60602"},
            {**base, "inspection_id": "5", "results": "Fail", "facility_type": "School"},
            {**base, "inspection_id": "6", "results": "Fail", "city": "EVANSTON"},
            {**base, "inspection_id": "7", "results": "A new result", "license_": "201", "zip": "60602", "violations": "unparseable text"},
            {**base, "inspection_id": "8", "results": "Pass", "inspection_date": "2025-01-03T00:00:00.000"},
        ]
        with closing(snowflake.connector.connect(**connection_options(config))) as connection:
            with connection.cursor() as cursor:
                cursor.execute(f"USE DATABASE {database}")
                cursor.execute(f"USE WAREHOUSE {warehouse}")
                cursor.execute("BEGIN")
                try:
                    cursor.execute("INSERT INTO RAW.CHICAGO_BATCHES "
                                   "(BATCH_ID,SOURCE_VERSION,SNAPSHOT_SHA256,SOURCE_ROW_COUNT,EXTRACTED_AT,START_DATE,DATA_THROUGH,POTENTIAL_DUPLICATE_REPORTS) "
                                   "VALUES (%s,%s,%s,8,%s,'2024-01-01','2025-01-03',0)",
                                   (batch_id, "test-" + batch_id, "fixture", datetime.now(timezone.utc)))
                    for row in rows:
                        cursor.execute("INSERT INTO RAW.CHICAGO_INSPECTIONS SELECT %s, PARSE_JSON(%s)",
                                       (batch_id, json.dumps(row)))
                    execute_script(cursor, "transform.sql", database, warehouse, batch_id)
                    checks = execute_script(cursor, "checks.sql", database, warehouse, batch_id)
                    self.assertTrue(all(count == 0 for _, count in checks), checks)
                    cursor.execute("SELECT COUNT(*), COUNT_IF(ESTABLISHMENT_KEY IS NULL) FROM ANALYTICS.FACT_INSPECTION")
                    self.assertEqual(tuple(cursor.fetchone()), (6, 1))
                    cursor.execute("SELECT SUM(FAIL_COUNT),SUM(GRADED_COUNT),SUM(FAIL_COUNT)/NULLIF(SUM(GRADED_COUNT),0) "
                                   "FROM ANALYTICS.V_OUTCOME_TRENDS")
                    failed, graded, rate = cursor.fetchone()
                    self.assertEqual((failed, graded), (1, 4))
                    self.assertAlmostEqual(float(rate), 0.25)
                    cursor.execute("SELECT GRADED_COUNT,FAILURE_SHARE FROM ANALYTICS.V_OUTCOME_TRENDS WHERE ZIP='60602'")
                    self.assertEqual(tuple(cursor.fetchone()), (0, None))
                    cursor.execute("SELECT SUM(INSPECTIONS_WITH_ISSUE) FROM ANALYTICS.V_RECURRING_ISSUES WHERE VIOLATION_CODE='10'")
                    self.assertEqual(cursor.fetchone()[0], 2)
                    cursor.execute("SELECT LATEST_INSPECTION_ID,LATEST_RESULT FROM ANALYTICS.DIM_ESTABLISHMENT WHERE LICENSE_NUMBER='100'")
                    self.assertEqual(tuple(cursor.fetchone()), (8, "Pass"))
                    cursor.execute("SELECT UNKNOWN_RESULT_INSPECTIONS,UNPARSED_VIOLATION_SEGMENTS FROM ANALYTICS.V_DATA_QUALITY")
                    self.assertEqual(tuple(cursor.fetchone()), (1, 1))
                finally:
                    # Roll back the fixture data even when a check fails so the saved model stays unchanged
                    cursor.execute("ROLLBACK")


if __name__ == "__main__":
    unittest.main()
