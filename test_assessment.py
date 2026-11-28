import unittest
from pathlib import Path

import duckdb
import pandas as pd

from q2_pipeline import SCHEMA, run_pipeline


COLUMNS = list(SCHEMA)
SAMPLE_TRADES = [
    (3001, "T01", "POWER_DE_2026", 150000, "85.20", "2025-09-01 08:00:12"),
    (3002, "T01", "POWER_DE_2026", 150000, "85.20", "2025-09-01 08:00:45"),
    (3003, "T02", "GAS_TTF_Q1_26", 320000, "42.75", "2025-09-01 09:15:00"),
    (3004, "T01", "POWER_DE_2026", 150000, "86.10", "2025-09-01 10:30:00"),
    (3005, "T02", "GAS_TTF_Q1_26", 320000, "42.75", "2025-09-01 09:15:28"),
    (3006, "T03", "BRENT_DEC_25", 500000, "71.50", "2025-09-01 11:00:00"),
    (3007, "T03", "BRENT_DEC_25", 250000, "71.80", "2025-09-01 11:05:00"),
]


class SqlTests(unittest.TestCase):
    def query(self, trades):
        query = Path(__file__).with_name("q1_trades.sql").read_text()
        with duckdb.connect() as connection:
            connection.execute("""
                CREATE TABLE trades (
                    trade_id BIGINT PRIMARY KEY,
                    trader_id VARCHAR NOT NULL,
                    instrument VARCHAR NOT NULL,
                    notional BIGINT NOT NULL,
                    price DECIMAL(18, 6) NOT NULL,
                    trade_ts TIMESTAMP NOT NULL
                )
            """)
            connection.executemany("INSERT INTO trades VALUES (?, ?, ?, ?, ?, ?)", trades)
            result = connection.execute(query)
            self.assertEqual(
                [column[0] for column in result.description],
                COLUMNS + ["is_suspected_dup", "running_notional", "notional_rank"],
            )
            return {row[0]: row[6:] for row in result.fetchall()}

    def test_assessment_sample(self):
        self.assertEqual(
            self.query(SAMPLE_TRADES),
            {
                3001: (True, 150000, 1),
                3002: (True, 300000, 1),
                3003: (True, 320000, 1),
                3004: (False, 450000, 1),
                3005: (True, 640000, 1),
                3006: (False, 500000, 1),
                3007: (False, 750000, 2),
            },
        )

    def test_window_boundary_and_ties(self):
        trades = [
            (2, "T", "GAS", 100, "10", "2025-09-02 00:00:00"),
            (1, "T", "GAS", 100, "10", "2025-09-01 23:59:00"),
            (3, "T", "GAS", 100, "10", "2025-09-02 00:01:00.000001"),
            (5, "T", "GAS", 100, "11", "2025-09-02 00:01:00.000001"),
            (4, "T", "GAS", 50, "10", "2025-09-02 00:01:00.000001"),
            (6, "U", "POWER", 25, "10", "2025-09-02 00:00:00"),
            (7, "U", "POWER", 25, "10", "2025-09-02 00:00:00"),
        ]
        self.assertEqual(
            self.query(trades),
            {
                1: (True, 100, 1),
                2: (True, 200, 1),
                3: (False, 300, 1),
                4: (False, 350, 5),
                5: (False, 450, 1),
                6: (True, 25, 1),
                7: (True, 50, 1),
            },
        )


class PipelineTests(unittest.TestCase):
    def test_assessment_sample(self):
        source = pd.DataFrame(SAMPLE_TRADES, columns=COLUMNS)
        result = run_pipeline(source)
        self.assertEqual(result["stats"], {"rows-in": 7, "rows-rejected": 0, "rows-out": 7})
        self.assertEqual(result["clean"]["trade_id"].tolist(), list(range(3001, 3008)))
        self.assertEqual(result["clean"].dtypes.astype(str).to_dict(), SCHEMA)
        self.assertTrue(result["rejected"].empty)

    def test_validation_precedes_keep_last_in_feed_order(self):
        rows = [
            ("3001", "T", "GAS", "100", "10", "2025-09-01 08:00:00"),
            ("2999", "T", "GAS", "9007199254740993", "11", "2025-09-01T09:00:00+01:00"),
            ("2998", "T", "GAS", "100.5", "NaN", "2025-09-01 08:00:00"),
            ("2997", " ", "GAS", 100, 10, 2025),
            ("2996", "T", "GAS", "9223372036854775808", 10, "2025-09-01 10:00:00"),
        ]
        source = pd.DataFrame(rows, columns=COLUMNS, index=[50, 25, 25, -1, 2])
        source["extra"] = "ignored"
        original = source.copy(deep=True)
        with self.assertLogs("q2_pipeline", level="WARNING") as logs:
            result = run_pipeline(source)

        self.assertEqual(result["stats"], {"rows-in": 5, "rows-rejected": 3, "rows-out": 1})
        self.assertEqual(result["clean"]["trade_id"].tolist(), [2999])
        self.assertEqual(result["clean"]["notional"].tolist(), [9007199254740993])
        self.assertEqual(result["rejected"]["source_row"].tolist(), [2, 3, 4])
        self.assertEqual(result["rejected"]["notional"].tolist(), ["100.5", 100, "9223372036854775808"])
        self.assertEqual(
            result["rejected"]["rejection_reason"].tolist(),
            ["Missing or invalid: notional, price", "Missing or invalid: trader_id, trade_ts", "Missing or invalid: notional"],
        )
        self.assertEqual(len(logs.output), 3)
        pd.testing.assert_frame_equal(source, original)

    def test_empty_batch_and_structural_schema_error(self):
        source = pd.DataFrame(columns=COLUMNS)
        self.assertEqual(
            run_pipeline(source)["stats"],
            {"rows-in": 0, "rows-rejected": 0, "rows-out": 0},
        )
        with self.assertRaisesRegex(ValueError, "Missing required columns: price"):
            run_pipeline(source.drop(columns="price"))

    def test_already_typed_midnight_timestamp(self):
        source = pd.DataFrame([SAMPLE_TRADES[0]], columns=COLUMNS)
        source["trade_ts"] = pd.to_datetime(["2025-09-01"])
        result = run_pipeline(source)
        self.assertEqual(result["clean"]["trade_ts"].tolist(), [pd.Timestamp("2025-09-01", tz="UTC")])


if __name__ == "__main__":
    unittest.main()
