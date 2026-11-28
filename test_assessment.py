import unittest
from pathlib import Path

import pandas as pd

from q2_pipeline import SCHEMA, run_pipeline

COLUMNS = list(SCHEMA)
SAMPLE_CSV = Path(__file__).parent / "seeds" / "raw_trades.csv"


class PipelineTests(unittest.TestCase):
    def test_assessment_sample(self):
        source = pd.read_csv(SAMPLE_CSV, dtype=str)
        result = run_pipeline(source)
        self.assertEqual(
            result["stats"], {"rows-in": 7, "rows-rejected": 0, "rows-out": 7}
        )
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

        self.assertEqual(
            result["stats"], {"rows-in": 5, "rows-rejected": 3, "rows-out": 1}
        )
        self.assertEqual(result["clean"]["trade_id"].tolist(), [2999])
        self.assertEqual(result["clean"]["notional"].tolist(), [9007199254740993])
        self.assertEqual(result["rejected"]["source_row"].tolist(), [2, 3, 4])
        self.assertEqual(
            result["rejected"]["notional"].tolist(),
            ["100.5", 100, "9223372036854775808"],
        )
        self.assertEqual(
            result["rejected"]["rejection_reason"].tolist(),
            [
                "Missing or invalid: notional, price",
                "Missing or invalid: trader_id, trade_ts",
                "Missing or invalid: notional",
            ],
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
        source = pd.read_csv(SAMPLE_CSV, dtype=str, nrows=1)
        source["trade_ts"] = pd.to_datetime(["2025-09-01"])
        result = run_pipeline(source)
        self.assertEqual(
            result["clean"]["trade_ts"].tolist(), [pd.Timestamp("2025-09-01", tz="UTC")]
        )

    def test_nanosecond_timestamps_stay_distinct(self):
        source = pd.DataFrame(
            [
                (1, "T", "GAS", 100, 10, "2025-09-01T08:00:00.000000001Z"),
                (2, "T", "GAS", 100, 10, "2025-09-01T08:00:00.000000002Z"),
                (3, "T", "GAS", 100, 10, "2500-09-01T08:00:00Z"),
            ],
            columns=COLUMNS,
        )
        with self.assertLogs("q2_pipeline", level="WARNING"):
            result = run_pipeline(source)

        self.assertEqual(result["clean"]["trade_id"].tolist(), [1, 2])
        self.assertEqual(result["clean"]["trade_ts"].dt.nanosecond.tolist(), [1, 2])
        self.assertEqual(result["rejected"]["source_row"].tolist(), [2])


if __name__ == "__main__":
    unittest.main()
