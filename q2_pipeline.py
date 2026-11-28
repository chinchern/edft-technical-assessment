"""Validate and deduplicate one batch of trades in source arrival order."""

import logging
from decimal import Decimal, InvalidOperation
from math import isfinite

import pandas as pd

LOGGER = logging.getLogger(__name__)
SCHEMA = {
    "trade_id": "Int64",
    "trader_id": "string",
    "instrument": "string",
    "notional": "Int64",
    "price": "Float64",
    "trade_ts": "datetime64[ns, UTC]",
}
KEY = ["trader_id", "instrument", "trade_ts"]


def _parse_integer(value):
    # Parsing through Decimal preserves large integer strings and rejects fractions.
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return pd.NA
    if (
        number.is_finite()
        and -(2**63) <= number < 2**63
        and number == number.to_integral_value()
    ):
        return int(number)
    return pd.NA


def _parse_identifier(value):
    if isinstance(value, str) and value.strip():
        return value
    return pd.NA


def _parse_price(value):
    try:
        number = float(str(value))
    except ValueError:
        return pd.NA
    return number if isfinite(number) else pd.NA


def _parse_trade_timestamps(values: pd.Series) -> pd.Series:
    timestamps = values.map(str, na_action="ignore").astype("string")
    # Require a date and time so a date-only string cannot become a midnight trade.
    has_date_and_time = timestamps.str.match(
        r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", na=False
    )
    return pd.to_datetime(
        timestamps.where(has_date_and_time),
        format="ISO8601",
        errors="coerce",
        utc=True,
    )


def run_pipeline(source_df: pd.DataFrame) -> dict:
    """Validate, coerce, and deduplicate one batch of trade data.

    Args:
        source_df: Rows in arrival order, with all six columns in `SCHEMA`.
            Index labels and extra columns are ignored. Timestamps without an
            offset are treated as UTC.

    Returns:
        A dictionary with `clean`, `rejected`, and `stats`. Clean rows use the
        schema dtypes and keep the last valid arrival per trader, instrument,
        and UTC timestamp. Rejected rows retain the original trade fields,
        zero-based source position, and a reason, which is also logged.
        Stats report input rows, rejected rows, and rows left after deduplication.

    Raises:
        ValueError: A required column is missing or a column name appears twice.
    """
    if not source_df.columns.is_unique:
        raise ValueError("Source column names must be unique")
    missing = [column for column in SCHEMA if column not in source_df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(missing)}")

    # Reset labels so validation and keep-last semantics follow physical row order.
    raw = source_df.loc[:, list(SCHEMA)].reset_index(drop=True)
    # Construct nullable integers directly to avoid intermediary float inference.
    typed = pd.DataFrame(
        {
            "trade_id": pd.array(
                [_parse_integer(value) for value in raw["trade_id"]], dtype="Int64"
            ),
            "trader_id": raw["trader_id"].map(_parse_identifier),
            "instrument": raw["instrument"].map(_parse_identifier),
            "notional": pd.array(
                [_parse_integer(value) for value in raw["notional"]], dtype="Int64"
            ),
            "price": raw["price"].map(_parse_price),
            "trade_ts": _parse_trade_timestamps(raw["trade_ts"]),
        }
    ).astype(SCHEMA)

    invalid = typed.isna()
    rejected_mask = invalid.any(axis=1)
    rejected = raw.loc[rejected_mask].copy()
    rejected.insert(0, "source_row", rejected.index)
    reasons = []
    for position, fields in invalid.loc[rejected_mask].iterrows():
        reason = "Missing or invalid: " + ", ".join(fields.index[fields])
        LOGGER.warning("Rejected source row %d (%s)", position, reason)
        reasons.append(reason)
    rejected["rejection_reason"] = pd.array(reasons, dtype="string")

    # Validate first so a malformed later arrival cannot replace a valid one.
    clean = typed.loc[~rejected_mask].drop_duplicates(subset=KEY, keep="last")
    return {
        "clean": clean.reset_index(drop=True),
        "rejected": rejected.reset_index(drop=True),
        "stats": {
            "rows-in": len(raw),
            "rows-rejected": len(rejected),
            "rows-out": len(clean),
        },
    }
