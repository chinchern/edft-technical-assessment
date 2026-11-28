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


def _integer(value):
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


def _identifier(value):
    if isinstance(value, str) and value.strip():
        return value
    return pd.NA


def _price(value):
    try:
        number = float(str(value))
    except ValueError:
        return pd.NA
    return number if isfinite(number) else pd.NA


def run_pipeline(source_df: pd.DataFrame) -> dict:
    """Return typed clean rows, raw rejected rows with reasons, and counts."""
    if not source_df.columns.is_unique:
        raise ValueError("Source column names must be unique")
    missing = [column for column in SCHEMA if column not in source_df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(missing)}")

    # Reset labels so validation and keep-last semantics follow physical row order.
    raw = source_df.loc[:, list(SCHEMA)].reset_index(drop=True)
    timestamps = raw["trade_ts"].map(str, na_action="ignore").astype("string")
    has_date_and_time = timestamps.str.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", na=False)
    # Construct nullable integers directly to avoid intermediary float inference.
    typed = pd.DataFrame(
        {
            "trade_id": pd.array([_integer(value) for value in raw["trade_id"]], dtype="Int64"),
            "trader_id": raw["trader_id"].map(_identifier),
            "instrument": raw["instrument"].map(_identifier),
            "notional": pd.array([_integer(value) for value in raw["notional"]], dtype="Int64"),
            "price": raw["price"].map(_price),
            "trade_ts": pd.to_datetime(
                timestamps.where(has_date_and_time),
                format="ISO8601",
                errors="coerce",
                utc=True,
            ),
        }
    )
    typed = typed.astype(SCHEMA)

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
