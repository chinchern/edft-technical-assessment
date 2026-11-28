"""Validate and deduplicate one batch of trades in source arrival order."""

import logging
import re
from decimal import Decimal, InvalidOperation

import pandas as pd
from pydantic import (
    BaseModel,
    ConfigDict,
    FiniteFloat,
    ValidationError,
    field_validator,
)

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


class Trade(BaseModel):
    """A source trade coerced to the types required by the pipeline."""

    model_config = ConfigDict(strict=True, arbitrary_types_allowed=True)

    trade_id: int
    trader_id: str
    instrument: str
    notional: int
    price: FiniteFloat
    trade_ts: pd.Timestamp

    @field_validator("trade_id", "notional", mode="before")
    @classmethod
    def parse_integer(cls, value: object) -> int:
        """Parse a signed 64-bit integer without rounding or losing precision."""
        try:
            number = Decimal(str(value))
        except InvalidOperation as error:
            raise ValueError("expected a whole number") from error
        if (
            not number.is_finite()
            or not -(2**63) <= number < 2**63
            or number != number.to_integral_value()
        ):
            raise ValueError("expected a whole number in the signed 64-bit range")
        return int(number)

    @field_validator("trader_id", "instrument")
    @classmethod
    def require_identifier(cls, value: str) -> str:
        """Reject blank identifiers while keeping their original text."""
        if not value.strip():
            raise ValueError("expected a nonblank identifier")
        return value

    @field_validator("price", mode="before")
    @classmethod
    def parse_price(cls, value: object) -> float:
        """Coerce numeric strings before checking that the price is finite."""
        return float(str(value))

    @field_validator("trade_ts", mode="before")
    @classmethod
    def parse_timestamp(cls, value: object) -> pd.Timestamp:
        """Parse a full date and time into UTC at nanosecond precision."""
        text = str(value)
        if not re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", text):
            raise ValueError("expected an ISO 8601 date and time")
        timestamp = pd.to_datetime(text, format="ISO8601", errors="coerce", utc=True)
        if pd.isna(timestamp):
            raise ValueError("invalid or out-of-range timestamp")
        return timestamp.as_unit("ns")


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
    valid_rows = []
    rejected_positions = []
    rejection_reasons = []
    for position, values in enumerate(raw.itertuples(index=False, name=None)):
        try:
            trade = Trade.model_validate(dict(zip(SCHEMA, values)))
        except ValidationError as error:
            fields = ", ".join(
                str(issue["loc"][0]) for issue in error.errors(include_input=False)
            )
            reason = "Missing or invalid: " + fields
            LOGGER.warning("Rejected source row %d (%s)", position, reason)
            rejected_positions.append(position)
            rejection_reasons.append(reason)
        else:
            valid_rows.append(trade.model_dump())

    rejected = raw.iloc[rejected_positions].copy()
    rejected.insert(0, "source_row", rejected.index)
    rejected["rejection_reason"] = pd.array(rejection_reasons, dtype="string")

    # Validate first so a malformed later arrival cannot replace a valid one.
    typed = pd.DataFrame(valid_rows, columns=list(SCHEMA)).astype(SCHEMA)
    clean = typed.drop_duplicates(subset=KEY, keep="last")
    return {
        "clean": clean.reset_index(drop=True),
        "rejected": rejected.reset_index(drop=True),
        "stats": {
            "rows-in": len(raw),
            "rows-rejected": len(rejected),
            "rows-out": len(clean),
        },
    }
