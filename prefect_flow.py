"""Run the Q2 sample as a scheduled Prefect workflow."""

from pathlib import Path

import duckdb
import pandas as pd
from prefect import flow, get_run_logger, task
from prefect.schedules import Cron

from q2_pipeline import run_pipeline

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "seeds" / "raw_trades.csv"
DESTINATION = ROOT / ".prefect-demo" / "loaded_trades.duckdb"


@task
def extract() -> pd.DataFrame:
    """Read the assessment CSV in arrival order."""
    source = pd.read_csv(SOURCE, dtype=str)
    get_run_logger().info("Read %d trades from %s", len(source), SOURCE.name)
    return source


@task
def validate(source: pd.DataFrame) -> pd.DataFrame:
    """Run Q2 and log validation and deduplication counts."""
    result = run_pipeline(source)
    stats = result["stats"]
    superseded = stats["rows-in"] - stats["rows-rejected"] - stats["rows-out"]
    get_run_logger().info(
        "%d clean, %d rejected, %d superseded",
        stats["rows-out"],
        stats["rows-rejected"],
        superseded,
    )
    return result["clean"]


@task
def load(clean: pd.DataFrame) -> None:
    """Load valid trades into a separate demo database."""
    DESTINATION.parent.mkdir(exist_ok=True)
    with duckdb.connect(str(DESTINATION)) as connection:
        connection.execute("""
            create table if not exists loaded_trades (
                trade_id bigint,
                trader_id varchar,
                instrument varchar,
                notional bigint,
                price double,
                trade_ts timestamptz,
                primary key (trader_id, instrument, trade_ts)
            )
        """)
        connection.register("clean_trades", clean)
        connection.execute(
            "insert or replace into loaded_trades select * from clean_trades"
        )
    get_run_logger().info("Loaded %d trades into loaded_trades", len(clean))


@flow(name="daily-trade-etl")
def daily_trade_etl() -> None:
    """Extract, validate and load the seven-trade sample."""
    source = extract.submit()
    clean = validate.submit(source)
    load.submit(clean).result()


if __name__ == "__main__":
    daily_trade_etl.serve(
        name="daily-utc", schedules=[Cron("0 1 * * *", timezone="UTC")]
    )
