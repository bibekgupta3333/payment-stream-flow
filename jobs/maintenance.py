"""Operate on managed tables only. Orphan deletion is a separate manual action."""

import argparse
from datetime import UTC, datetime, timedelta

from jobs.stream import spark_session


def maintain(spark, action: str, *, delete_confirmed: bool = False):
    cutoff = (datetime.now(UTC) - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
    for name in ("bronze", "silver", "gold"):
        table = f"payments.{name}"
        if action == "compact":
            files = spark.sql(
                f"SELECT 1 FROM lake.{table}.files WHERE file_size_in_bytes < 67108864 LIMIT 2"
            )
            if files.count() < 2:
                continue
            call = f"rewrite_data_files(table => '{table}', options => map('min-input-files','2'))"
        elif action == "expire":
            call = f"expire_snapshots(table => '{table}', older_than => TIMESTAMP '{cutoff}', retain_last => 5)"
        elif action == "orphans":
            call = f"remove_orphan_files(table => '{table}', older_than => TIMESTAMP '{cutoff}', dry_run => {str(not delete_confirmed).lower()})"
        else:
            raise ValueError(action)
        print(call)
        spark.sql(f"CALL lake.system.{call}").show(truncate=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["compact", "expire", "orphans"])
    parser.add_argument("--delete-reviewed-orphans", action="store_true")
    args = parser.parse_args()
    with spark_session() as session:
        maintain(session, args.action, delete_confirmed=args.delete_reviewed_orphans)
