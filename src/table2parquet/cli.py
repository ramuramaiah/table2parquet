from __future__ import annotations

import argparse
import duckdb
from pathlib import Path

from .archiver import archive, load_config, setup_mysql


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Archive MySQL records and related rows to Parquet."
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config/archive.json"),
        help="JSON archive configuration (default: config/archive.json)",
    )
    parser.add_argument(
        "--delete",
        action="store_true",
        help="Delete archived rows from MySQL after exporting Parquet files.",
    )
    parser.add_argument(
        "--mysql-host",
        "--host",
        dest="mysql_host",
        help="MySQL host (overrides MYSQL_HOST).",
    )
    parser.add_argument(
        "--mysql-port",
        "--port",
        dest="mysql_port",
        type=int,
        help="MySQL TCP port (overrides MYSQL_TCP_PORT).",
    )
    parser.add_argument(
        "--mysql-database",
        "--database",
        dest="mysql_database",
        help="MySQL database name (overrides MYSQL_DATABASE).",
    )
    parser.add_argument(
        "--mysql-user",
        "--user",
        dest="mysql_user",
        help="MySQL user (overrides MYSQL_USER).",
    )
    parser.add_argument(
        "--mysql-password",
        "--password",
        dest="mysql_password",
        help="MySQL password (overrides MYSQL_PWD).",
    )
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    connection: duckdb.DuckDBPyConnection | None = None
    try:
        connection = setup_mysql()
        result = archive(
            load_config(args.config),
            delete=args.delete,
            connection=connection,
            mysql_host=args.mysql_host,
            mysql_port=args.mysql_port,
            mysql_database=args.mysql_database,
            mysql_user=args.mysql_user,
            mysql_password=args.mysql_password,
        )
    finally:
        if connection is not None:
            connection.close()
    if result.run_directory is None:
        print("No records matched the archive predicates.")
        return

    print(
        f"Archived {result.root_count} root records to "
        f"{result.run_directory.resolve()}"
    )
    for table, count in result.row_counts.items():
        print(f"  {table}: {count} rows")
    if result.deleted:
        print("Deleted archived rows from MySQL.")
