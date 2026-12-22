from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import shutil
import uuid

import duckdb


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_MYSQL_CATALOG = "mysql_db"
_ROOT_BATCH_SIZE = 500
_COMPARISON_OPERATORS = {"=", "!=", "<>", "<", "<=", ">", ">="}


@dataclass(frozen=True)
class Relationship:
    table: str
    parent: str
    join_key: str


@dataclass(frozen=True)
class Predicate:
    column: str
    operator: str
    value: object = None


@dataclass(frozen=True)
class ArchiveConfig:
    root_table: str
    root_key: str
    predicates: tuple[Predicate, ...]
    output_dir: Path
    relationships: tuple[Relationship, ...]

    @property
    def relationship_by_table(self) -> dict[str, Relationship]:
        return {relationship.table: relationship for relationship in self.relationships}

    @property
    def tables(self) -> tuple[str, ...]:
        return (self.root_table, *(r.table for r in self.relationships))

    def path_from_root(self, table: str) -> tuple[Relationship, ...]:
        if table not in self.tables:
            raise ValueError(f"Unknown archive table: {table}")

        by_table = self.relationship_by_table
        path: list[Relationship] = []
        current = table
        while current != self.root_table:
            relationship = by_table[current]
            path.append(relationship)
            current = relationship.parent
        path.reverse()
        return tuple(path)

    def archive_order(self) -> tuple[str, ...]:
        by_table = self.relationship_by_table

        def depth(table: str) -> int:
            if table == self.root_table:
                return 0
            return depth(by_table[table].parent) + 1

        return tuple(
            sorted(
                self.tables,
                key=lambda table: (-depth(table), self.tables.index(table)),
            )
        )


@dataclass(frozen=True)
class ArchiveResult:
    root_count: int
    run_directory: Path | None
    row_counts: dict[str, int]
    deleted: bool


def _identifier(value: object, field: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"{field} must be a simple SQL identifier")
    return value


def _required_string(data: dict[str, object], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"archive.{key} must be a non-empty string")
    return value


def _predicate_value(value: object, field: str) -> object:
    if isinstance(value, dict):
        days_ago = value.get("days_ago")
        if (
            len(value) == 1
            and type(days_ago) is int
            and days_ago >= 0
        ):
            return value
        raise ValueError(
            f"{field} must be a JSON scalar, array, or {{\"days_ago\": N}}"
        )
    if isinstance(value, list):
        if not value or any(
            item is None or isinstance(item, (dict, list)) for item in value
        ):
            raise ValueError(f"{field} must contain non-null JSON scalar values")
        return value
    if value is None:
        raise ValueError(f"{field} cannot be null; use IS NULL instead")
    if not isinstance(value, (str, int, float, bool)):
        raise ValueError(f"{field} must be a JSON scalar or array")
    return value


def _load_predicates(archive: dict[str, object]) -> tuple[Predicate, ...]:
    predicates_data = archive.get("predicates")
    if not isinstance(predicates_data, list):
        raise ValueError("archive.predicates must be an array")

    predicates: list[Predicate] = []
    for index, item in enumerate(predicates_data):
        field = f"predicates[{index}]"
        if not isinstance(item, dict):
            raise ValueError(f"archive.{field} must be an object")
        column = _identifier(
            _required_string(item, "column"), f"{field}.column"
        )
        operator = _required_string(item, "operator").upper()
        if operator not in _COMPARISON_OPERATORS | {"IN", "NOT IN", "IS NULL", "IS NOT NULL"}:
            raise ValueError(f"{field}.operator is not supported: {operator}")

        if operator in {"IS NULL", "IS NOT NULL"}:
            if "value" in item:
                raise ValueError(f"{field} must not include value for {operator}")
            value = None
        else:
            if "value" not in item:
                raise ValueError(f"{field}.value is required for {operator}")
            value = _predicate_value(item["value"], f"{field}.value")
            if operator in {"IN", "NOT IN"} and not isinstance(value, list):
                raise ValueError(f"{field}.value must be a non-empty array for {operator}")
            if operator not in {"IN", "NOT IN"} and isinstance(value, list):
                raise ValueError(f"{field}.value must be a scalar for {operator}")

        predicates.append(Predicate(column, operator, value))
    return tuple(predicates)


def load_config(path: Path) -> ArchiveConfig:
    with path.open(encoding="utf-8") as config_file:
        data = json.load(config_file)
    if not isinstance(data, dict):
        raise ValueError("Configuration must contain a JSON object")
    archive = data.get("archive")
    if not isinstance(archive, dict):
        raise ValueError("Configuration must contain an 'archive' object")

    root_table = _identifier(_required_string(archive, "root_table"), "root_table")
    root_key = _identifier(_required_string(archive, "root_key"), "root_key")
    predicates = _load_predicates(archive)
    output_dir_value = _required_string(archive, "output_dir")
    relationships_data = archive.get("relationships")
    if not isinstance(relationships_data, list):
        raise ValueError("archive.relationships must be an array of tables")

    relationships: list[Relationship] = []
    for index, item in enumerate(relationships_data):
        if not isinstance(item, dict):
            raise ValueError(f"archive.relationships[{index}] must be a table")
        relationships.append(
            Relationship(
                table=_identifier(
                    _required_string(item, "table"),
                    f"relationships[{index}].table",
                ),
                parent=_identifier(
                    _required_string(item, "parent"),
                    f"relationships[{index}].parent",
                ),
                join_key=_identifier(
                    _required_string(item, "join_key"),
                    f"relationships[{index}].join_key",
                ),
            )
        )

    table_names = [root_table, *(relationship.table for relationship in relationships)]
    if len(table_names) != len(set(table_names)):
        raise ValueError("Each table may appear only once in the archive graph")
    by_table = {relationship.table: relationship for relationship in relationships}
    for relationship in relationships:
        if relationship.table == root_table:
            raise ValueError("The root table cannot have a parent relationship")
        if relationship.parent not in table_names:
            raise ValueError(
                f"Unknown parent {relationship.parent!r} for {relationship.table!r}"
            )

    config = ArchiveConfig(
        root_table=root_table,
        root_key=root_key,
        predicates=predicates,
        output_dir=Path(output_dir_value),
        relationships=tuple(relationships),
    )
    for table in table_names:
        seen: set[str] = set()
        current = table
        while current != root_table:
            if current in seen:
                raise ValueError(f"Cycle detected in relationships at {current!r}")
            seen.add(current)
            relationship = by_table.get(current)
            if relationship is None:
                raise ValueError(
                    f"Table {current!r} is not connected to root {root_table!r}"
                )
            current = relationship.parent
    return config


def _from_clause(config: ArchiveConfig, table: str) -> tuple[str, str]:
    path = config.path_from_root(table)
    clauses = [f"FROM {_MYSQL_CATALOG}.{config.root_table} AS t0"]
    for index, relationship in enumerate(path, start=1):
        clauses.append(
            f"JOIN {_MYSQL_CATALOG}.{relationship.table} AS t{index} "
            f"ON t{index}.{relationship.join_key} = "
            f"t{index - 1}.{relationship.join_key}"
        )
    return " ".join(clauses), f"t{len(path)}"


def build_export_query(config: ArchiveConfig, table: str, root_count: int) -> str:
    if root_count <= 0:
        raise ValueError("root_count must be positive")
    from_clause, table_alias = _from_clause(config, table)
    placeholders = ", ".join("?" for _ in range(root_count))
    return (
        f"SELECT {table_alias}.* {from_clause} "
        f"WHERE t0.{config.root_key} IN ({placeholders})"
    )


def _related_keys_query(config: ArchiveConfig, table: str, root_count: int) -> str:
    if table == config.root_table:
        key = config.root_key
    else:
        key = config.relationship_by_table[table].join_key
    from_clause, table_alias = _from_clause(config, table)
    placeholders = ", ".join("?" for _ in range(root_count))
    return (
        f"SELECT DISTINCT {table_alias}.{key} {from_clause} "
        f"WHERE t0.{config.root_key} IN ({placeholders})"
    )


def _resolve_mysql_settings(
    *,
    mysql_host: str | None = None,
    mysql_port: int | str | None = None,
    mysql_database: str | None = None,
    mysql_user: str | None = None,
    mysql_password: str | None = None,
) -> dict[str, str]:
    values = {
        "MYSQL_HOST": mysql_host if mysql_host is not None else os.environ.get("MYSQL_HOST"),
        "MYSQL_TCP_PORT": str(mysql_port) if mysql_port is not None else os.environ.get("MYSQL_TCP_PORT"),
        "MYSQL_DATABASE": mysql_database if mysql_database is not None else os.environ.get("MYSQL_DATABASE"),
        "MYSQL_USER": mysql_user if mysql_user is not None else os.environ.get("MYSQL_USER"),
        "MYSQL_PWD": mysql_password if mysql_password is not None else os.environ.get("MYSQL_PWD"),
    }
    missing = [
        name for name in ("MYSQL_DATABASE", "MYSQL_USER", "MYSQL_PWD")
        if not values[name]
    ]
    if missing:
        raise RuntimeError(
            "Set the MySQL connection via CLI arguments or environment variables: "
            + ", ".join(missing)
            + " (MYSQL_HOST and MYSQL_TCP_PORT are optional)"
        )
    return {name: value for name, value in values.items() if value is not None}


def _sql_string_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _create_mysql_secret(
    connection: duckdb.DuckDBPyConnection,
    settings: dict[str, str],
) -> str:
    secret_name = f"table2parquet_mysql_{uuid.uuid4().hex}"
    options = ["TYPE mysql"]
    for setting, option in (
        ("MYSQL_HOST", "HOST"),
        ("MYSQL_DATABASE", "DATABASE"),
        ("MYSQL_USER", "USER"),
        ("MYSQL_PWD", "PASSWORD"),
    ):
        if setting in settings:
            options.append(
                f"{option} {_sql_string_literal(settings[setting])}"
            )

    port = settings.get("MYSQL_TCP_PORT")
    if port is not None:
        try:
            port_number = int(port)
        except ValueError as error:
            raise ValueError("MYSQL_TCP_PORT must be an integer") from error
        if not 0 <= port_number <= 65535:
            raise ValueError("MYSQL_TCP_PORT must be between 0 and 65535")
        options.append(f"PORT {port_number}")

    connection.execute(
        f"CREATE SECRET {secret_name} ({', '.join(options)})"
    )
    return secret_name


def build_root_query(config: ArchiveConfig, as_of: date) -> tuple[str, list[object]]:
    clauses: list[str] = []
    parameters: list[object] = []
    for predicate in config.predicates:
        if predicate.operator in {"IS NULL", "IS NOT NULL"}:
            clauses.append(f"t0.{predicate.column} {predicate.operator}")
            continue

        value = predicate.value
        if isinstance(value, dict):
            days_ago = value.get("days_ago")
            if type(days_ago) is not int:
                raise ValueError("Relative date predicate requires integer days_ago")
            value = as_of - timedelta(days=days_ago)
        if predicate.operator in {"IN", "NOT IN"}:
            values = value
            if not isinstance(values, list):
                raise ValueError(f"{predicate.operator} predicate requires an array")
            placeholders = ", ".join("?" for _ in values)
            clauses.append(
                f"t0.{predicate.column} {predicate.operator} ({placeholders})"
            )
            parameters.extend(values)
        else:
            clauses.append(f"t0.{predicate.column} {predicate.operator} ?")
            parameters.append(value)

    query = f"SELECT DISTINCT t0.{config.root_key} FROM {_MYSQL_CATALOG}.{config.root_table} AS t0"
    if clauses:
        query += " WHERE " + " AND ".join(clauses)
    return query, parameters


def _root_ids(
    connection: duckdb.DuckDBPyConnection,
    config: ArchiveConfig,
    as_of: date,
) -> list[object]:
    query, parameters = build_root_query(config, as_of)
    rows = connection.execute(query, parameters).fetchall()
    return list(dict.fromkeys(row[0] for row in rows))


def _copy_parquet(
    connection: duckdb.DuckDBPyConnection,
    query: str,
    root_ids: list[object],
    output_path: Path,
) -> int:
    connection.execute(
        f"COPY ({query}) TO ? (FORMAT PARQUET)",
        [*root_ids, str(output_path)],
    )
    count = connection.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [str(output_path)]
    ).fetchone()
    if count is None:
        raise RuntimeError(f"Could not validate Parquet file: {output_path}")
    return int(count[0])


def _delete_matching_rows(
    connection: duckdb.DuckDBPyConnection,
    table: str,
    key: str,
    values: list[object],
) -> None:
    for offset in range(0, len(values), _ROOT_BATCH_SIZE):
        batch = values[offset : offset + _ROOT_BATCH_SIZE]
        placeholders = ", ".join("?" for _ in batch)
        connection.execute(
            f"DELETE FROM {_MYSQL_CATALOG}.{table} "
            f"WHERE {key} IN ({placeholders})",
            batch,
        )


def setup_mysql() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("INSTALL mysql")
    connection.execute("LOAD mysql")
    return connection


def archive(
    config: ArchiveConfig,
    *,
    delete: bool = False,
    as_of: date | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
    mysql_host: str | None = None,
    mysql_port: int | str | None = None,
    mysql_database: str | None = None,
    mysql_user: str | None = None,
    mysql_password: str | None = None,
) -> ArchiveResult:
    mysql_settings = _resolve_mysql_settings(
        mysql_host=mysql_host,
        mysql_port=mysql_port,
        mysql_database=mysql_database,
        mysql_user=mysql_user,
        mysql_password=mysql_password,
    )
    config.output_dir.mkdir(parents=True, exist_ok=True)

    now = datetime.now(timezone.utc)
    run_id = f"{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"
    staging_dir = config.output_dir / f".{run_id}.partial"
    run_dir = config.output_dir / run_id
    if run_dir.exists() or staging_dir.exists():
        raise FileExistsError(f"Archive run path already exists for {run_id}")
    staging_dir.mkdir()

    owns_connection = connection is None
    transaction_open = False
    try:
        if connection is None:
            connection = setup_mysql()
        secret_name = _create_mysql_secret(connection, mysql_settings)
        connection.execute(
            f"ATTACH '' AS mysql_db (TYPE MYSQL, SECRET {secret_name})"
        )
        connection.execute("BEGIN TRANSACTION")
        transaction_open = True

        root_ids = _root_ids(connection, config, as_of or date.today())
        if not root_ids:
            connection.execute("COMMIT")
            transaction_open = False
            staging_dir.rmdir()
            return ArchiveResult(0, None, {}, False)

        row_counts: dict[str, int] = {}
        keys_by_table: dict[str, list[object]] = {}
        for table in config.archive_order():
            batch_counts = 0
            for batch_number, offset in enumerate(
                range(0, len(root_ids), _ROOT_BATCH_SIZE), start=1
            ):
                root_batch = root_ids[offset : offset + _ROOT_BATCH_SIZE]
                query = build_export_query(config, table, len(root_batch))
                output_path = staging_dir / f"{table}-{batch_number:05d}.parquet"
                batch_counts += _copy_parquet(
                    connection, query, root_batch, output_path
                )
            row_counts[table] = batch_counts

            if delete:
                keys: list[object] = []
                for offset in range(0, len(root_ids), _ROOT_BATCH_SIZE):
                    root_batch = root_ids[offset : offset + _ROOT_BATCH_SIZE]
                    key_query = _related_keys_query(
                        config, table, len(root_batch)
                    )
                    keys.extend(
                        row[0]
                        for row in connection.execute(
                            key_query, root_batch
                        ).fetchall()
                        if row[0] is not None
                    )
                keys_by_table[table] = list(dict.fromkeys(keys))

        staging_dir.replace(run_dir)
        if delete:
            for table in config.archive_order():
                key = (
                    config.root_key
                    if table == config.root_table
                    else config.relationship_by_table[table].join_key
                )
                _delete_matching_rows(
                    connection, table, key, keys_by_table[table]
                )

        connection.execute("COMMIT")
        transaction_open = False
        return ArchiveResult(len(root_ids), run_dir, row_counts, delete)
    except Exception as error:
        if transaction_open and connection is not None:
            try:
                connection.execute("ROLLBACK")
            except Exception as rollback_error:
                error.add_note(f"MySQL rollback also failed: {rollback_error}")
        if staging_dir.exists():
            try:
                shutil.rmtree(staging_dir)
            except OSError as cleanup_error:
                error.add_note(f"Could not remove staging directory: {cleanup_error}")
        raise
    finally:
        if owns_connection and connection is not None:
            connection.close()
