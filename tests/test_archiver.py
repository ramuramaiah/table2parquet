from pathlib import Path
import os
import tempfile
import unittest
from datetime import date
from unittest.mock import Mock, patch

import duckdb

from table2parquet.archiver import (
    build_root_query,
    build_export_query,
    load_config,
    _create_mysql_secret,
    _resolve_mysql_settings,
    setup_mysql,
)
from table2parquet.cli import build_parser


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_CONFIG = PROJECT_ROOT / "config" / "archive.json"


class ArchiveConfigTests(unittest.TestCase):
    def test_initial_mysql_setup_installs_and_loads_extension(self) -> None:
        connection = Mock()
        with patch("table2parquet.archiver.duckdb.connect", return_value=connection):
            result = setup_mysql()

        self.assertIs(result, connection)
        connection.execute.assert_any_call("INSTALL mysql")
        connection.execute.assert_any_call("LOAD mysql")

    def test_mysql_cli_arguments_take_precedence_over_environment(self) -> None:
        environment = {
            "MYSQL_HOST": "env-host",
            "MYSQL_TCP_PORT": "3307",
            "MYSQL_DATABASE": "env_database",
            "MYSQL_USER": "env_user",
            "MYSQL_PWD": "env_password",
        }
        with patch.dict(os.environ, environment, clear=True):
            values = _resolve_mysql_settings(
                mysql_host="cli-host",
                mysql_port=3306,
                mysql_database="cli_database",
                mysql_user="cli_user",
                mysql_password="cli_password",
            )

        self.assertEqual(
            values,
            {
                "MYSQL_HOST": "cli-host",
                "MYSQL_TCP_PORT": "3306",
                "MYSQL_DATABASE": "cli_database",
                "MYSQL_USER": "cli_user",
                "MYSQL_PWD": "cli_password",
            },
        )

    def test_mysql_cli_arguments_fall_back_to_environment(self) -> None:
        environment = {
            "MYSQL_DATABASE": "env_database",
            "MYSQL_USER": "env_user",
            "MYSQL_PWD": "env_password",
        }
        with patch.dict(os.environ, environment, clear=True):
            values = _resolve_mysql_settings(mysql_host="cli-host")

        self.assertEqual(values["MYSQL_HOST"], "cli-host")
        self.assertEqual(values["MYSQL_DATABASE"], "env_database")
        self.assertEqual(values["MYSQL_USER"], "env_user")
        self.assertEqual(values["MYSQL_PWD"], "env_password")

    def test_mysql_secret_uses_values_without_mutating_environment(self) -> None:
        settings = {
            "MYSQL_HOST": "cli-host",
            "MYSQL_TCP_PORT": "3306",
            "MYSQL_DATABASE": "cli_database",
            "MYSQL_USER": "cli_user",
            "MYSQL_PWD": "p'assword",
        }
        connection = Mock()
        environment_before = os.environ.copy()

        secret_name = _create_mysql_secret(connection, settings)

        self.assertTrue(secret_name.startswith("table2parquet_mysql_"))
        statement = connection.execute.call_args.args[0]
        self.assertIn("HOST 'cli-host'", statement)
        self.assertIn("PORT 3306", statement)
        self.assertIn("DATABASE 'cli_database'", statement)
        self.assertIn("USER 'cli_user'", statement)
        self.assertIn("PASSWORD 'p''assword'", statement)
        self.assertEqual(os.environ, environment_before)

    def test_mysql_cli_parser_accepts_connection_arguments(self) -> None:
        args = build_parser().parse_args([
            "--mysql-host", "localhost",
            "--mysql-port", "3306",
            "--mysql-database", "b2b_gateway",
            "--mysql-user", "archiver",
            "--mysql-password", "secret",
        ])

        self.assertEqual(args.mysql_host, "localhost")
        self.assertEqual(args.mysql_port, 3306)
        self.assertEqual(args.mysql_database, "b2b_gateway")
        self.assertEqual(args.mysql_user, "archiver")
        self.assertEqual(args.mysql_password, "secret")

    def test_child_tables_are_ordered_before_their_parents(self) -> None:
        config = load_config(SAMPLE_CONFIG)

        order = config.archive_order()

        self.assertLess(order.index("child_entity"), order.index("root_entity"))
        self.assertEqual(
            config.relationship_by_table["child_entity"].join_key,
            "join_id",
        )

    def test_export_query_joins_transitive_children_to_the_root(self) -> None:
        config = self._load_graph_config()

        query = build_export_query(config, "leaf_entity", 2)

        self.assertIn(
            "JOIN mysql_db.child_entity AS t1 ON t1.join_id = t0.join_id", query
        )
        self.assertIn(
            "JOIN mysql_db.leaf_entity AS t2 ON t2.child_id = t1.child_id", query
        )
        self.assertTrue(query.endswith("WHERE t0.root_id IN (?, ?)"))

    def test_order_does_not_depend_on_relationship_declaration_order(self) -> None:
        unordered_config = """\
{
  "archive": {
    "root_table": "root_entity",
    "root_key": "root_id",
    "predicates": [],
    "output_dir": "archive",
    "relationships": [
      {"table": "leaf_entity", "parent": "child_entity", "join_key": "child_id"},
      {"table": "child_entity", "parent": "root_entity", "join_key": "join_id"}
    ]
  }
}
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "archive.json"
            path.write_text(unordered_config, encoding="utf-8")
            config = load_config(path)

        order = config.archive_order()

        self.assertLess(order.index("leaf_entity"), order.index("child_entity"))
        self.assertLess(order.index("child_entity"), order.index("root_entity"))

    def test_generated_query_selects_only_the_requested_aggregate(self) -> None:
        config = self._load_graph_config()
        connection = duckdb.connect()
        try:
            connection.execute("ATTACH ':memory:' AS mysql_db")
            connection.execute(
                "CREATE TABLE mysql_db.root_entity "
                "(root_id INTEGER, join_id INTEGER)"
            )
            connection.execute(
                "CREATE TABLE mysql_db.child_entity "
                "(child_id INTEGER, join_id INTEGER)"
            )
            connection.execute(
                "CREATE TABLE mysql_db.leaf_entity "
                "(leaf_id INTEGER, child_id INTEGER, value INTEGER)"
            )
            connection.execute(
                "INSERT INTO mysql_db.root_entity VALUES (1, 101), (2, 202)"
            )
            connection.execute(
                "INSERT INTO mysql_db.child_entity VALUES (11, 101), (22, 202)"
            )
            connection.execute(
                "INSERT INTO mysql_db.leaf_entity VALUES (101, 11, 3), (202, 22, 4)"
            )

            rows = connection.execute(
                build_export_query(config, "leaf_entity", 1), [1]
            ).fetchall()

            self.assertEqual(rows, [(101, 11, 3)])
        finally:
            connection.close()

    def test_purchase_order_graph_exports_selected_root_and_dependent_rows(self) -> None:
        config_json = """\
{
  "archive": {
    "root_table": "purchase_order",
    "root_key": "po_id",
    "predicates": [
      {"column": "status", "operator": "=", "value": "ARCHIVABLE"}
    ],
    "output_dir": "archive",
    "relationships": [
      {"table": "purchase_order_line", "parent": "purchase_order", "join_key": "po_id"},
      {"table": "invoice", "parent": "purchase_order", "join_key": "po_id"},
      {"table": "invoice_line", "parent": "invoice", "join_key": "invoice_id"},
      {"table": "shipment_notice", "parent": "purchase_order", "join_key": "po_id"},
      {"table": "shipment_line", "parent": "shipment_notice", "join_key": "asn_id"}
    ]
  }
}
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            config_path = Path(temp_dir) / "archive.json"
            config_path.write_text(config_json, encoding="utf-8")
            config = load_config(config_path)

        connection = duckdb.connect()
        try:
            connection.execute("ATTACH ':memory:' AS mysql_db")
            connection.execute(
                "CREATE TABLE mysql_db.purchase_order "
                "(po_id INTEGER, buyer_id INTEGER, supplier_id INTEGER, "
                "status VARCHAR, created_at DATE)"
            )
            connection.execute(
                "CREATE TABLE mysql_db.purchase_order_line "
                "(line_id INTEGER, po_id INTEGER, item_id INTEGER, "
                "qty INTEGER, price DOUBLE)"
            )
            connection.execute(
                "CREATE TABLE mysql_db.invoice "
                "(invoice_id INTEGER, po_id INTEGER, invoice_date DATE, "
                "status VARCHAR, amount DOUBLE)"
            )
            connection.execute(
                "CREATE TABLE mysql_db.invoice_line "
                "(invoice_line_id INTEGER, invoice_id INTEGER, line_id INTEGER, "
                "qty INTEGER, amount DOUBLE)"
            )
            connection.execute(
                "CREATE TABLE mysql_db.shipment_notice "
                "(asn_id INTEGER, po_id INTEGER, shipped_at DATE, carrier VARCHAR)"
            )
            connection.execute(
                "CREATE TABLE mysql_db.shipment_line "
                "(shipment_line_id INTEGER, asn_id INTEGER, line_id INTEGER, "
                "qty INTEGER)"
            )

            connection.execute(
                "INSERT INTO mysql_db.purchase_order VALUES "
                "(1, 11, 21, 'ARCHIVABLE', DATE '2026-01-01'), "
                "(2, 12, 22, 'KEEP', DATE '2026-01-02')"
            )
            connection.execute(
                "INSERT INTO mysql_db.purchase_order_line VALUES "
                "(101, 1, 1001, 2, 5.50), (201, 2, 2001, 3, 7.25)"
            )
            connection.execute(
                "INSERT INTO mysql_db.invoice VALUES "
                "(301, 1, DATE '2026-01-10', 'PAID', 11.00), "
                "(302, 2, DATE '2026-01-11', 'OPEN', 21.75)"
            )
            connection.execute(
                "INSERT INTO mysql_db.invoice_line VALUES "
                "(401, 301, 101, 2, 11.00), (402, 302, 201, 3, 21.75)"
            )
            connection.execute(
                "INSERT INTO mysql_db.shipment_notice VALUES "
                "(501, 1, DATE '2026-01-12', 'Carrier A'), "
                "(502, 2, DATE '2026-01-13', 'Carrier B')"
            )
            connection.execute(
                "INSERT INTO mysql_db.shipment_line VALUES "
                "(601, 501, 101, 2), (602, 502, 201, 3)"
            )

            root_query, parameters = build_root_query(config, date(2026, 12, 22))
            root_ids = [
                row[0]
                for row in connection.execute(root_query, parameters).fetchall()
            ]
            self.assertEqual(root_ids, [1])

            primary_keys = {
                "purchase_order": [1],
                "purchase_order_line": [101],
                "invoice": [301],
                "invoice_line": [401],
                "shipment_notice": [501],
                "shipment_line": [601],
            }
            for table, expected_keys in primary_keys.items():
                with self.subTest(table=table):
                    rows = connection.execute(
                        build_export_query(config, table, len(root_ids)),
                        root_ids,
                    ).fetchall()
                    self.assertCountEqual([row[0] for row in rows], expected_keys)

            order = config.archive_order()
            for relationship in config.relationships:
                self.assertLess(
                    order.index(relationship.table),
                    order.index(relationship.parent),
                )
        finally:
            connection.close()

    def test_predicates_parameterize_values_and_support_relative_dates(self) -> None:
        config = load_config(SAMPLE_CONFIG)

        query, parameters = build_root_query(config, date(2026, 12, 22))

        self.assertEqual(
            query,
            "SELECT DISTINCT t0.root_id FROM mysql_db.root_entity AS t0 "
            "WHERE t0.state = ? AND t0.created_at < ?",
        )
        self.assertEqual(parameters, ["ARCHIVABLE", date(2025, 12, 22)])

    def test_predicate_supports_in_and_null_operators(self) -> None:
        config_json = """\
{
  "archive": {
    "root_table": "root_entity",
    "root_key": "root_id",
    "predicates": [
      {"column": "state", "operator": "IN", "value": ["OLD", "CLOSED"]},
      {"column": "archived_at", "operator": "IS NULL"}
    ],
    "output_dir": "archive",
    "relationships": []
  }
}
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "archive.json"
            path.write_text(config_json, encoding="utf-8")
            config = load_config(path)

        query, parameters = build_root_query(config, date(2026, 12, 22))

        self.assertEqual(
            query,
            "SELECT DISTINCT t0.root_id FROM mysql_db.root_entity AS t0 "
            "WHERE t0.state IN (?, ?) AND t0.archived_at IS NULL",
        )
        self.assertEqual(parameters, ["OLD", "CLOSED"])

    def test_config_rejects_sql_fragments_in_identifiers(self) -> None:
        invalid_config = """\
{
  "archive": {
    "root_table": "root_entity",
    "root_key": "root_id",
    "predicates": [
      {
        "column": "root_id; DROP TABLE root_entity",
        "operator": "=",
        "value": 1
      }
    ],
    "output_dir": "archive",
    "relationships": []
  }
}
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "archive.json"
            path.write_text(invalid_config, encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "simple SQL identifier"):
                load_config(path)

    def test_config_rejects_non_object_json(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "archive.json"
            path.write_text("[]", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "JSON object"):
                load_config(path)

    def test_config_rejects_untrusted_predicate_operators(self) -> None:
        invalid_config = """\
{
  "archive": {
    "root_table": "root_entity",
    "root_key": "root_id",
    "predicates": [
      {"column": "state", "operator": "= 1 OR 1", "value": "READY"}
    ],
    "output_dir": "archive",
    "relationships": []
  }
}
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "archive.json"
            path.write_text(invalid_config, encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "operator is not supported"):
                load_config(path)

    @staticmethod
    def _load_graph_config():
        graph_config = """\
{
  "archive": {
    "root_table": "root_entity",
    "root_key": "root_id",
    "predicates": [],
    "output_dir": "archive",
    "relationships": [
      {"table": "child_entity", "parent": "root_entity", "join_key": "join_id"},
      {"table": "leaf_entity", "parent": "child_entity", "join_key": "child_id"}
    ]
  }
}
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "archive.json"
            path.write_text(graph_config, encoding="utf-8")
            return load_config(path)


if __name__ == "__main__":
    unittest.main()
