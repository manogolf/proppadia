"""Static contract for the prepared nhl.site_market_lines migration (P2.69)."""
from __future__ import annotations

import re
import unittest
from pathlib import Path

MIGRATIONS = Path(__file__).resolve().parents[1] / "sql/migrations"


def _sql(name: str) -> str:
    return re.sub(r"--[^\n]*", "", (MIGRATIONS / name).read_text())


class SiteMarketLinesMigration(unittest.TestCase):
    def setUp(self) -> None:
        self.sql = _sql("20261130_site_market_lines.sql")
        self.verify = _sql("20261130_site_market_lines_verify.sql")
        self.rollback = _sql("20261130_site_market_lines_rollback.sql")

    def test_one_transaction_and_only_the_new_table_changes(self) -> None:
        self.assertEqual((self.sql.count("BEGIN;"), self.sql.count("COMMIT;")), (1, 1))
        for verb in ("CREATE TABLE", "ALTER TABLE", "REVOKE ALL ON", "GRANT SELECT ON",
                     "GRANT SELECT, INSERT, UPDATE, DELETE ON"):
            targets = re.findall(re.escape(verb) + r"\s+(\S+)", self.sql)
            self.assertEqual(set(targets), {"nhl.site_market_lines"}, verb)
        self.assertNotRegex(self.sql, r"CREATE ROLE|ALTER ROLE|SECURITY DEFINER|DROP |CASCADE")

    def test_grants(self) -> None:
        grants = re.findall(r"GRANT (.+?) ON nhl\.site_market_lines TO (.+?);", self.sql)
        self.assertEqual(grants, [("SELECT, INSERT, UPDATE, DELETE", "proppadia_nhl_ops_writer"),
                                  ("SELECT", "proppadia_api, proppadia_research_ro")])

    def test_writes_need_a_game_that_has_not_started(self) -> None:
        policies = re.findall(r"CREATE POLICY (\w+) ON nhl\.site_market_lines\s+FOR (\w+) TO (\w+)(.*?);",
                              self.sql, re.S)
        self.assertEqual(len(policies), 6)
        for name, command, role, body in policies:
            if command == "SELECT":
                continue
            self.assertEqual(role, "proppadia_nhl_ops_writer", name)
            clauses = 2 if command == "UPDATE" else 1
            self.assertEqual(body.count("g.start_time_utc > pg_catalog.statement_timestamp()"), clauses, name)

    def test_verify_only_reads_and_rollback_keeps_rows(self) -> None:
        self.assertNotRegex(re.sub(r"'[^']*'", "", self.verify), r"\b(INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|GRANT)\b")
        self.assertLess(self.rollback.index("not dropped"), self.rollback.index("DROP TABLE"))
        self.assertNotIn("CASCADE", self.rollback)

    def test_verify_column_count_matches(self) -> None:
        body = self.sql.split("CREATE TABLE nhl.site_market_lines (", 1)[1].split("CONSTRAINT", 1)[0]
        self.assertEqual(len([line for line in body.splitlines() if line.strip()]), 18)


if __name__ == "__main__":
    unittest.main()
