import unittest
from pathlib import Path

class FixtureTest(unittest.TestCase):
    def test_local_sql_uses_dbt_references(self):
        root=Path(__file__).resolve().parents[2]
        text=(root/"dbt/models/marts/observation_totals.sql").read_text()
        self.assertIn("ref(", text)
        self.assertNotIn("postgresql://", text)
