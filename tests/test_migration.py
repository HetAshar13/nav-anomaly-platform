"""Exercise the actual schema against isolated legacy tables on PostgreSQL."""

from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from database.db_connection import get_engine


@pytest.mark.parametrize("second_key", [1, None], ids=["duplicate", "missing"])
def test_migration_refuses_ambiguous_decisions(second_key):
    schema = (Path(__file__).parents[1] / "database/schema.sql").read_text()
    with get_engine().connect() as conn:
        # Keep all table and index names local to this session.
        conn.execute(text("SET LOCAL search_path TO pg_temp"))
        conn.execute(text(schema.replace("CREATE TABLE", "CREATE TEMP TABLE")))
        conn.execute(text("DROP INDEX uq_anomaly_nav"))
        conn.execute(text("ALTER TABLE fact_anomalies ALTER COLUMN nav_id DROP NOT NULL"))
        conn.execute(text("INSERT INTO fact_nav_pricing(price_date, nav_value) VALUES (current_date, 100)"))
        conn.execute(
            text("INSERT INTO fact_anomalies(nav_id, price_date, llm_rationale) "
                 "VALUES (1, current_date, 'first'), (:key, current_date, 'second')"),
            {"key": second_key},
        )
        with pytest.raises(DBAPIError, match="duplicate or null NAV keys"), conn.begin_nested():
            conn.execute(text(schema))
        assert conn.scalars(text("SELECT llm_rationale FROM fact_anomalies ORDER BY anomaly_id")).all() == [
            "first", "second"
        ]
