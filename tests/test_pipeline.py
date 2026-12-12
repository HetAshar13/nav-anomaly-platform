import pytest
from sqlalchemy import text
from database.db_connection import get_engine

@pytest.fixture
def engine():
    return get_engine()

def count(engine, query):
    with engine.connect() as conn:
        return conn.execute(text(query)).scalar()

def test_funds_loaded(engine):
    assert count(engine, "SELECT COUNT(*) FROM dim_fund") == 10

def test_nav_rows_sufficient(engine):
    assert count(engine, "SELECT COUNT(*) FROM fact_nav_pricing") >= 7000

def test_no_negative_nav(engine):
    assert count(engine,
        "SELECT COUNT(*) FROM fact_nav_pricing WHERE nav_value < 0") == 0

def test_anomalies_detected(engine):
    assert count(engine, "SELECT COUNT(*) FROM fact_anomalies") > 0

def test_cssf_breaches_exist(engine):
    assert count(engine,
        "SELECT COUNT(*) FROM fact_anomalies WHERE is_cssf_breach = TRUE") > 0

def test_rationales_generated(engine):
    assert count(engine,
        "SELECT COUNT(*) FROM fact_anomalies WHERE llm_rationale IS NOT NULL") > 0


def test_second_build_stops_before_generation():
    from pipeline.run_pipeline import require_empty_demo
    with pytest.raises(RuntimeError, match="already populated"):
        require_empty_demo()


def test_detector_retry_preserves_decisions(engine, monkeypatch):
    from ml_models import anomaly_detection
    # Roll back the sentinel note and all detector writes, including its commit.
    from sqlalchemy.orm import Session
    with engine.connect() as conn, conn.begin() as outer:
        key = conn.scalar(text("SELECT min(nav_id) FROM fact_anomalies"))
        conn.execute(text("UPDATE fact_anomalies SET reviewed=true, llm_rationale='verified' WHERE nav_id=:k"), {"k": key})
        query = text("SELECT nav_id, anomaly_id, reviewed, llm_rationale FROM fact_anomalies ORDER BY nav_id")
        before = conn.execute(query).all()
        assert len(before) == len({row.nav_id for row in before})

        class Isolated:
            def connect(self):
                return Session(bind=conn, join_transaction_mode="create_savepoint")

        # Pandas needs a SQLAlchemy connection for the input frame.
        original = anomaly_detection.pd.read_sql
        monkeypatch.setattr(anomaly_detection.pd, "read_sql", lambda sql, _: original(sql, conn))
        monkeypatch.setattr(anomaly_detection, "get_engine", lambda: Isolated())
        anomaly_detection.run_anomaly_detection()
        assert conn.execute(query).all() == before
        outer.rollback()
