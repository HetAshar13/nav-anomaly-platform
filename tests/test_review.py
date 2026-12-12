"""Thresholds are strict. A high statistical score alone cannot trigger a review note."""
import pandas as pd
from ml_models.anomaly_detection import score_rows
from llm.generate_rationale import FILTER_QUERY
import sqlite3


def test_threshold_and_ranking():
    data = pd.DataFrame(dict(daily_return=[.005, -.006, 0, .04], z_score=[0, 0, 4, 6],
                             isolation_score=[0, 0, 1, 1], lof_score=[0, 0, 1, 1],
                             iso_flag=False, lof_flag=False))
    score_rows(data, .005)
    assert data.is_cssf_breach.tolist() == [False, True, False, True]
    assert data.is_statistical_flag.tolist() == [False, False, True, True]
    assert data.risk_score.tolist() == [5, 6, 75, 100]


def test_note_queue_boundary():
    with sqlite3.connect(":memory:") as con:
        con.execute("CREATE TABLE dim_fund(fund_id, fund_name, fund_type)")
        con.execute("INSERT INTO dim_fund VALUES (1,'Demo','Mixed')")
        con.execute("""CREATE TABLE fact_anomalies(anomaly_id, fund_id, nav_id, price_date,
          nav_value, daily_return, z_score, isolation_score, lof_score, risk_score,
          is_cssf_breach, cssf_threshold, breach_magnitude, market_regime, llm_rationale)""")
        con.executemany("INSERT INTO fact_anomalies(anomaly_id,fund_id,risk_score,is_cssf_breach,llm_rationale) "
                        "VALUES (?,1,?,?,?)", [(1,60,1,None),(2,59.99,1,None),(3,80,0,None),(4,95,1,"reviewed")])
        assert [row[0] for row in con.execute(FILTER_QUERY)] == [1]
