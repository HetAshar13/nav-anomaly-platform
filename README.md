# Fund NAV Anomaly Detection

Which daily fund prices need a second look? This project simulates daily net asset values (NAVs) for ten funds, records unusual movements and statistical alerts in PostgreSQL, and ranks observations for analyst review.

![Simulated NAV screening. Of 1,840 moves above threshold, 95 reached the priority queue.](reports/review.png)

## Why this fund reached the queue

Think of this as the first row an analyst opens. The simulated LUX Mixed Conservative Fund rose 2.58% on 19 August 2024. The next step is to compare the move with the benchmark and check the pricing inputs.

| Observation | Value |
| --- | ---: |
| Daily return | +2.58% |
| Configured daily-return threshold | 0.50% |
| Priority score | 81.36 / 100 |
| Priority queue | Yes |

## One run

| Stage | Observations |
| --- | ---: |
| Simulated daily fund prices across 10 funds | 7,830 |
| Eligible after the rolling-history requirement | 7,640 |
| Flagged by at least one method | 2,029 |
| Crossed a configured daily-return threshold | 1,840 |
| Threshold alerts meeting the priority rule | 95 |

The detector measures daily price changes. A large change can reflect a genuine market move or a bad input. CSSF Circular 24/856 §4.2 addresses the size of a NAV calculation error relative to NAV. These simulated alerts support triage and analyst review. [CSSF Circular 24/856](https://www.cssf.lu/wp-content/uploads/CSSF24_856eng.pdf)

## How the pipeline works

```mermaid
flowchart TD
    A["Simulated fund prices in PostgreSQL"] --> B["Returns and rolling features"]
    B --> C["Statistical signals: z-score, Isolation Forest and LOF"]
    B --> D["Configured thresholds on absolute daily return"]
    C --> E["Flag if either check triggers and rank flagged observations"]
    D --> E
    E --> F["Priority queue: threshold alert and score of at least 60"]
    F --> G["Optional model-generated review notes"]
```

- PostgreSQL stores the fund reference data in `dim_fund` and one observation per fund and date in `fact_nav_pricing`. The simulation includes stale prices and large price shifts.
- The detector scores the available history of each fund. It combines a return z-score with Isolation Forest and Local Outlier Factor, which use daily return, rolling volatility, tracking error and drawdown. The 0–100 score ranks cases for review.
- The simulated funds use absolute daily-return thresholds of 0.20% for money
  market funds, 0.50% for bond and mixed funds, and 1.00% for equity funds.
  The thresholds determine which price moves to review.
  [Fund configuration](data_generation/generate_funds.py)
- `fact_anomalies` keeps each alert and its scores. The optional Groq step adds suggested checks for priority cases. A missing or invalid response leaves the note pending.

[Database schema](database/schema.sql) · [Feature calculations](feature_engineering/compute_features.py) · [Detector](ml_models/anomaly_detection.py) · [Review notes](llm/generate_rationale.py)

## Decisions and limits

A stale price can produce a zero return. A statistical signal can still flag it, but a queue requiring a move above the daily threshold will miss it. The detector fits and scores each fund's available history. The resulting score ranks simulated observations for review. It does not estimate an error probability or measure performance on future data.

## Run detection locally

Use Python 3.12 and an empty UTF-8 PostgreSQL database dedicated to this demo. From the repository root, create and activate a virtual environment, install the pinned packages, then copy `.env.example` to `.env` and fill in the local database settings. Keep your local credentials in `.env`.

```bash
python -m venv nav_env
# macOS/Linux: source nav_env/bin/activate
# PowerShell: .\nav_env\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pipeline.run_pipeline --detect-only
python -m pytest -q -k "not rationales"
```

Supply `GROQ_API_KEY` and omit `--detect-only` to request optional rationale generation. Treat generated explanations as suggestions for review.

The [original Power BI workbook](dashboard/nav_dashboard.pbix) and [presentation](NAV-Anomaly-Intelligence-Platform.pdf) use “breach” for simulated daily-return alerts. The case and counts above use the current definitions. In the PostgreSQL schema, legacy fields such as `is_cssf_breach` and `cssf_threshold` still carry the daily-return flag and threshold.

## Repeat a detection run safely

The full command generates synthetic source data and requires an empty demo database. The `--detect-only` switch skips external review notes. To retry detection on an unchanged, prepared dataset use `python -m ml_models.anomaly_detection`. Each pricing observation can have one alert. A duplicate insert keeps the existing scores, review state and note. Use a new demo database for a changed simulation or scoring method.

For an existing demo, back it up and inspect ambiguous alert keys first.

```sql
SELECT nav_id, count(*) AS records, array_agg(anomaly_id ORDER BY anomaly_id) AS alerts
FROM fact_anomalies
GROUP BY nav_id
HAVING nav_id IS NULL OR count(*) > 1;
```

If any rows appear, reconcile the source identities and analyst decisions before migrating. The [schema guard](database/schema.sql) refuses ambiguous keys without deleting records. From the repository root, run `python -m database.run_schema` on a clean copy to enforce a non-null, unique NAV reference. Run the tests on that copy before using the migrated data. The integration test retries the detector inside a transaction and rolls back its test note.

For database-free checks use `python -m pytest -q tests/test_review.py`.
