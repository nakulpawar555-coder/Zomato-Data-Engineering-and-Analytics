# Zomato | What counts as a delivered sale?

**Nakul Pawar · Food delivery analytics · independent learning project**

One order can contain several dishes. Counting the order total on each line inflates sales. This lab traces an order from a CSV to a Power BI card, then corrects a cancelled order and checks whether the change arrives exactly once.

![How an order reaches the report](docs/flow.png)

## Try it in five minutes

Extract the complete folder. In VS Code open the folder containing this README. Choose Terminal → New Terminal. With Python 3.11 installed, run each command separately.

```powershell
python practice.py
python airflow/test_offline.py
```

| Synthetic batch | Orders | Delivered | Delivered sales | AOV |
|---|---:|---:|---:|---:|
| Base | 3 | 2 | ₹700 | ₹350 |
| Correct 103 and insert 104 | 4 | 4 | ₹1,120 | ₹280 |
| Replay identical files | 4 | 4 | ₹1,120 | ₹280 |

The independent Python check tests the example arithmetic and file structure. Nine mocked loader tests cover preview, inserts and updates, rollback, replay, ordering and recovery. Neither command requires cloud accounts. Open **powerbi/Editable.pbip** for a separate six-page synthetic demo with 34 measures. Its data is independent of these CSVs.

## Explore the build

- [Rebuild the lab](docs/runbook.md) · Windows setup, IAM, Snowflake, dbt, Airflow and Desktop
- [Read the code](docs/decisions.md) · design choices, limitations and provenance
- [Practice data](sample) · seven small base tables and two change files
- [Cloud access](aws) and [SQL scripts](snowflake) · private read-only stage and one-time load
- [Staging](zomato/models/staging) and [marts](zomato/models/marts) · 18 SQL models plus 19 test definitions
- [DAG](airflow/dags/zomato_scheduled.py) · hourly file checks, keyed merges and validation
- [Power BI](powerbi/README.md) · model, measures and reconciliation

**Scope.** This is a reconstructed teaching edition. The historical project ran dbt and validation from Airflow. The scheduled run observed no eligible files. This edition still needs an isolated cloud trial and a Windows report check. The DAG ends at validated Snowflake tables. Refresh the Desktop Import report manually. All shared example records are synthetic. No affiliation with Zomato.

See [the release checklist](docs/release.md) for an evidence table to fill in during a cloud trial.
