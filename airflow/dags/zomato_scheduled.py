"""Scheduled incremental Zomato batch for a single Airflow container."""
import pendulum

from airflow.sdk import DAG, task

CONNECTION = "snowflake_default"
DBT = "/opt/airflow/dbt_venv/bin/dbt"
PROJECT = "/opt/airflow/dbt/zomato"
SETTINGS = dict(database="ZOMATO", warehouse="ZOMATO_WH", role="DBT_ROLE")


def snowflake():
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    return SnowflakeHook(snowflake_conn_id=CONNECTION, **SETTINGS)


def execute_dbt(command):
    import json
    import os
    import shutil
    import subprocess
    from pathlib import Path
    from tempfile import TemporaryDirectory

    conn = snowflake().get_connection(CONNECTION)
    extra = conn.extra_dejson
    account = extra.get("account") or extra.get("extra__snowflake__account")
    if not (account and conn.login and conn.password):
        raise ValueError("Check account, login and password in snowflake_default")

    env = os.environ.copy()
    env.update(
        DBT_ENV_SECRET_SF_ACCOUNT=account,
        DBT_ENV_SECRET_SF_USER=conn.login,
        DBT_ENV_SECRET_SF_PASSWORD=conn.password,
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
    )
    output = dict(
        type="snowflake", schema="STAGING", threads=4,
        account="{{ env_var('DBT_ENV_SECRET_SF_ACCOUNT') }}",
        user="{{ env_var('DBT_ENV_SECRET_SF_USER') }}",
        password="{{ env_var('DBT_ENV_SECRET_SF_PASSWORD') }}",
        **SETTINGS,
    )
    # Use a private writable copy for each task. Leave imported artifacts behind.
    with TemporaryDirectory(prefix="zomato_") as tmp:
        root = Path(tmp)
        project = root / "project"
        shutil.copytree(
            PROJECT, project,
            ignore=shutil.ignore_patterns("logs", "target", ".git", ".env", "profiles.yml", "Airflow"),
        )
        (root / "profiles.yml").write_text(json.dumps({
            "zomato": {"target": "dev", "outputs": {"dev": output}}
        }), encoding="utf-8")
        env.update(DBT_TARGET_PATH=str(root / "target"), DBT_LOG_PATH=str(root / "logs"))
        subprocess.run(
            [DBT, command, "--project-dir", str(project), "--profiles-dir", tmp],
            cwd=project, env=env, check=True,
        )
        artifact = "manifest.json" if command == "parse" else "run_results.json"
        data = json.loads((root / "target" / artifact).read_text(encoding="utf-8"))
        if command == "parse":
            return data["sources"]
        results = data["results"]
        expected = "success" if command == "run" else "pass"
        if not results or any(r["status"] != expected for r in results):
            raise ValueError(f"dbt {command} returned empty or incomplete results")
        print(f"dbt {command} completed successfully for {len(results)} resources")


CONFIG = "/opt/airflow/zomato_local.json"
LEDGER = "ZOMATO.RAW.ZOMATO_V3_FILES"


def qualified(name):
    import re
    if not re.fullmatch(r"ZOMATO\.[A-Z_][A-Z0-9_]*\.[A-Z_][A-Z0-9_]*", name):
        raise ValueError("Use a simple ZOMATO.SCHEMA.OBJECT identifier")
    return name


def raw_tables():
    tables = set()
    for src in execute_dbt("parse").values():
        parts = [src["database"], src["schema"], src["identifier"]]
        name = qualified(".".join(parts).upper())
        if not name.startswith("ZOMATO.RAW.") or name == LEDGER:
            raise ValueError(f"Review source mapping {name}")
        tables.add(name)
    if len(tables) != 7:
        raise ValueError(f"Expected seven different RAW tables, found {len(tables)}")
    return sorted(tables)


MAPPING = {
    "RESTAURANTS": ("restaurant", "ID"),
    "USERS": ("users", "USER_ID"),
    "FOOD": ("food", "F_ID"),
    "MENU": ("menu", "MENU_ID"),
    "ORDERS": ("orders", "ORDER_ID"),
    "ORDER_ITEMS": ("order_items", "ORDER_ITEM_ID"),
    "REVIEWS": ("reviews", "REVIEW_ID"),
}


def location(table):
    return MAPPING[table.split(".")[-1]][0] + "/"


def list_new(cur, stage, table):
    import re
    folder = location(table)
    cur.execute(f"LIST @{stage}/{folder}delta_")
    files = []
    for row in cur:
        key = row[0]
        if key.endswith("/") and row[1] == 0:
            continue
        leaf = key.rsplit("/", 1)[-1]
        if not key.endswith("/" + folder + leaf) or not re.fullmatch(
            r"delta_[0-9]{14}[.]csv", leaf
        ):
            raise ValueError(f"Unexpected key under {folder}. Use flat CSV files only")
        from datetime import datetime
        datetime.strptime(leaf, "delta_%Y%m%d%H%M%S.csv")
        files.append((folder + leaf, str(row[2]), int(row[1])))
    return sorted(files)


def column(name):
    import re
    if not re.fullmatch(r"[A-Z_][A-Z0-9_]*", name):
        raise ValueError("Expected simple uppercase column names")
    return '"' + name + '"'


def merge(cur, table, temp):
    key = column(MAPPING[table.split(".")[-1]][1])
    for name in (temp, table):
        cur.execute(f"""SELECT 1 FROM {name} GROUP BY {key}
                        HAVING COUNT(*)>1 OR {key} IS NULL OR TRIM(TO_VARCHAR({key})) = '' LIMIT 1""")
        if cur.fetchone():
            raise ValueError(f"Missing or duplicate {key} in {name}")
    cur.execute(f"""MERGE INTO {table} t USING {temp} s ON t.{key}=s.{key}
        WHEN MATCHED THEN UPDATE ALL BY NAME
        WHEN NOT MATCHED THEN INSERT ALL BY NAME""")
    print(table, "merge result", cur.fetchone())


def load(cur, cfg, tables):
    stage = qualified(cfg["stage"])
    fmt = qualified(cfg["format"])
    if stage not in ("ZOMATO.RAW.ZOMATO_S3_KEY_STAGE", "ZOMATO.RAW.ZOMATO_RAW_STAGE") or fmt != "ZOMATO.RAW.CSV_FMT":
        raise ValueError("Review stage or format name")
    cur.execute(f"DESC STAGE {stage}")
    urls = [str(r[3]) for r in cur if str(r[1]).upper() == "URL"]
    if not any("s3://" in u.lower() for u in urls):
        raise ValueError("Expected an S3 external stage")
    print("Verify the stage URL before enabling loads", urls)
    if cfg["mode"] == "merge" and not any(cfg["confirmed_url"].rstrip("/") == u.strip('[]" ').rstrip("/") for u in urls):
        raise ValueError("Stage URL does not match confirmed_url")
    cur.execute(f"DESC FILE FORMAT {fmt}")
    props = {str(r[0]).upper(): str(r[2]).upper() for r in cur}
    if props.get("TYPE") != "CSV" or props.get("SKIP_HEADER") != "1":
        raise ValueError("Expected CSV format")
    preview = cfg["mode"] == "preview"
    if not preview and cfg["mode"] != "merge":
        raise ValueError("Unknown load mode")
    if not preview:
        cur.execute(f"SELECT 1 FROM {LEDGER} WHERE STAGE_NAME=%s AND VALIDATED_AT IS NULL LIMIT 1", (stage,))
        pending = bool(cur.fetchone())
        cur.execute(f"SELECT FILE_KEY, ETAG, BYTES_LOADED, TARGET_NAME FROM {LEDGER} WHERE STAGE_NAME=%s", (stage,))
        seen = {r[0]: tuple(r[1:]) for r in cur}
    else:
        seen = {}
    jobs = []
    for table in tables:
        files = list_new(cur, stage, table)
        print(f"{table} sees {len(files)} files in {location(table)}")
        for key, etag, size in files:
            if key in seen:
                if seen[key] != (etag, size, table):
                    raise ValueError(f"File changed after loading {key}. Never overwrite an upload")
                continue
            jobs.append((table, key, etag, size))
    if preview or not jobs:
        return -1 if not preview and pending else 0
    import uuid
    temps = {}
    for table, key, _, _ in jobs:
        last = max((k for k, value in seen.items() if value[2] == table), default="")
        if key <= last:
            raise ValueError(f"Late batch for {table}. Review ordering")
        temps[key] = "ZOMATO.RAW.TMP_" + uuid.uuid4().hex.upper()
        cur.execute(f"CREATE TEMPORARY TABLE {temps[key]} LIKE {table}")
    cur.execute("BEGIN TRANSACTION")
    try:
        for table, key, etag, size in jobs:
            cur.execute(f"""COPY INTO {temps[key]} FROM @{stage}
                FILES = ('{key}') FILE_FORMAT = (TYPE = CSV COMPRESSION = AUTO FIELD_DELIMITER = ','
                FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1 EMPTY_FIELD_AS_NULL = TRUE
                NULL_IF = ('', '\\\\N', 'NULL') TRIM_SPACE = FALSE ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE)
                ON_ERROR = 'ABORT_STATEMENT' FORCE = FALSE PURGE = FALSE""")
            rows = cur.fetchall()
            if len(rows) != 1 or len(rows[0]) < 6 or str(rows[0][1]).upper() != "LOADED":
                raise ValueError(f"COPY did not confirm load of {key}")
            parsed, loaded, errors = rows[0][2], rows[0][3], rows[0][5]
            if errors or loaded != parsed or not loaded:
                raise ValueError(f"Review COPY counts for {key}")
            cur.execute(f"""INSERT INTO {LEDGER}
                (STAGE_NAME, FILE_KEY, ETAG, BYTES_LOADED, TARGET_NAME, ROWS_LOADED)
                VALUES (%s,%s,%s,%s,%s,%s)""", (stage, key, etag, size, table, loaded))
            print(f"Staged {loaded} rows from {key}")
        for table, key, _, _ in jobs:
            merge(cur, table, temps[key])
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise
    return len(jobs)


def ingest():
    import json
    from pathlib import Path
    from contextlib import closing
    from airflow.exceptions import AirflowSkipException
    cfg = json.loads(Path(CONFIG).read_text(encoding="utf-8-sig")) if Path(CONFIG).is_file() else {
        "mode": "preview", "stage": "ZOMATO.RAW.ZOMATO_S3_KEY_STAGE", "format": "ZOMATO.RAW.CSV_FMT"
    }
    tables = raw_tables()
    if set(tables) != {"ZOMATO.RAW." + name for name in MAPPING}:
        raise ValueError("dbt sources differ from the seven configured RAW tables")
    with closing(snowflake().get_conn()) as con, closing(con.cursor()) as cur:
        count = load(cur, cfg, tables)
    if not count:
        raise AirflowSkipException("Preview completed or no new files. No downstream work.")
    print(f"Committed {count} files" if count > 0 else "Resuming previously committed batch")
    return cfg["stage"]


with DAG(
    dag_id="zomato_scheduled",
    is_paused_upon_creation=True,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["zomato", "snowflake", "dbt", "powerbi"],
) as dag:

    @task
    def check_snowflake_connection():
        print(snowflake().get_first("SELECT CURRENT_DATABASE(), CURRENT_WAREHOUSE(), CURRENT_ROLE()"))

    @task
    def load_s3_to_snowflake():
        return ingest()

    @task
    def mark_marts_validated():
        from airflow.sdk import get_current_context
        stage = get_current_context()["ti"].xcom_pull(task_ids="load_s3_to_snowflake")
        if not stage:
            raise RuntimeError("Missing stage marker")
        snowflake().run(f"UPDATE {LEDGER} SET VALIDATED_AT=CURRENT_TIMESTAMP() WHERE STAGE_NAME=%s AND VALIDATED_AT IS NULL",
                        parameters=(stage,))

    @task
    def check_existing_sources():
        import re

        sources = execute_dbt("parse")
        if not sources:
            raise ValueError("No dbt sources found")
        hook = snowflake()
        for source in sources.values():
            name = source["relation_name"]
            part = r'(?:"[A-Za-z0-9_$ -]+"|[A-Za-z_][A-Za-z0-9_$]*)'
            if not name or not re.fullmatch(rf'{part}\.{part}\.{part}', name):
                raise ValueError(f"Review dbt source identifier for {source['name']}")
            if not hook.get_first(f"SELECT 1 FROM {name} LIMIT 1"):
                raise ValueError(f"Empty source {name}")
            print(f"Source ready {name}")

    @task
    def dbt_run():
        execute_dbt("run")

    @task
    def dbt_test():
        execute_dbt("test")

    @task
    def check_reporting_tables():
        if not snowflake().get_first("SELECT 1 FROM ZOMATO.MARTS.FCT_ORDERS LIMIT 1"):
            raise ValueError("FCT_ORDERS is empty")

    @task
    def validate_orders():
        rows, distinct_ids = snowflake().get_first(
            "SELECT COUNT(*), COUNT(DISTINCT ORDER_ID) FROM ZOMATO.MARTS.FCT_ORDERS"
        )
        if not rows or rows != distinct_ids:
            raise ValueError("Check missing or duplicate order IDs")
        print(f"Validated {rows:,} orders")

    @task
    def validate_powerbi_kpis():
        total, delivered, sales = snowflake().get_first("""
            SELECT COUNT(DISTINCT ORDER_ID),
                   SUM(IFF(IS_DELIVERED, 1, 0)),
                   SUM(IFF(IS_DELIVERED, SALES_AMOUNT, 0))
            FROM ZOMATO.MARTS.FCT_ORDERS
        """)
        if not total or delivered is None or not 0 <= delivered <= total or sales is None:
            raise ValueError("Invalid order KPI totals")
        print(f"Total orders {total:,} | Delivered orders {delivered:,} | Delivered sales {sales:,.2f}")

    (
        check_snowflake_connection()
        >> load_s3_to_snowflake()
        >> check_existing_sources()
        >> dbt_run()
        >> dbt_test()
        >> check_reporting_tables()
        >> validate_orders()
        >> validate_powerbi_kpis()
        >> mark_marts_validated()
    )
