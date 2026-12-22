# Rebuild in an isolated lab

Keep the offline exercise and cloud exercise separate. The cloud path requires AWS and Snowflake permissions and may cost money. Use a fresh training account with no ZOMATO objects. Names and grants are hard-coded. Never run these files against the original database. Stop on the first error.

## 1 · Storage and Snowflake

1. Create a private S3 bucket with public access blocked. Upload the seven folders **inside** sample/base directly below raw/. Confirm raw/restaurant/restaurant.csv and raw/orders/orders.csv. Use the console with your own authorized upload identity. No access keys belong here.
2. Use the [Snowflake S3 walkthrough](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration) for the IAM role. Attach the example read policy with the correct bucket. Create the role with restricted provisional trust per the walkthrough. Copy the role ARN. If using a customer-managed encryption key, separately review decrypt permissions.
3. In a Snowsight worksheet use a lab admin authorized to create objects and assign privileges. Edit a private copy of 01_lab.sql with bucket, role ARN and lab user. Run section by section through DESC INTEGRATION. Map STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID into the example trust policy. Apply to that role only. Keep real identifiers private.
4. Complete 01. LIST must show seven base CSVs. The stage name is retained for compatibility even though the lab uses a role. Run 02_tables.sql, 03_loader.sql and 04_base.sql in order as the authorized owner. Inspect all seven COPY results. Expect 1, 1, 2, 2, 3, 4, 1 rows respectively. Base files bypass the tracking table. Never rerun COPY with FORCE to troubleshoot.
5. Switch to DBT_ROLE. Confirm LIST @ZOMATO.RAW.ZOMATO_S3_KEY_STAGE/orders/ and SELECT COUNT(*) FROM ZOMATO.RAW.ORDERS return one object and three rows respectively. Inspect the stage root before changing settings.

## 2 · Local dbt

Install Python 3.11, Git and VS Code. From the repository root use PowerShell. The explicit path avoids activating a script. Leave any existing profile alone.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
New-Item -ItemType Directory -Path private -Force
Copy-Item .\profiles.example.yml .\private\profiles.yml -NoClobber
$env:DBT_ENV_SECRET_SF_ACCOUNT = Read-Host 'Snowflake account identifier'
$env:DBT_ENV_SECRET_SF_USER = Read-Host 'Lab login'
$env:DBT_ENV_SECRET_SF_PASSWORD = (Get-Credential -UserName $env:DBT_ENV_SECRET_SF_USER -Message 'Lab login').GetNetworkCredential().Password
$dbt = '.\.venv\Scripts\dbt.exe'
& $dbt debug --project-dir zomato --profiles-dir private
& $dbt parse --project-dir zomato --profiles-dir private
& $dbt run --project-dir zomato --profiles-dir private
& $dbt test --project-dir zomato --profiles-dir private
Remove-Item Env:DBT_ENV_SECRET_SF_PASSWORD
```

This mirrors the original password-based pattern. Use only where policy allows. If sign-in requires interactive MFA or key-pair authentication, arrange approved noninteractive credentials and adapt both the hook and generated profile first. Never disable MFA. Environment variables exist in the current process. Close the session afterwards. The pinned versions reflect the original terminal and require compatible distributions. Stop if unavailable. Never ignore TLS failures.

Run 05_verify.sql after a clean build. Expect 3 rows, 3 distinct orders, 2 delivered, 700 sales, no ledger entries and only order 103 in the final query. Save the comparison privately.

## 3 · Optional Airflow lab

Docker Desktop must be running in Linux container mode. Review airflow/setup.ps1 first. It creates local random secrets and a preview config. If script execution is blocked, use an approved signed script or run its reviewed statements from the airflow directory with the Set-Location line omitted. Keep local policy intact.

```powershell
Set-Location .\airflow
.\setup.ps1
docker compose build
docker compose up -d
docker compose ps
docker compose exec scheduler /opt/airflow/dbt_venv/bin/dbt --version
docker compose exec scheduler airflow dags list-import-errors
```

This adapted local Compose example uses port 8091 and persistent volumes. It is separate from the original single-container installation. Inspect docker compose logs airflow-init on setup failures. Sign in at http://localhost:8091 as admin with the locally generated ADMIN_PASSWORD in .env. Never share that file. Add a Snowflake connection named snowflake_default in Admin. Enter lab login and password privately, schema STAGING, and the account identifier in the Account field or Extra JSON {"account":"YOUR_ACCOUNT"}. Avoid duplicate fields. The code selects DBT_ROLE, ZOMATO_WH and ZOMATO. Confirm the provider is installed.

Check the graph for zomato_scheduled. Reparse after code changes. Unpause briefly for a preview and inspect load_s3_to_snowflake. Pause again. No eligible files should appear. A preview always skips downstream work. Review your local zomato_local.json, set confirmed_url to the exact bucket root ending /raw/ and mode to merge. Check that the scheduler sees your settings after saving. Recreate only the scheduler if a bind mount is stale.

## 4 · Prove the entire route

With the DAG paused, upload both folders inside sample/change into raw/ alongside the base files. Verify both delta files are present under orders/ and order_items/. Unpause the DAG. Wait for the next hourly run, or trigger once if no run is already in progress. Keep Docker and the machine awake. Do not run a second writer. Expect nine successful tasks. In 05_verify.sql look for 4, 4, 4, 1120, two ledger entries with 2 and 1 rows and non-null VALIDATED_AT, plus orders 103 and 104 delivered. Run again without uploading anything. Expect a skip, identical totals and no extra ledger entries. Compare the connected Power BI Import report after Home → Refresh.

On failure capture the first failed task and exact log line privately. A missing VALIDATED_AT after a commit means downstream work needs attention. Fix the problem and rerun without changing the loaded file. A malformed incoming row should be corrected before commit. Never edit ledger rows to force success.

## 5 · Stop charges

Pause the DAG, wait for active work to finish, then use docker compose stop from airflow/. Confirm the lab warehouse auto-suspends and inspect usage in Snowsight. Storage may still incur costs. Remove lab resources only after reviewing ownership, retention and backups. Keep your original working environment separate.
