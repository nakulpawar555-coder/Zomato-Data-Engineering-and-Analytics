# Zomato | Food Delivery Performance Analytics

**Nakul Pawar** · Data engineering and business intelligence · Independent portfolio project

Across **10 million orders** and **30 reporting months**, delivered sales reached **₹4,418.17 million**. Sales grew **39.01%** in the latest 12 months compared with the preceding 12. At the same time, about **850,000 orders** across the full period did not reach delivery. Where should an operations team look first?

I built a pipeline from seven CSV files to a six-page Power BI report to study sales, repeat purchases, basket composition and delivery performance. The key design decision was to keep orders and individual dishes at different levels of detail so a multi-item order contributes its sales only once.

[Business findings](#business-findings) · [Pipeline walkthrough](#pipeline-walkthrough) · [Run the sample](#run-the-sample) · [Cloud setup](docs/runbook.md) · [Power BI model](powerbi/README.md)

![Power BI home page with the reporting period, delivery success, five analysis pages and metric definitions](docs/screenshots/powerbi/10-home.png)

## Business findings

The executive summary below has all cities and years selected. The sales comparison uses two consecutive 12-month windows. The other headline figures cover the full report unless indicated.

| Business question | What the report shows | What I would investigate next |
|---|---|---|
| How much did sales grow? | Delivered sales rose from ₹1,611.12M to ₹2,239.55M across the two windows, a gain of **₹628.43M**. | Split the gain by city, then compare delivered order volume and average order value to see which contributed more. |
| How reliable was delivery? | **91.50%** of orders were delivered. The remaining **849.88K** include all other statuses. | Break those orders down by status, city and restaurant. Compare both rates and counts before prioritising interventions. |
| How often did customers return? | **99.89%** of active customers placed at least two delivered orders during the selected period. | Compare customers acquired in the same month over a fixed 30- or 90-day window. A second order over 30 months says little about recent retention. |
| Where could service improve? | Average delivery time was **31.07 minutes** and average review rating was **3.75/5**. | Compare ratings across delivery-time bands within each city and check review counts before drawing conclusions. |

![Executive summary showing sales growth, repeat customers, undelivered orders, review ratings and operating priorities](docs/screenshots/powerbi/15-summary.png)

**Reading the figures.** ₹M means millions of rupees. Sales include delivered orders only. The dashboard shows the original project dataset. The public repository provides small synthetic CSVs and a separate editable Power BI demo, each with its own totals. The findings describe this dataset and make no claim about Zomato’s actual business.

## Pipeline walkthrough

**Amazon S3 → Snowflake RAW → dbt STAGING → dbt MARTS → Power BI Desktop**

Apache Airflow coordinates file checks, loading, transformations and validation. The connected Desktop report imports the validated tables when the analyst selects **Home → Refresh**.

### 1. Organise the source files in Amazon S3

I started with seven CSVs and uploaded each one under its own folder inside `raw/`. This keeps order headers separate from item lines and lets the loader look for new files by subject.

| S3 folder | Snowflake RAW table | Rows in the original load |
|---|---|---:|
| `orders/` | ORDERS | 10,000,000 |
| `order_items/` | ORDER_ITEMS | 22,998,179 |
| `restaurant/` | RESTAURANTS | 148,541 |
| `users/` | USERS | 100,000 |
| `food/` | FOOD | 371,561 |
| `menu/` | MENU | 1,179,936 |
| `reviews/` | REVIEWS | 300,000 |

![The seven S3 folders under raw](docs/screenshots/aws/01-s3-folders.png)

<details>
<summary>View the original 1.2 GB orders file in S3</summary>

![S3 listing for orders (1).csv, the original base file](docs/screenshots/aws/02-orders.png)

The [public sample](sample/base) uses the shorter name `orders.csv`. Its filename matches the lab load script. Keep the original files and the lab files in separate locations.

</details>

### 2. Load and verify the Snowflake tables

I used a Snowflake external stage to locate the S3 files and a named file format to describe how to read the CSVs. The lab uses [AWS role policies](aws) and a [storage integration](snowflake/01_lab.sql). After defining the [RAW tables](snowflake/02_tables.sql), I used `COPY INTO` for the initial load.

This excerpt from the [base load script](snowflake/04_base.sql) restricts the load to one named file. An invalid row stops the statement.

```sql
COPY INTO ZOMATO.RAW.ORDERS
FROM @ZOMATO.RAW.ZOMATO_S3_KEY_STAGE/orders/ FILES=('orders.csv')
FILE_FORMAT=(FORMAT_NAME='ZOMATO.RAW.CSV_FMT') ON_ERROR='ABORT_STATEMENT';
```

I checked row counts across all seven tables before transforming them. The difference between 10 million orders and almost 23 million item rows explains why the report needs two separate fact tables.

![Snowflake worksheet and seven RAW table counts from the original load](docs/screenshots/snowflake/04-counts.png)

<details>
<summary>View the ZOMATO database schemas in Snowflake</summary>

![Snowflake database explorer with RAW, STAGING and MARTS among the schemas](docs/screenshots/snowflake/03-schemas.png)

The reporting path uses RAW for source records, STAGING for standardised fields and MARTS for facts, dimensions and business summaries.

</details>

### 3. Transform orders and build the reporting model with dbt

I wrote SQL models in VS Code and used dbt to resolve their dependencies in Snowflake. The public project contains **7 staging models and 11 marts models**.

1. [stg_orders.sql](zomato/models/staging/stg_orders.sql) renames user and restaurant keys, extracts the city and converts the delivery status into a Boolean flag.
2. [fct_orders.sql](zomato/models/marts/fct_orders.sql) selects reporting fields from that staging model using `ref('stg_orders')`. Each row represents one order.
3. [fact_order_items.sql](zomato/models/marts/fact_order_items.sql) keeps individual lines for food and quantity analysis. Customer, date, restaurant and food dimensions provide the filters.
4. [mart_daily_city_revenue.sql](zomato/models/marts/mart_daily_city_revenue.sql) groups orders by date and city. Separate marts cover [delivery times](zomato/models/marts/mart_delivery_sla.sql) and [restaurant performance](zomato/models/marts/mart_restaurant_performance.sql).

![VS Code showing the staging and marts folders and the dbt reference from fct_orders to stg_orders](docs/screenshots/dbt/05-orders.png)

**Why the distinction matters.** In the sample, order 101 contains two dishes priced at ₹280 and ₹140. The order total is ₹420. Joining the order to both lines and summing its full value twice would report ₹840. I calculate order sales from the order table and dish sales from the item lines.

### 4. Check the data before reporting

The [YAML checks](zomato/models/marts/checks.yml) define 16 tests for missing or duplicate keys. Three [SQL tests](zomato/tests) look for order items without a matching order and orders without a matching customer or date. For example, a duplicated order ID could inflate sales even if the distinct order count looked correct.

<details>
<summary>View the dbt key checks in VS Code</summary>

![dbt checks.yml with not_null and unique tests for dimension and fact keys](docs/screenshots/dbt/06-tests.png)

</details>

### 5. Schedule incremental files with Apache Airflow

The [Python DAG](airflow/dags/zomato_scheduled.py) runs on an hourly schedule. I used nine tasks to separate connection, ingestion, transformation and reporting checks.

| Phase | What happens |
|---|---|
| Connect and load | Check Snowflake access and look for eligible files named `delta_YYYYMMDDHHMMSS.csv` in each source folder. |
| Apply changes | In merge mode, update matching keys, insert new ones and record processed files in `ZOMATO.RAW.ZOMATO_V3_FILES`. |
| Rebuild and test | Check source tables, run dbt models and execute dbt tests. The file intake is incremental. The lab rebuilds the marts after a change. |
| Validate | Check reporting tables, order totals and Power BI inputs before marking the files validated. |

![Airflow graph showing all nine tasks and the hourly schedule for zomato_scheduled](docs/screenshots/airflow/07-schedule.png)

*The screenshot shows a run in progress. An earlier run found zero eligible files and skipped downstream work. The [release checklist](docs/release.md) describes how to verify a complete live merge and replay.*

### 6. Define the business measures in Power BI

I used one-to-many relationships so dates, customers and restaurants filter orders, while food filters individual items. The [editable Power BI project](powerbi/Editable.pbip) includes **34 DAX measures**. Here is how the demo calculates delivered sales and average order value.

```dax
Total Sales =
CALCULATE(
    SUM(FCT_ORDERS[SALES_AMOUNT]),
    KEEPFILTERS(FCT_ORDERS[IS_DELIVERED] = TRUE())
)
```

```dax
Average Order Value =
DIVIDE([Total Sales], [Delivered Orders])
```

The delivery condition keeps cancelled orders out of sales. Using delivered orders as the denominator keeps the average consistent with the sales measure.

To reconcile the report, clear its filters and compare the cards with the following query from the [Snowflake verification script](snowflake/05_verify.sql).

```sql
SELECT COUNT(*) AS order_rows,
       COUNT(DISTINCT order_id) AS distinct_orders,
       COUNT_IF(is_delivered) AS delivered_orders,
       SUM(IFF(is_delivered, sales_amount, 0)) AS delivered_sales
FROM ZOMATO.MARTS.FCT_ORDERS;
```

[All DAX formulas](powerbi/Measure%20formulas.txt) · [Visual fields](powerbi/Visual%20fields.csv) · [DAX reconciliation query](powerbi/Check%20totals.dax)

## Run the sample

### Offline exercise

With Git and Python 3.11 installed, open a PowerShell terminal in VS Code. If you already downloaded and extracted the repository, open its root folder and skip the first two commands.

```powershell
git clone https://github.com/nakulpawar555-coder/Zomato-Data-Engineering-and-Analytics.git
Set-Location Zomato-Data-Engineering-and-Analytics
python practice.py
python airflow/test_offline.py
```

The [practice script](practice.py) reads the [base files](sample/base) and applies the [change files](sample/change) twice. Order 103 changes from cancelled to delivered, adding ₹140. New order 104 adds another ₹280. The second pass should leave all totals unchanged.

| Step | Orders | Delivered | Delivered sales | Average order value |
|---|---:|---:|---:|---:|
| Base files | 3 | 2 | ₹700 | ₹350 |
| Apply the changes | 4 | 4 | ₹1,120 | ₹280 |
| Replay the same files | 4 | 4 | ₹1,120 | ₹280 |

The [nine offline tests](airflow/test_offline.py) simulate loader behaviour, including replay and rollback. They require no cloud login. To explore the report separately, open `powerbi/Editable.pbip` in Power BI Desktop with both sibling folders intact.

### Rebuild the cloud pipeline

Use a **fresh training environment**. The scripts use fixed database and schema names. Cloud storage and compute may incur charges.

1. Follow the [setup guide](docs/runbook.md) to configure private S3 access, Snowflake objects and the initial sample load.
2. Configure a private dbt profile from [the example](profiles.example.yml). Run the models and tests, then verify the base totals above.
3. Start [Airflow with Docker](airflow), inspect preview mode and verify the target location. In the isolated lab, load both change files and check the ledger and totals before replaying.
4. Follow the [Power BI connection guide](powerbi/README.md) to connect a copy of the demo to Snowflake MARTS. Select **Home → Refresh** and compare the cards with SQL.

[Design decisions and limitations](docs/decisions.md) · [Validation checklist](docs/release.md) · [Project repository](https://github.com/nakulpawar555-coder/Zomato-Data-Engineering-and-Analytics)
