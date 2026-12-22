# Desktop report

Open Editable.pbip with its sibling folders intact in compatible Power BI Desktop. This six-page reference contains embedded synthetic rows. Home → Refresh reloads that demo. Review Measure formulas.txt one measure at a time. Check totals.dax is a query for DAX Query View.

## Connect a private copy to the CSV lab

Copy this whole powerbi folder outside Git. In the copy open Transform data. Create a temporary Snowflake query through Get data → Snowflake using your private server and ZOMATO_WH. Select Import, ZOMATO, MARTS. Authenticate using the approved connector. Use the generated navigation steps as a template. For each of the eight demo queries except KPI_Measures, replace the synthetic source in Advanced Editor with the matching uppercase Snowflake table query. Keep query names intact. Keep only the original demo columns and match their types. MENU_ID must be numeric in this demo, F_ID text, dates Date and IS_DELIVERED Boolean. If the connector cannot navigate with a table name, select the table via Navigator. Remove temporary queries after copying their complete expressions. Close & Apply. Mark DIM_DATE with DATE_DAY. Sort MONTH_NAME by MONTH and YEAR_MONTH by YEAR_MONTH_SORT.

Use single direction from unique to many. DIM_DATE.DATE_DAY → FCT_ORDERS.ORDER_DATE, DIM_CUSTOMER.CUSTOMER_ID and DIM_RESTAURANTS.RESTAURANT_ID → corresponding FCT_ORDERS keys. FCT_ORDERS.ORDER_ID → FACT_ORDER_ITEMS and FCT_REVIEWS on ORDER_ID. DIM_FOOD.F_ID → FACT_ORDER_ITEMS and FCT_MENU. DIM_RESTAURANTS.RESTAURANT_ID → FCT_MENU. Reviews follow order date. A food filter does not propagate back to orders. Use line metrics for food comparisons. Clear page filters before comparing totals. Validate any static copy on the summary page before sharing.

If building from blank instead, import those eight tables, add a KPI_Measures table using Enter data, then create the measures listed in Measure formulas.txt. Define Total Orders and Delivered Orders before Average Order Value. Use Visual fields.csv as a design reference. The linked demo and a new blank report are independent. The DAG does not operate Desktop.
