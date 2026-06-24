# Technical Decisions - DataMart S.A.S. ETL

## 1. Analytical Repository Model

### Why Kimball Star Schema

The Kimball dimensional model was selected because the business questions are clearly analytical: aggregations by period, product, country, and customer. A star schema enables simple queries with predictable joins and good PostgreSQL performance without additional OLAP tooling.

### Layer Structure

The pipeline uses a medallion-style structure adapted to PostgreSQL.

| Layer   | Schema           | Purpose                                                  |
| ------- | ---------------- | -------------------------------------------------------- |
| Bronze  | `raw`            | Untouched raw JSON data. Full traceability.              |
| Silver  | `staging`        | Parsed and unified records from both sources.            |
| Silver+ | `intermediate`   | Business rules applied, with rejected rows separated.    |
| Gold    | `marts`          | Star schema ready for analytical consumption.            |

### Star Schema Tables

- **dim_fecha** - calendar dimension with year, month, day, quarter, and week.
- **dim_producto** - normalized product catalog with a canonical product name.
- **dim_cliente** - identified customers plus anonymous customers (`UNKNOWN`).
- **dim_pais** - countries from the transactions.
- **fact_ventas** - transactional facts with sales and returns separated by type.
- **fact_revenue_neto** - aggregated revenue by `(date, product, country)` with calculated net revenue.

---

## 2. Ambiguous Case Resolution

### A. Transactions Without Customer ID

**Decision:** Keep them with `customer_id = 'UNKNOWN'` and `es_identificado = FALSE`.

**Rationale:** Excluding these rows would remove a meaningful share of real transactions. Business question P5 explicitly compares identified and anonymous customers. Using `UNKNOWN` as a canonical value makes it possible to group anonymous transactions without losing sales data.

**Documented impact:** Queries that require customer analysis should filter or segment by `es_identificado` depending on the analytical purpose.

### B. Inconsistent Descriptions For The Same Product

**Decision:** Use the most frequent description (`mode()`) per `stock_code` as the canonical name. `UPPER().strip()` is applied before calculating the mode.

**Rationale:** The mode represents the product name most often recorded correctly, reducing the impact of typos. This rule is reproducible and does not require manual intervention.

**Example:** For stock code `85123A`, if there are 50 records with `WHITE HANGING HEART T-LIGHT HOLDER` and 3 records with `white hanging heart`, the canonical name is `WHITE HANGING HEART T-LIGHT HOLDER`.

### C. Date Overlap Between Source1 And Source2

**Decision:** Source1 has priority. Records are deduplicated by `(invoice_no, stock_code, quantity)` using `keep='first'` after sorting by source priority.

**Rationale:** Source1 is treated as the daily operational system extract, so it is the freshest and most reliable source. Source2 is historical data. When a conflict exists, the latest operational value prevails.

**Consequence:** Some Source2 records are discarded when the same `(invoice_no, stock_code, quantity)` already exists in Source1.

---

## 3. Implemented Business Rules

### Sales And Returns

- `quantity <= 0` -> `transaction_type = 'DEVOLUCION'`
- `quantity > 0` -> `transaction_type = 'VENTA'`
- Both are stored in `fact_ventas` with an explicit transaction type.
- `fact_revenue_neto` calculates net revenue by `(date, product, country)`.

### Rejected Records

Rows are rejected and stored in `intermediate.rejected_records` with a rejection reason:

1. **Unit price <= 0** in sales transactions. This does not apply to returns.
2. **Null or invalid invoice date** because the transaction cannot be placed in time.
3. **Null quantity** because the transaction amount cannot be classified.
4. **Empty stock code** because the row cannot be linked to a product.

### Normalization

- `stock_code`: `UPPER().strip()` standardizes casing and removes surrounding spaces.
- `invoice_date`: converted to UTC with `pd.to_datetime(..., utc=True)`.
- `customer_id`: null values become `UNKNOWN`.
- `description`: canonical name based on the mode per product.

---

## 4. DAG Idempotency

The DAG is idempotent because:

1. **`etl_batch_id = logical_date`** (YYYY-MM-DD format): each run has a deterministic ID based on the logical date, not the execution time.
2. **`DELETE ... WHERE etl_batch_id = %s`** at the start of `transform`, `load_facts`, and net revenue loading removes previous results for the same day before inserting.
3. **`ON CONFLICT DO NOTHING`** in dimensions prevents duplicate dimension rows.
4. **`TRUNCATE`** in `raw.*` and `staging.*` keeps these transient tables aligned with the latest run state.

**Result:** Running the DAG twice on the same day with the same files produces the same output in `marts.*`.

---

## 5. Airflow Connections And Variables

### Connection

- `datamart_postgres`: connection to the analytical repository. It is defined through the `AIRFLOW_CONN_DATAMART_POSTGRES` environment variable to avoid hardcoded credentials.

### Operational Variables

| Variable              | Default value             | Purpose                       |
| --------------------- | ------------------------- | ----------------------------- |
| `dm_raw_path`         | `/opt/airflow/data/raw`   | Source files path             |
| `dm_source1_file`     | `data.csv`                | Source 1 CSV filename         |
| `dm_source2_file`     | `online_retail_II.xlsx`   | Source 2 XLSX filename        |
| `dm_batch_size`       | `5000`                    | Insert chunk size             |
| `dm_reject_threshold` | `0.30`                    | Maximum allowed rejection rate |

---

## 6. Product Categorization Without An API

Because a catalog API was not implemented, product category is assigned through a static keyword mapping based on the product description. This approach is:

- Transparent and auditable.
- Implemented with these categories: NAVIDAD, DECORACION, HOGAR, COCINA, JUGUETES, PAPELERIA, and OTROS.
- Easy to modify without changing the pipeline structure.
- Sufficient for the category-related business questions.

The mapping can be improved with an API in a future iteration without changing the data model.
