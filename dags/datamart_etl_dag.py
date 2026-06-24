"""
=================================================================
 DataMart S.A.S. - Main ETL Pipeline
 Airflow 3.2 | TaskFlow API

 Flow:
   extract_source1 + extract_source2 -> merge_to_staging -> transform
   transform -> load_dimensions -> load_facts -> compute_revenue_neto -> quality_check

 Layers:
   raw          -> untouched JSON payloads
   staging      -> parsed and unified records
   intermediate -> business rules and rejected rows
   marts        -> star schema (dim_* + fact_ventas)

 Idempotency:
   Each run uses etl_batch_id = logical_date (YYYY-MM-DD).
   DELETE ... WHERE etl_batch_id = %s before inserting.

 Connections: datamart_postgres (via DM_DB_* environment variables)
 Variables:   dm_raw_path, dm_source1_file, dm_source2_file,
              dm_batch_size, dm_reject_threshold
=================================================================
"""

from __future__ import annotations

import logging
import math
import uuid
from calendar import month_name
from datetime import datetime, timedelta

import pandas as pd
import psycopg2
import psycopg2.extras
from airflow.models import Variable
from airflow.sdk import dag, task

log = logging.getLogger(__name__)


# Helpers

def get_db_conn():
    """Connect to the DataMart analytical repository."""
    import os
    return psycopg2.connect(
        host=os.environ.get("DM_DB_HOST", "postgres-datamart"),
        port=int(os.environ.get("DM_DB_PORT", 5432)),
        dbname=os.environ.get("DM_DB_NAME", "datamart"),
        user=os.environ.get("DM_DB_USER", "dmuser"),
        password=os.environ.get("DM_DB_PASSWORD", "dmpass"),
    )


def safe_records(df: pd.DataFrame) -> list[dict]:
    """Convert a DataFrame to dictionaries and remove NaN values for valid JSON."""
    raw = df.to_dict(orient="records")
    return [_clean_dict(row) for row in raw]


def _clean_dict(d: dict) -> dict:
    """Recursively clean a dictionary: NaN to None, non-serializable values to strings."""
    result = {}
    for k, v in d.items():
        if isinstance(v, float) and math.isnan(v):
            result[k] = None
        elif isinstance(v, (str, int, float, bool, type(None))):
            result[k] = v
        elif hasattr(v, "isoformat"):          # datetime / date / Timestamp
            result[k] = v.isoformat()
        else:
            result[k] = str(v)
    return result


def categorizar_producto(desc: str) -> str:
    """Assign a product category based on description keywords."""
    if not desc:
        return "OTROS"
    desc = str(desc).upper()
    if any(x in desc for x in ["CHRISTMAS", "ADVENT", "WREATH", "SNOW", "FAIRY"]):
        return "NAVIDAD"
    if any(x in desc for x in ["HEART", "ORNAMENT", "DECORATION", "FRAME", "SIGN", "LETTERS"]):
        return "DECORACION"
    if any(x in desc for x in ["CANDLE", "HOLDER", "CLOCK", "DOORMAT", "LANTERN", "BOTTLE"]):
        return "HOGAR"
    if any(x in desc for x in ["MUG", "BOWL", "PLATE", "LUNCHBOX", "TEA", "JAR", "SPOON"]):
        return "COCINA"
    if any(x in desc for x in ["DOLL", "GAME", "MONKEY", "PLAYHOUSE", "BLOCKS"]):
        return "JUGUETES"
    if any(x in desc for x in ["PAPER", "CARD", "STICKER", "NAPKIN", "TAPE"]):
        return "PAPELERIA"
    return "OTROS"


DEFAULT_ARGS = {
    "owner": "brayhan",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}


# DAG definition
@dag(
    dag_id="datamart_etl",
    description="DataMart S.A.S. ETL pipeline: CSV/XLSX sources to PostgreSQL star schema",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["datamart", "etl", "star-schema", "kimball"],
)
def datamart_etl():
    # Extract source 1
    @task()
    def extract_source1(logical_date=None) -> dict:
        """
        EXTRACT SOURCE 1 - Read data.csv (Kaggle ecommerce-data).
        Columns: InvoiceNo, StockCode, Description, Quantity,
                 InvoiceDate, UnitPrice, CustomerID, Country
        Store raw JSON in raw.source1_transactions.
        """
        raw_path = Variable.get("dm_raw_path",     default_var="/opt/airflow/data/raw")
        filename = Variable.get("dm_source1_file", default_var="data.csv")
        filepath = f"{raw_path}/{filename}"

        log.info("[Source1] Reading: %s", filepath)
        df = pd.read_csv(filepath, encoding="latin-1", dtype=str)
        log.info("   Shape: %s", df.shape)

        records = safe_records(df)

        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            cur.execute("TRUNCATE raw.source1_transactions")
            psycopg2.extras.execute_batch(
                cur,
                "INSERT INTO raw.source1_transactions (raw_payload, source_file) VALUES (%s, %s)",
                [(psycopg2.extras.Json(r), filename) for r in records],
                page_size=2000,
            )
            conn.commit()
            log.info("[Source1] %d rows in raw.source1_transactions", len(records))
        finally:
            cur.close(); conn.close()

        return {"count": len(records), "source": "source1", "columns": list(df.columns)}
    # Extract source 2
    @task()
    def extract_source2(logical_date=None) -> dict:
        """
        EXTRACT SOURCE 2 - Read online_retail_II.xlsx/csv (extended Kaggle history).
        Columns: Invoice, StockCode, Description, Quantity,
                 InvoiceDate, Price, Customer ID, Country
        If the file does not exist, return an empty result because source2 is optional.
        """
        raw_path = Variable.get("dm_raw_path",     default_var="/opt/airflow/data/raw")
        filename = Variable.get("dm_source2_file", default_var="online_retail_II.xlsx")
        filepath = f"{raw_path}/{filename}"

        import os
        if not os.path.exists(filepath):
            log.warning("[Source2] Not found: %s; skipping", filepath)
            return {"count": 0, "source": "source2", "columns": [], "skipped": True}

        log.info("[Source2] Reading: %s", filepath)
        ext = os.path.splitext(filename)[1].lower()
        if ext in (".xlsx", ".xlsm"):
            sheets = pd.read_excel(filepath, sheet_name=None, dtype=str, engine="openpyxl")
            df = pd.concat(sheets.values(), ignore_index=True)
        elif ext == ".csv":
            df = pd.read_csv(filepath, encoding="latin-1", dtype=str)
        else:
            raise ValueError(f"Unsupported source2 format: {ext}")
        log.info("   Shape: %s", df.shape)

        records = safe_records(df)

        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            cur.execute("TRUNCATE raw.source2_transactions")
            psycopg2.extras.execute_batch(
                cur,
                "INSERT INTO raw.source2_transactions (raw_payload, source_file) VALUES (%s, %s)",
                [(psycopg2.extras.Json(r), filename) for r in records],
                page_size=2000,
            )
            conn.commit()
            log.info("[Source2] %d rows in raw.source2_transactions", len(records))
        finally:
            cur.close(); conn.close()

        return {"count": len(records), "source": "source2", "columns": list(df.columns)}
    # Staging insert helper
    def _insert_staging(cur, df: pd.DataFrame):
        """Normalize and insert a DataFrame into staging.stg_transactions."""
        cols = ["invoice_no", "stock_code", "description", "quantity",
                "invoice_date", "unit_price", "customer_id", "country", "source"]
        for col in cols:
            if col not in df.columns:
                df[col] = None
        df = df[cols].copy()
        df["invoice_date"] = pd.to_datetime(df["invoice_date"], utc=True, errors="coerce")
        records = safe_records(df)
        psycopg2.extras.execute_batch(
            cur,
            """INSERT INTO staging.stg_transactions
               (invoice_no, stock_code, description, quantity, invoice_date,
                unit_price, customer_id, country, source)
               VALUES (%(invoice_no)s, %(stock_code)s, %(description)s, %(quantity)s,
                       %(invoice_date)s, %(unit_price)s, %(customer_id)s,
                       %(country)s, %(source)s)""",
            records,
            page_size=2000,
        )

    @task()
    def merge_to_staging(s1_meta: dict, s2_meta: dict) -> dict:
        """
        STAGING - Merge source1 and source2 into staging.stg_transactions.

        Column normalization:
          Source1: InvoiceNo, StockCode, Description, Quantity,
                   InvoiceDate, UnitPrice, CustomerID, Country
          Source2: Invoice -> InvoiceNo, Price -> UnitPrice, Customer ID -> CustomerID

        Overlap decision: Source1 takes priority over Source2.
        Deduplicate by (invoice_no, stock_code, quantity).
        """
        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            cur.execute("TRUNCATE staging.stg_transactions")

            # Source1
            cur.execute("SELECT raw_payload FROM raw.source1_transactions")
            rows1 = [r[0] for r in cur.fetchall()]
            if rows1:
                df1 = pd.DataFrame(rows1).rename(columns={
                    "InvoiceNo": "invoice_no", "StockCode": "stock_code",
                    "Description": "description", "Quantity": "quantity",
                    "InvoiceDate": "invoice_date", "UnitPrice": "unit_price",
                    "CustomerID": "customer_id", "Country": "country",
                })
                df1["source"] = "source1"
                _insert_staging(cur, df1)
                log.info("   Staging source1: %d rows", len(df1))

            # Source2
            if s2_meta and not s2_meta.get("skipped", False):
                cur.execute("SELECT raw_payload FROM raw.source2_transactions")
                rows2 = [r[0] for r in cur.fetchall()]
                if rows2:
                    df2 = pd.DataFrame(rows2).rename(columns={
                        "Invoice": "invoice_no", "StockCode": "stock_code",
                        "Description": "description", "Quantity": "quantity",
                        "InvoiceDate": "invoice_date", "Price": "unit_price",
                        "Customer ID": "customer_id", "Country": "country",
                    })
                    df2["source"] = "source2"
                    _insert_staging(cur, df2)
                    log.info("   Staging source2: %d rows", len(df2))

            conn.commit()
            cur.execute("SELECT COUNT(*) FROM staging.stg_transactions")
            total = cur.fetchone()[0]
            log.info("Staging total: %d rows", total)
            return {"total_staging": total}
        finally:
            cur.close(); conn.close()
    # Transform records
    @task()
    def transform(staging_meta: dict, logical_date=None) -> dict:
        """
        TRANSFORM - Apply DataMart S.A.S. business rules.

        Rules:
          1. unit_price <= 0 with quantity > 0 -> REJECTED
          2. invoice_date is null             -> REJECTED
          3. quantity is null                 -> REJECTED
          4. stock_code is empty              -> REJECTED
          5. quantity <= 0                    -> RETURN
          6. quantity > 0 and price > 0       -> SALE
          7. stock_code: UPPER().strip()
          8. customer_id is null: 'UNKNOWN'
          9. description: canonical name (mode by stock_code)
         10. Deduplication: source1 > source2
         11. Dates -> UTC
        """
        batch_id = (
            logical_date.strftime("%Y-%m-%d")
            if logical_date
            else datetime.now().strftime("%Y-%m-%d")
        )

        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            # Idempotency
            cur.execute("DELETE FROM intermediate.int_transactions WHERE etl_batch_id = %s", (batch_id,))
            cur.execute("DELETE FROM intermediate.rejected_records   WHERE etl_batch_id = %s", (batch_id,))

            cur.execute("""
                SELECT invoice_no, stock_code, description, quantity,
                       invoice_date, unit_price, customer_id, country, source
                FROM staging.stg_transactions
            """)
            rows = cur.fetchall()
            cols = ["invoice_no", "stock_code", "description", "quantity",
                    "invoice_date", "unit_price", "customer_id", "country", "source"]
            df = pd.DataFrame(rows, columns=cols)
            total_raw = len(df)
            log.info("   Transform: %d rows from staging", total_raw)
            # Type casting
            df["quantity"]   = pd.to_numeric(df["quantity"],   errors="coerce")
            df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
            # Normalize identifiers
            df["stock_code"]  = df["stock_code"].fillna("UNKNOWN").str.upper().str.strip()
            df["customer_id"] = df["customer_id"].fillna("UNKNOWN").str.strip()
            # Build canonical product descriptions
            canon = (
                df.dropna(subset=["description"])
                  .groupby("stock_code")["description"]
                  .agg(lambda x: x.str.upper().str.strip().mode()[0] if not x.empty else None)
            )
            df["description"] = df["stock_code"].map(canon)
            # Dates to UTC
            df["invoice_date"] = pd.to_datetime(df["invoice_date"], errors="coerce", utc=True)
            # Deduplicate with source priority
            src_order = {"source1": 0, "source2": 1}
            df["_src_ord"] = df["source"].map(src_order).fillna(2)
            df = (df.sort_values("_src_ord")
                    .drop_duplicates(subset=["invoice_no", "stock_code", "quantity"], keep="first")
                    .drop(columns=["_src_ord"]))
            # Collect rejected rows
            rechazados = []

            def _rechazar(mask, razon):
                for _, row in df[mask].iterrows():
                    rechazados.append({
                        "source":        row.get("source"),
                        "invoice_no":    row.get("invoice_no"),
                        "stock_code":    row.get("stock_code"),
                        "reject_reason": razon,
                        "raw_data":      _clean_dict(row.to_dict()),
                        "etl_batch_id":  batch_id,
                    })
                return ~mask

            valid = pd.Series([True] * len(df), index=df.index)
            # Invalid price
            mask_precio = (df["unit_price"] <= 0) & (df["quantity"] > 0)
            _rechazar(mask_precio, "Invalid unit price (<= 0)")
            valid &= ~mask_precio
            # Null date
            mask_fecha = df["invoice_date"].isnull()
            _rechazar(mask_fecha, "Invoice date is null or invalid")
            valid &= ~mask_fecha
            # Null quantity
            mask_qty = df["quantity"].isnull()
            _rechazar(mask_qty, "Quantity is null")
            valid &= ~mask_qty
            # Empty stock code
            mask_stock = df["stock_code"].isnull() | (df["stock_code"].str.strip() == "")
            _rechazar(mask_stock, "Stock code is empty")
            valid &= ~mask_stock

            df = df[valid].copy()
            # Classify sales and returns
            df["transaction_type"] = df["quantity"].apply(
                lambda q: "DEVOLUCION" if q <= 0 else "VENTA"
            )
            df["revenue_bruto"] = (df["quantity"].abs() * df["unit_price"]).round(4)
            # Store rejected rows
            if rechazados:
                reject_rows = [
                    (
                        r["source"], r["invoice_no"], r["stock_code"],
                        r["reject_reason"],
                        psycopg2.extras.Json(r["raw_data"]),  # raw_data is already clean
                        r["etl_batch_id"],
                    )
                    for r in rechazados
                ]
                psycopg2.extras.execute_batch(
                    cur,
                    """INSERT INTO intermediate.rejected_records
                       (source, invoice_no, stock_code, reject_reason, raw_data, etl_batch_id)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    reject_rows,
                    page_size=1000,
                )
                log.warning("Rejected rows: %d", len(rechazados))
            # Store valid rows
            valid_records = []
            for _, row in df.iterrows():
                inv_date = row["invoice_date"]
                inv_date = inv_date.isoformat() if hasattr(inv_date, "isoformat") else None
                valid_records.append((
                    row["invoice_no"],
                    row["stock_code"],
                    row["description"],
                    int(row["quantity"])   if pd.notna(row["quantity"])   else None,
                    inv_date,
                    float(row["unit_price"]) if pd.notna(row["unit_price"]) else None,
                    row["customer_id"],
                    row["country"],
                    float(row["revenue_bruto"]) if pd.notna(row["revenue_bruto"]) else None,
                    row["transaction_type"],
                    row["source"],
                    batch_id,
                ))

            psycopg2.extras.execute_batch(
                cur,
                """INSERT INTO intermediate.int_transactions
                   (invoice_no, stock_code, description, quantity, invoice_date,
                    unit_price, customer_id, country, revenue_bruto,
                    transaction_type, source, etl_batch_id)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                valid_records,
                page_size=2000,
            )
            conn.commit()

            log.info("Transform OK - valid: %d | rejected: %d", len(valid_records), len(rechazados))
            return {
                "batch_id":       batch_id,
                "total_raw":      total_raw,
                "total_valid":    len(valid_records),
                "total_rejected": len(rechazados),
            }
        finally:
            cur.close(); conn.close()
    # Load dimensions
    @task()
    def load_dimensions(transform_meta: dict) -> dict:
        """
        LOAD DIMENSIONS - Populate dim_fecha, dim_producto, dim_cliente, and dim_pais.
        Idempotent: ON CONFLICT DO NOTHING on all inserts.
        """
        batch_id = transform_meta["batch_id"]
        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            cur.execute("""
                SELECT DISTINCT invoice_date, stock_code, description, customer_id, country
                FROM intermediate.int_transactions
                WHERE etl_batch_id = %s
            """, (batch_id,))
            rows = cur.fetchall()
            df = pd.DataFrame(rows, columns=["invoice_date", "stock_code", "description",
                                              "customer_id", "country"])

            # dim_fecha
            fechas = pd.to_datetime(df["invoice_date"], utc=True).dt.date.unique()
            for fecha in fechas:
                if fecha:
                    cur.execute("""
                        INSERT INTO marts.dim_fecha
                            (fecha, anio, mes, dia, trimestre, nombre_mes, semana_anio)
                        VALUES (%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (fecha) DO NOTHING
                    """, (
                        fecha, fecha.year, fecha.month, fecha.day,
                        (fecha.month - 1) // 3 + 1,
                        month_name[fecha.month],
                        fecha.isocalendar()[1],
                    ))
            # dim_producto with category
            productos = (
                df.groupby("stock_code")["description"]
                  .agg(lambda x: x.dropna().mode()[0] if not x.dropna().empty else None)
                  .reset_index()
            )
            for _, row in productos.iterrows():
                cur.execute("""
                    INSERT INTO marts.dim_producto (stock_code, descripcion, categoria)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (stock_code) DO NOTHING
                """, (row["stock_code"], row["description"],
                      categorizar_producto(row["description"])))

            # dim_cliente
            clientes = df[["customer_id", "country"]].drop_duplicates()
            for _, row in clientes.iterrows():
                cid = row["customer_id"] or "UNKNOWN"
                cur.execute("""
                    INSERT INTO marts.dim_cliente (customer_id, es_identificado, pais)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (customer_id) DO NOTHING
                """, (cid, cid != "UNKNOWN", row["country"]))

            # dim_pais
            for pais in df["country"].dropna().unique():
                cur.execute("""
                    INSERT INTO marts.dim_pais (nombre)
                    VALUES (%s)
                    ON CONFLICT (nombre) DO NOTHING
                """, (pais,))

            conn.commit()
            log.info("Dimensions loaded - batch: %s | dates: %d", batch_id, len(fechas))
            return {"batch_id": batch_id, "fechas": len(fechas)}
        finally:
            cur.close(); conn.close()
    # Load facts
    @task()
    def load_facts(dims_meta: dict, transform_meta: dict) -> dict:
        """
        LOAD FACTS - Load marts.fact_ventas with resolved foreign keys.
        Idempotent: delete the batch_id before inserting.
        """
        batch_id = transform_meta["batch_id"]
        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            cur.execute("DELETE FROM marts.fact_ventas WHERE etl_batch_id = %s", (batch_id,))

            cur.execute("SELECT fecha_id, fecha   FROM marts.dim_fecha")
            fecha_map = {str(r[1]): r[0] for r in cur.fetchall()}

            cur.execute("SELECT producto_id, stock_code FROM marts.dim_producto")
            prod_map = {r[1]: r[0] for r in cur.fetchall()}

            cur.execute("SELECT cliente_id, customer_id FROM marts.dim_cliente")
            cli_map = {r[1]: r[0] for r in cur.fetchall()}

            cur.execute("SELECT pais_id, nombre FROM marts.dim_pais")
            pais_map = {r[1]: r[0] for r in cur.fetchall()}

            cur.execute("""
                SELECT invoice_no, stock_code, quantity, invoice_date,
                       unit_price, customer_id, country, revenue_bruto,
                       transaction_type, source
                FROM intermediate.int_transactions
                WHERE etl_batch_id = %s
            """, (batch_id,))

            facts = []
            for row in cur.fetchall():
                inv_no, stock, qty, inv_date, price, cust, country, rev, ttype, source = row
                fecha_str = str(pd.to_datetime(inv_date, utc=True).date()) if inv_date else None
                fecha_id  = fecha_map.get(fecha_str)
                prod_id   = prod_map.get(stock)
                cli_id    = cli_map.get(cust or "UNKNOWN")
                pais_id   = pais_map.get(country)

                if not (fecha_id and prod_id):
                    continue

                facts.append((
                    fecha_id, prod_id, cli_id, pais_id,
                    inv_no, qty, float(price or 0),
                    float(rev or 0), ttype, source, batch_id,
                ))

            psycopg2.extras.execute_batch(
                cur,
                """INSERT INTO marts.fact_ventas
                   (fecha_id, producto_id, cliente_id, pais_id, invoice_no,
                    quantity, unit_price, revenue_bruto, transaction_type, source, etl_batch_id)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                facts,
                page_size=2000,
            )
            conn.commit()
            log.info("fact_ventas: %d rows loaded", len(facts))
            return {"batch_id": batch_id, "loaded_rows": len(facts)}
        finally:
            cur.close(); conn.close()
    # Compute net revenue
    @task()
    def compute_revenue_neto(facts_meta: dict) -> dict:
        """
        NET REVENUE - Aggregate by (date, product, country):
          revenue_neto = sales - returns
        Supports business questions about monthly net sales.
        """
        batch_id = facts_meta["batch_id"]
        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            cur.execute("DELETE FROM marts.fact_revenue_neto WHERE etl_batch_id = %s", (batch_id,))
            cur.execute("""
                INSERT INTO marts.fact_revenue_neto
                    (fecha_id, producto_id, pais_id,
                     revenue_bruto, total_devuelto, revenue_neto,
                     qty_vendida, qty_devuelta, etl_batch_id)
                SELECT
                    fecha_id, producto_id, pais_id,
                    SUM(CASE WHEN transaction_type='VENTA'      THEN revenue_bruto ELSE 0 END),
                    SUM(CASE WHEN transaction_type='DEVOLUCION' THEN revenue_bruto ELSE 0 END),
                    SUM(CASE WHEN transaction_type='VENTA'      THEN revenue_bruto ELSE 0 END) -
                    SUM(CASE WHEN transaction_type='DEVOLUCION' THEN revenue_bruto ELSE 0 END),
                    SUM(CASE WHEN transaction_type='VENTA'      THEN quantity      ELSE 0 END),
                    SUM(CASE WHEN transaction_type='DEVOLUCION' THEN ABS(quantity) ELSE 0 END),
                    %s
                FROM marts.fact_ventas
                WHERE etl_batch_id = %s
                GROUP BY fecha_id, producto_id, pais_id
            """, (batch_id, batch_id))
            conn.commit()
            cur.execute("SELECT COUNT(*) FROM marts.fact_revenue_neto WHERE etl_batch_id=%s", (batch_id,))
            cnt = cur.fetchone()[0]
            log.info("Net revenue: %d groups calculated", cnt)
            return {"batch_id": batch_id, "revenue_groups": cnt}
        finally:
            cur.close(); conn.close()
    # Run quality checks
    @task()
    def quality_check(facts_meta: dict, transform_meta: dict) -> None:
        """
        QUALITY CHECK - Validate integrity and write to marts.etl_quality_log.
        Fail the DAG if the rejection percentage exceeds dm_reject_threshold (default 30%).
        """
        batch_id       = facts_meta["batch_id"]
        total_raw      = transform_meta["total_raw"]
        total_rejected = transform_meta["total_rejected"]
        total_loaded   = facts_meta["loaded_rows"]
        threshold      = float(Variable.get("dm_reject_threshold", default_var="0.30"))

        pct_rechazo = total_rejected / total_raw if total_raw > 0 else 0
        passed = pct_rechazo <= threshold

        conn = get_db_conn()
        cur  = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO marts.etl_quality_log
                    (dag_run_id, etl_batch_id, source, total_raw, total_staging,
                     total_rejected, total_loaded, pct_rechazo, check_passed)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                batch_id, batch_id, "all",
                total_raw, transform_meta.get("total_valid", 0),
                total_rejected, total_loaded,
                round(pct_rechazo * 100, 2), passed,
            ))
            conn.commit()
        finally:
            cur.close(); conn.close()

        if not passed:
            raise ValueError(
                f"Quality Check FAILED: {pct_rechazo:.1%} rejection rate "
                f"exceeds the {threshold:.1%} threshold"
            )
        log.info("Quality Check OK - rejection: %.1f%% | loaded: %d", pct_rechazo * 100, total_loaded)
    # Orchestrate tasks
    s1      = extract_source1()
    s2      = extract_source2()
    staged  = merge_to_staging(s1, s2)
    trans   = transform(staged)
    dims    = load_dimensions(trans)
    facts   = load_facts(dims, trans)
    revenue = compute_revenue_neto(facts)
    quality_check(facts, trans)


datamart_etl()
