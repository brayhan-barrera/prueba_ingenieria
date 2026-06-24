--  DataMart S.A.S. — Repositorio Analítico
--  Esquemas: raw → staging → intermediate → marts
--  Modelo: Kimball Star Schema


CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;


--  RAW — datos crudos tal como llegan
CREATE TABLE IF NOT EXISTS raw.source1_transactions (
    id          SERIAL PRIMARY KEY,
    raw_payload JSONB        NOT NULL,
    source_file TEXT         NOT NULL,
    loaded_at   TIMESTAMPTZ  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.source2_transactions (
    id          SERIAL PRIMARY KEY,
    raw_payload JSONB        NOT NULL,
    source_file TEXT         NOT NULL,
    loaded_at   TIMESTAMPTZ  DEFAULT NOW()
);


--  STAGING — datos parseados, sin transformar aún
CREATE TABLE IF NOT EXISTS staging.stg_transactions (
    stg_id          SERIAL PRIMARY KEY,
    invoice_no      TEXT,
    stock_code      TEXT,
    description     TEXT,
    quantity        INT,
    invoice_date    TIMESTAMPTZ,
    unit_price      NUMERIC(12,4),
    customer_id     TEXT,
    country         TEXT,
    source          TEXT,
    loaded_at       TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_stg_invoice ON staging.stg_transactions(invoice_no);
CREATE INDEX IF NOT EXISTS idx_stg_stock   ON staging.stg_transactions(stock_code);


--  INTERMEDIATE — reglas de negocio aplicadas
CREATE TABLE IF NOT EXISTS intermediate.int_transactions (
    int_id           SERIAL PRIMARY KEY,
    invoice_no       TEXT        NOT NULL,
    stock_code       TEXT        NOT NULL,
    description      TEXT,
    quantity         INT         NOT NULL,
    invoice_date     TIMESTAMPTZ NOT NULL,
    unit_price       NUMERIC(12,4) NOT NULL,
    customer_id      TEXT,
    country          TEXT,
    revenue_bruto    NUMERIC(14,4),
    transaction_type TEXT        NOT NULL,  -- 'VENTA' | 'DEVOLUCION'
    source           TEXT,
    etl_batch_id     TEXT,
    processed_at     TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_int_stock ON intermediate.int_transactions(stock_code);
CREATE INDEX IF NOT EXISTS idx_int_date  ON intermediate.int_transactions(invoice_date);

-- Registros rechazados con motivo
CREATE TABLE IF NOT EXISTS intermediate.rejected_records (
    id            SERIAL PRIMARY KEY,
    source        TEXT,
    invoice_no    TEXT,
    stock_code    TEXT,
    reject_reason TEXT  NOT NULL,
    raw_data      JSONB,
    etl_batch_id  TEXT,
    rejected_at   TIMESTAMPTZ DEFAULT NOW()
);


--  MARTS — Esquema estrella (Kimball)
CREATE TABLE IF NOT EXISTS marts.dim_fecha (
    fecha_id    SERIAL PRIMARY KEY,
    fecha       DATE UNIQUE NOT NULL,
    anio        INT,
    mes         INT,
    dia         INT,
    trimestre   INT,
    nombre_mes  TEXT,
    semana_anio INT
);

CREATE TABLE IF NOT EXISTS marts.dim_producto (
    producto_id  SERIAL PRIMARY KEY,
    stock_code   TEXT UNIQUE NOT NULL,
    descripcion  TEXT,
    categoria    TEXT,
    activo       BOOLEAN DEFAULT TRUE,
    created_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS marts.dim_cliente (
    cliente_id      SERIAL PRIMARY KEY,
    customer_id     TEXT UNIQUE NOT NULL,
    es_identificado BOOLEAN,
    pais            TEXT,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS marts.dim_pais (
    pais_id SERIAL PRIMARY KEY,
    nombre  TEXT UNIQUE NOT NULL,
    region  TEXT
);

CREATE TABLE IF NOT EXISTS marts.fact_ventas (
    venta_id         SERIAL PRIMARY KEY,
    fecha_id         INT REFERENCES marts.dim_fecha(fecha_id),
    producto_id      INT REFERENCES marts.dim_producto(producto_id),
    cliente_id       INT REFERENCES marts.dim_cliente(cliente_id),
    pais_id          INT REFERENCES marts.dim_pais(pais_id),
    invoice_no       TEXT          NOT NULL,
    quantity         INT           NOT NULL,
    unit_price       NUMERIC(12,4) NOT NULL,
    revenue_bruto    NUMERIC(14,4) NOT NULL,
    transaction_type TEXT          NOT NULL,
    source           TEXT,
    etl_batch_id     TEXT          NOT NULL,
    created_at       TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_fact_fecha    ON marts.fact_ventas(fecha_id);
CREATE INDEX IF NOT EXISTS idx_fact_producto ON marts.fact_ventas(producto_id);
CREATE INDEX IF NOT EXISTS idx_fact_pais     ON marts.fact_ventas(pais_id);
CREATE INDEX IF NOT EXISTS idx_fact_batch    ON marts.fact_ventas(etl_batch_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_fact_idempotente
    ON marts.fact_ventas(invoice_no, producto_id, quantity, etl_batch_id);

CREATE TABLE IF NOT EXISTS marts.fact_revenue_neto (
    id             SERIAL PRIMARY KEY,
    fecha_id       INT REFERENCES marts.dim_fecha(fecha_id),
    producto_id    INT REFERENCES marts.dim_producto(producto_id),
    pais_id        INT REFERENCES marts.dim_pais(pais_id),
    revenue_bruto  NUMERIC(14,4),
    total_devuelto NUMERIC(14,4),
    revenue_neto   NUMERIC(14,4),
    qty_vendida    INT,
    qty_devuelta   INT,
    etl_batch_id   TEXT,
    updated_at     TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS marts.etl_quality_log (
    id             SERIAL PRIMARY KEY,
    dag_run_id     TEXT,
    etl_batch_id   TEXT,
    source         TEXT,
    total_raw      INT,
    total_staging  INT,
    total_rejected INT,
    total_loaded   INT,
    pct_rechazo    NUMERIC(5,2),
    check_passed   BOOLEAN,
    checked_at     TIMESTAMPTZ DEFAULT NOW()
);
