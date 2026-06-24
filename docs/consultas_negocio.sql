-- ============================================================
--  DataMart S.A.S. — Consultas de Negocio
--  Ejecutar contra: postgres-datamart (localhost:5433)
-- ============================================================

-- ── P1: Evolución mensual de ventas netas ─────────────────────
-- ¿Cuál fue la evolución mensual de las ventas netas?
SELECT
    f.anio,
    f.mes,
    f.nombre_mes,
    SUM(rn.revenue_bruto)   AS revenue_bruto,
    SUM(rn.total_devuelto)  AS total_devoluciones,
    SUM(rn.revenue_neto)    AS revenue_neto,
    SUM(rn.qty_vendida)     AS unidades_vendidas,
    SUM(rn.qty_devuelta)    AS unidades_devueltas
FROM marts.fact_revenue_neto rn
JOIN marts.dim_fecha f ON rn.fecha_id = f.fecha_id
GROUP BY f.anio, f.mes, f.nombre_mes
ORDER BY f.anio, f.mes;

-- ── P2: Revenue por categoría y tasa de devolución ───────────
-- ¿Qué categorías generaron más revenue bruto y mayor proporción de devoluciones?
SELECT
    p.categoria,
    SUM(CASE WHEN fv.transaction_type = 'VENTA'
             THEN fv.revenue_bruto ELSE 0 END)          AS revenue_bruto,
    SUM(CASE WHEN fv.transaction_type = 'DEVOLUCION'
             THEN fv.revenue_bruto ELSE 0 END)          AS total_devoluciones,
    COUNT(CASE WHEN fv.transaction_type = 'DEVOLUCION'
               THEN 1 END)                              AS n_devoluciones,
    COUNT(CASE WHEN fv.transaction_type = 'VENTA'
               THEN 1 END)                              AS n_ventas,
    ROUND(
        COUNT(CASE WHEN fv.transaction_type = 'DEVOLUCION' THEN 1 END)::NUMERIC /
        NULLIF(COUNT(CASE WHEN fv.transaction_type = 'VENTA' THEN 1 END), 0) * 100
    , 2)                                                AS pct_devolucion
FROM marts.fact_ventas fv
JOIN marts.dim_producto p ON fv.producto_id = p.producto_id
GROUP BY p.categoria
ORDER BY revenue_bruto DESC;

-- ── P3a: Top 10 productos por revenue neto ───────────────────
SELECT
    p.stock_code,
    p.descripcion,
    SUM(rn.revenue_neto)   AS revenue_neto,
    SUM(rn.qty_vendida)    AS unidades_vendidas
FROM marts.fact_revenue_neto rn
JOIN marts.dim_producto p ON rn.producto_id = p.producto_id
GROUP BY p.stock_code, p.descripcion
ORDER BY revenue_neto DESC
LIMIT 10;

-- ── P3b: Top 10 productos por tasa de devolución ─────────────
SELECT
    p.stock_code,
    p.descripcion,
    SUM(rn.qty_devuelta)   AS unidades_devueltas,
    SUM(rn.qty_vendida)    AS unidades_vendidas,
    ROUND(
        SUM(rn.qty_devuelta)::NUMERIC /
        NULLIF(SUM(rn.qty_vendida), 0) * 100
    , 2)                   AS tasa_devolucion_pct
FROM marts.fact_revenue_neto rn
JOIN marts.dim_producto p ON rn.producto_id = p.producto_id
GROUP BY p.stock_code, p.descripcion
HAVING SUM(rn.qty_vendida) > 0
ORDER BY tasa_devolucion_pct DESC
LIMIT 10;

-- ── P4: Transacciones y ticket promedio por país ──────────────
SELECT
    pa.nombre                            AS pais,
    COUNT(CASE WHEN fv.transaction_type = 'VENTA' THEN 1 END) AS n_transacciones,
    ROUND(AVG(CASE WHEN fv.transaction_type = 'VENTA'
                   THEN fv.revenue_bruto END), 2)              AS ticket_promedio,
    SUM(CASE WHEN fv.transaction_type = 'VENTA'
             THEN fv.revenue_bruto END)                        AS revenue_total
FROM marts.fact_ventas fv
JOIN marts.dim_pais pa ON fv.pais_id = pa.pais_id
GROUP BY pa.nombre
ORDER BY n_transacciones DESC;

-- ── P5: Clientes identificados vs anónimos ────────────────────
SELECT
    CASE WHEN cl.es_identificado THEN 'Identificado' ELSE 'Anónimo (UNKNOWN)' END AS tipo_cliente,
    COUNT(DISTINCT fv.invoice_no)           AS n_facturas,
    SUM(CASE WHEN fv.transaction_type = 'VENTA'
             THEN fv.revenue_bruto ELSE 0 END) AS revenue_bruto,
    ROUND(AVG(CASE WHEN fv.transaction_type = 'VENTA'
                   THEN fv.revenue_bruto END), 2) AS ticket_promedio,
    ROUND(
        COUNT(CASE WHEN fv.transaction_type = 'DEVOLUCION' THEN 1 END)::NUMERIC /
        NULLIF(COUNT(CASE WHEN fv.transaction_type = 'VENTA' THEN 1 END), 0) * 100
    , 2)                                    AS pct_devolucion
FROM marts.fact_ventas fv
JOIN marts.dim_cliente cl ON fv.cliente_id = cl.cliente_id
GROUP BY cl.es_identificado
ORDER BY revenue_bruto DESC;

-- ── P6: Productos sin descripción consistente ─────────────────
-- ¿Qué productos tienen descripciones inconsistentes?
SELECT
    stock_code,
    COUNT(DISTINCT UPPER(TRIM(description))) AS n_variantes_descripcion,
    MIN(description)                          AS ejemplo_desc_1,
    MAX(description)                          AS ejemplo_desc_2
FROM staging.stg_transactions
WHERE description IS NOT NULL
GROUP BY stock_code
HAVING COUNT(DISTINCT UPPER(TRIM(description))) > 1
ORDER BY n_variantes_descripcion DESC
LIMIT 20;

-- Total de códigos únicos de producto
SELECT COUNT(DISTINCT stock_code) AS total_codigos_producto
FROM marts.dim_producto;

-- ── P7: Recomendación concreta al equipo de producto ─────────
-- Base: productos con alto revenue pero también alta devolución
-- Identificar productos "problemáticos" que generan revenue pero pierden por devoluciones
SELECT
    p.stock_code,
    p.descripcion,
    SUM(rn.revenue_bruto)    AS revenue_bruto_total,
    SUM(rn.total_devuelto)   AS perdida_por_devoluciones,
    SUM(rn.revenue_neto)     AS revenue_neto,
    ROUND(
        SUM(rn.total_devuelto) / NULLIF(SUM(rn.revenue_bruto), 0) * 100
    , 2)                     AS pct_perdida,
    SUM(rn.qty_devuelta)     AS unidades_devueltas
FROM marts.fact_revenue_neto rn
JOIN marts.dim_producto p ON rn.producto_id = p.producto_id
GROUP BY p.stock_code, p.descripcion
HAVING SUM(rn.revenue_bruto) > 1000   -- solo productos con volumen significativo
   AND SUM(rn.total_devuelto) / NULLIF(SUM(rn.revenue_bruto), 0) > 0.10
ORDER BY perdida_por_devoluciones DESC
LIMIT 10;
