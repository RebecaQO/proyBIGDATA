-- ============================================================================
-- Consultas Analíticas Trino — Plataforma Big Data Judicial Boliviano
-- Catálogo: iceberg (esquemas gold y silver)
-- Ejecutar con: ./scripts/run-queries.sh
-- ============================================================================

-- 1. JOIN: Tasa de resolución y plazo promedio por distrito y materia
-- Propósito: Cruzar carga procesal y tiempos de resolución por distrito/materia.
-- Tablas: iceberg.gold.carga_por_juzgado, iceberg.gold.tiempos_procesales
-- Técnica: INNER JOIN + agregación ponderada
SELECT
    c.distrito,
    c.materia,
    SUM(c.total_causas_ingresadas) AS total_ingresadas,
    SUM(c.total_causas_resueltas) AS total_resueltas,
    ROUND(SUM(c.total_causas_resueltas) * 1.0 / NULLIF(SUM(c.total_causas_ingresadas), 0), 4) AS tasa_resolucion,
    ROUND(AVG(t.avg_plazo_dias), 2) AS plazo_promedio_dias
FROM iceberg.gold.carga_por_juzgado c
JOIN iceberg.gold.tiempos_procesales t
  ON c.distrito = t.distrito
 AND c.materia = t.materia
 AND c.periodo = t.periodo
GROUP BY c.distrito, c.materia
ORDER BY total_ingresadas DESC;

-- 2. CTE + ROW_NUMBER(): Ranking de juzgados con mayor retardación
-- Propósito: Identificar los 10 juzgados con mayor acumulación de causas > 365 días.
-- Tablas: iceberg.gold.top_juzgados_retardacion
-- Técnica: CTE + función de ventana ROW_NUMBER()
WITH juzgados_ordenados AS (
    SELECT
        distrito,
        juzgado,
        materia,
        total_causas_antiguas,
        ROUND(promedio_dias_retraso, 1) AS promedio_dias_retraso,
        ROW_NUMBER() OVER (
            ORDER BY total_causas_antiguas DESC, promedio_dias_retraso DESC
        ) AS posicion_nacional
    FROM iceberg.gold.top_juzgados_retardacion
)
SELECT *
FROM juzgados_ordenados
WHERE posicion_nacional <= 10
ORDER BY posicion_nacional;

-- 3. GROUP BY ... HAVING: Distritos con tasa de resolución < 0.4
-- Propósito: Detectar distritos judiciales con baja capacidad de resolución efectiva.
-- Tablas: iceberg.gold.carga_por_juzgado
-- Técnica: GROUP BY con filtro agregado HAVING
SELECT
    distrito,
    SUM(total_causas_ingresadas) AS total_ingresadas,
    SUM(total_causas_resueltas) AS total_resueltas,
    ROUND(SUM(total_causas_resueltas) * 1.0 / NULLIF(SUM(total_causas_ingresadas), 0), 4) AS tasa_resolucion_global
FROM iceberg.gold.carga_por_juzgado
GROUP BY distrito
HAVING SUM(total_causas_resueltas) * 1.0 / NULLIF(SUM(total_causas_ingresadas), 0) < 0.4
ORDER BY tasa_resolucion_global ASC;

-- 4. Subconsulta escalar: Juzgados con plazo promedio sobre el promedio nacional
-- Propósito: Aislar juzgados cuyo tiempo promedio de trámite supera la media nacional.
-- Tablas: iceberg.silver.resoluciones
-- Técnica: Subconsulta escalar en cláusula HAVING
SELECT
    distrito_judicial AS distrito,
    juzgado,
    materia,
    COUNT(*) AS total_resoluciones,
    ROUND(AVG(plazo_dias), 2) AS plazo_promedio_juzgado
FROM iceberg.silver.resoluciones
GROUP BY distrito_judicial, juzgado, materia
HAVING AVG(plazo_dias) > (
    SELECT AVG(plazo_dias) FROM iceberg.silver.resoluciones
)
ORDER BY plazo_promedio_juzgado DESC
LIMIT 20;

-- 5. LAG(): Variación mensual de ingresos por materia
-- Propósito: Medir el crecimiento o contracción mensual de nuevas causas por materia.
-- Tablas: iceberg.gold.tendencia_mensual_causas
-- Técnica: Agregación + función de ventana LAG()
WITH mensual_materia AS (
    SELECT
        periodo,
        materia,
        SUM(causas_ingresadas) AS ingresos_mes
    FROM iceberg.gold.tendencia_mensual_causas
    GROUP BY periodo, materia
)
SELECT
    periodo,
    materia,
    ingresos_mes,
    LAG(ingresos_mes) OVER (PARTITION BY materia ORDER BY periodo) AS ingresos_mes_anterior,
    ROUND(
        (ingresos_mes - LAG(ingresos_mes) OVER (PARTITION BY materia ORDER BY periodo)) * 100.0
        / NULLIF(LAG(ingresos_mes) OVER (PARTITION BY materia ORDER BY periodo), 0),
        2
    ) AS variacion_pct
FROM mensual_materia
ORDER BY materia, periodo;

-- 6. RANK(): Top 5 juzgados por carga procesal en cada distrito
-- Propósito: Identificar los 5 juzgados más demandados dentro de cada distrito judicial.
-- Tablas: iceberg.gold.carga_por_juzgado
-- Técnica: CTE + RANK() particionado por distrito
WITH carga_juzgado AS (
    SELECT
        distrito,
        juzgado,
        materia,
        SUM(total_causas_ingresadas) AS carga_total
    FROM iceberg.gold.carga_por_juzgado
    GROUP BY distrito, juzgado, materia
),
ranked AS (
    SELECT
        distrito,
        juzgado,
        materia,
        carga_total,
        RANK() OVER (PARTITION BY distrito ORDER BY carga_total DESC) AS rnk
    FROM carga_juzgado
)
SELECT distrito, rnk, juzgado, materia, carga_total
FROM ranked
WHERE rnk <= 5
ORDER BY distrito, rnk;

-- 7. Análisis temporal: Comparativa trimestral Q1-Q4 con CASE WHEN
-- Propósito: Evaluar estacionalidad de ingresos y resoluciones por trimestre.
-- Tablas: iceberg.gold.tendencia_mensual_causas
-- Técnica: Extracción de mes + CASE WHEN para agrupar trimestres
SELECT
    SUBSTR(periodo, 1, 4) AS anio,
    CASE
        WHEN CAST(SUBSTR(periodo, 6, 2) AS INTEGER) BETWEEN 1 AND 3 THEN 'Q1'
        WHEN CAST(SUBSTR(periodo, 6, 2) AS INTEGER) BETWEEN 4 AND 6 THEN 'Q2'
        WHEN CAST(SUBSTR(periodo, 6, 2) AS INTEGER) BETWEEN 7 AND 9 THEN 'Q3'
        ELSE 'Q4'
    END AS trimestre,
    SUM(causas_ingresadas) AS ingresos,
    SUM(causas_resueltas) AS resueltas,
    SUM(causas_pendientes) AS pendientes
FROM iceberg.gold.tendencia_mensual_causas
GROUP BY 1, 2
ORDER BY 1, 2;

-- 8. JOIN múltiple: Suspensión de audiencias vs. plazo promedio por materia
-- Propósito: Correlacionar la tasa de suspensión de audiencias con la duración procesal y carga.
-- Tablas: iceberg.gold.audiencias_y_suspensiones, iceberg.gold.tiempos_procesales, iceberg.gold.carga_por_juzgado
-- Técnica: JOIN múltiple entre 3 tablas Gold
SELECT
    a.distrito,
    a.materia,
    a.total_audiencias,
    ROUND(a.tasa_suspension * 100, 2) AS pct_suspension,
    a.motivo_principal,
    ROUND(AVG(t.avg_plazo_dias), 2) AS plazo_promedio_dias,
    SUM(c.total_causas_ingresadas) AS causas_ingresadas
FROM iceberg.gold.audiencias_y_suspensiones a
JOIN iceberg.gold.tiempos_procesales t
  ON a.distrito = t.distrito AND a.materia = t.materia
JOIN iceberg.gold.carga_por_juzgado c
  ON a.distrito = c.distrito AND a.materia = c.materia AND t.periodo = c.periodo
GROUP BY a.distrito, a.materia, a.total_audiencias, a.tasa_suspension, a.motivo_principal
ORDER BY pct_suspension DESC;

-- 9. Subconsulta correlacionada: Juzgados con más causas antiguas que el promedio de su distrito
-- Propósito: Detectar rezago relativo dentro de cada distrito judicial.
-- Tablas: iceberg.gold.top_juzgados_retardacion
-- Técnica: Subconsulta correlacionada en WHERE
SELECT
    t1.distrito,
    t1.juzgado,
    t1.materia,
    t1.total_causas_antiguas,
    ROUND(t1.promedio_dias_retraso, 1) AS promedio_dias_retraso
FROM iceberg.gold.top_juzgados_retardacion t1
WHERE t1.total_causas_antiguas > (
    SELECT AVG(t2.total_causas_antiguas)
    FROM iceberg.gold.top_juzgados_retardacion t2
    WHERE t2.distrito = t1.distrito
)
ORDER BY t1.distrito, t1.total_causas_antiguas DESC;

-- 10. Percentiles: Distribución de plazos procesales (p50, p90, p99) por materia
-- Propósito: Caracterizar la cola larga de retardación por materia judicial.
-- Tablas: iceberg.silver.resoluciones
-- Técnica: approx_percentile con arreglo de cuantiles
SELECT
    materia,
    COUNT(*) AS resoluciones,
    approx_percentile(plazo_dias, ARRAY[0.5, 0.9, 0.99]) AS percentiles_p50_p90_p99,
    MIN(plazo_dias) AS min_dias,
    MAX(plazo_dias) AS max_dias
FROM iceberg.silver.resoluciones
WHERE plazo_dias > 0
GROUP BY materia
ORDER BY resoluciones DESC;
