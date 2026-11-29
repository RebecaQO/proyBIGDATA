# Dashboards en Apache Superset

Conexión registrada por `scripts/superset-add-databases.sh`:
- **Nombre**: `Trino Judicial Gold`
- **SQLAlchemy URI**: `trino://admin@${VM1_IP}:8080/iceberg/gold`

---

## Dashboard 1: Carga Procesal Nacional
- **Propósito**: Monitorear el volumen de causas ingresadas, resueltas y en trámite por distrito judicial, materia y juzgado, junto con la densidad por cada 100.000 habitantes.
- **Datos usados**: `iceberg.gold.carga_por_juzgado`.
- **SQL base**:
  ```sql
  SELECT distrito, materia, juzgado, periodo,
         total_causas_ingresadas, total_causas_resueltas, total_en_tramite,
         tasa_resolucion, causas_por_100k_hab
  FROM iceberg.gold.carga_por_juzgado
  ```
- **Métricas**: `SUM(total_causas_ingresadas)`, `SUM(total_causas_resueltas)`, `AVG(tasa_resolucion)`, `MAX(causas_por_100k_hab)`.
- **Filtros**: `distrito`, `materia`, `periodo`.
- **Gráficos**:
  1. Tarjetas KPI (Total ingresadas, Total resueltas, Tasa de resolución promedio).
  2. Heatmap `distrito` × `materia` por `SUM(total_causas_ingresadas)`.
  3. Barras apiladas por `distrito` (`total_causas_resueltas` vs `total_en_tramite`).

---

## Dashboard 2: Tiempos de Justicia
- **Propósito**: Analizar la duración de los procesos judiciales (promedio, mediana y percentil 90) e identificar materias y distritos que superan el umbral crítico de 365 días.
- **Datos usados**: `iceberg.gold.tiempos_procesales`.
- **SQL base**:
  ```sql
  SELECT materia, distrito, tipo_proceso, periodo,
         avg_plazo_dias, median_plazo_dias, p90_plazo_dias, total_resoluciones
  FROM iceberg.gold.tiempos_procesales
  ```
- **Métricas**: `AVG(avg_plazo_dias)`, `AVG(median_plazo_dias)`, `MAX(p90_plazo_dias)`, `SUM(total_resoluciones)`.
- **Filtros**: `materia`, `distrito`, `tipo_proceso`, `periodo`.
- **Gráficos**:
  1. Box Plot / Barras comparativas de `avg_plazo_dias` y `p90_plazo_dias` por `materia`.
  2. Línea de tendencia temporal de `avg_plazo_dias` por `periodo`.
  3. Tabla de alerta con formato condicional para registros con `avg_plazo_dias > 365`.

---

## Dashboard 3: Tendencia y Estacionalidad
- **Propósito**: Observar la evolución mensual de causas ingresadas frente a resueltas, el crecimiento acumulado de causas pendientes y la variación mes a mes (`variacion_mom`).
- **Datos usados**: `iceberg.gold.tendencia_mensual_causas`.
- **SQL base**:
  ```sql
  SELECT periodo, materia, distrito,
         causas_ingresadas, causas_resueltas, causas_pendientes, variacion_mom
  FROM iceberg.gold.tendencia_mensual_causas
  ```
- **Métricas**: `SUM(causas_ingresadas)`, `SUM(causas_resueltas)`, `SUM(causas_pendientes)`, `AVG(variacion_mom)`.
- **Filtros**: `distrito`, `materia`, `periodo`.
- **Gráficos**:
  1. Serie de tiempo dual (`causas_ingresadas` vs `causas_resueltas` por `periodo`).
  2. Gráfico de barras de variación porcentual MoM (`variacion_mom * 100`).
  3. Área apilada de `causas_pendientes` por `materia`.

---

## Dashboard 4: Alerta de Retardación Judicial
- **Propósito**: Priorizar la intervención administrativa sobre los juzgados con mayor número de causas antiguas (> 365 días en trámite) y evaluar su relación con la suspensión de audiencias.
- **Datos usados**: `iceberg.gold.top_juzgados_retardacion`, `iceberg.gold.audiencias_y_suspensiones` (y opcional `iceberg.gold.indicadores_ventana` para tiempo real).
- **SQL base**:
  ```sql
  SELECT distrito, juzgado, materia,
         total_causas_antiguas, promedio_dias_retraso, ranking
  FROM iceberg.gold.top_juzgados_retardacion
  ```
- **Métricas**: `SUM(total_causas_antiguas)`, `AVG(promedio_dias_retraso)`, `MIN(ranking)`.
- **Filtros**: `distrito`, `materia`, `ranking <= 20`.
- **Gráficos**:
  1. Tabla Top 20 de juzgados ordenados por `total_causas_antiguas` descendente.
  2. Semáforo / Barras horizontales por `distrito` coloreadas por `AVG(promedio_dias_retraso)`.
  3. Gráfico combinado de `tasa_suspension` y `motivo_principal` desde `audiencias_y_suspensiones`.
  4. *(Opcional tiempo real)* Serie de ventanas de 5 minutos desde `iceberg.gold.indicadores_ventana`.
