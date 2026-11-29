# Documentación de Fuentes y Capa Bronze

La capa **Bronze** conserva los datos en su estado crudo en MinIO (`s3a://bronze/`), agregando metadatos de ingesta (`_ingest_ts`, `_source_file` o metadatos Kafka) para garantizar trazabilidad y reprocesamiento.

## 1. Resumen de fuentes

| Fuente | Formato original | Origen / Generador | Ruta intermedia HDFS | Destino en Bronze (MinIO) | Frecuencia |
|---|---|---|---|---|---|
| **Eventos judiciales** | JSON (UTF-8) | `generador_eventos.py` + `productor_kafka.py` (tópico `eventos-judiciales`) | N/A (streaming directo desde Kafka) | `s3a://bronze/eventos_judiciales/` | Tiempo real (micro-batches cada 30 s) |
| **Eventos rechazados** | JSON + columna `motivo_rechazo` | `streaming_kafka.py` (reglas de validación) | N/A | `s3a://bronze/rechazados/` | Tiempo real |
| **Catálogo de juzgados** | CSV con cabecera | `generar_fuentes.py` | `hdfs:///landing/csv/catalogo_juzgados.csv` | `s3a://bronze/csv/catalogo_juzgados/` | Batch inicial / actualización maestra |
| **Población por distrito** | CSV con cabecera | `generar_fuentes.py` | `hdfs:///landing/csv/poblacion_distrito.csv` | `s3a://bronze/csv/poblacion_distrito/` | Batch inicial / anual referencial |
| **Causas históricas** | JSON Lines (`.jsonl`) | `generar_fuentes.py` | `hdfs:///landing/json/causas_historicas.jsonl` | `s3a://bronze/json/causas_historicas/` | Batch histórico |

## 2. Esquemas y organización

### 2.1 Eventos judiciales (`s3a://bronze/eventos_judiciales/`)
- **Particionamiento físico**: columnas planas `materia`, `anio`, `mes`, `dia` (derivadas de `timestamp`).
- **Columnas de trazabilidad**: `raw_value` (JSON original íntegro), `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `_ingest_ts`.
- **Campos del payload JSON (v1)**:
  - `evento_id` (UUID/string)
  - `timestamp` (ISO-8601 UTC, tiempo de emisión)
  - `tipo_evento` (`INGRESO_CAUSA | ACTUACION | RESOLUCION | AUDIENCIA`)
  - `causa`: `{ id_causa, nro_expediente, materia, distrito_judicial, juzgado_id, juzgado, tipo_proceso, fecha_ingreso, fecha_resolucion, estado_actual }`
  - `actuacion`: `{ id_actuacion, tipo, descripcion, usuario_responsable, duracion_minutos }`
  - `audiencia`: `{ suspendida, motivo_suspension }`
  - `resolucion`: `{ tipo_resolucion, resultado, plazo_dias }`
  - `sujetos`: arreglo de `{ rol, tipo_persona, departamento }`
- **Volumen objetivo**: `>= 100.000` eventos sintéticos, con ~1–2 % de suciedad controlada (`id_causa` nulo, `evento_id` duplicado, tipos inválidos, `materia` en minúsculas) rastreable en `rechazados/` y en las métricas de calidad de Silver.

### 2.2 Catálogo de juzgados (`s3a://bronze/csv/catalogo_juzgados/`)
- **Columnas**: `juzgado_id`, `nombre_juzgado`, `distrito_judicial`, `materia_principal`, `municipio`, `capacidad_mensual`, `activo`, `_ingest_ts`, `_source_file`.
- **Rol en Silver**: permite enriquecer los eventos y validar la existencia e información oficial de cada juzgado mediante `JOIN` por `juzgado_id`.

### 2.3 Población por distrito (`s3a://bronze/csv/poblacion_distrito/`)
- **Columnas**: `distrito_judicial`, `departamento`, `poblacion_estimada`, `anio_referencia`, `_ingest_ts`, `_source_file`.
- **Rol en Silver / Gold**: permite calcular la métrica `causas_por_100k_hab` en `iceberg.gold.carga_por_juzgado`.

### 2.4 Causas históricas (`s3a://bronze/json/causas_historicas/`)
- **Columnas**: `id_causa`, `nro_expediente`, `materia`, `distrito_judicial`, `juzgado_id`, `juzgado`, `tipo_proceso`, `fecha_ingreso`, `fecha_resolucion`, `estado_actual`, `_ingest_ts`, `_source_file`.
- **Rol en Silver**: se unifica con las causas provenientes del flujo de eventos Kafka aplicando deduplicación por `id_causa`.
