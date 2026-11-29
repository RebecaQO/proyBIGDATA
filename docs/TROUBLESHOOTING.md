# Guía de Resolución de Problemas (Troubleshooting)

## 1. Contenedores no arrancan tras reiniciar la VM (error de IP enlazada)
- **Síntoma**: `Bind for 26.10.10.1X:9092 failed: cannot assign requested address`.
- **Causa**: Docker inició antes de que levantara la interfaz VPN.
- **Solución**: Verificar que `/etc/systemd/system/docker.service.d/wait-vpn.conf` existe (instalado por `install-docker.sh`) y ejecutar `sudo systemctl daemon-reload && sudo systemctl restart docker`.

## 2. Error de permisos en bind mounts (Kafka, Postgres o Hadoop)
- **Síntoma**: `Permission denied` en `/var/lib/kafka/data`, `/var/lib/postgresql/data` o `/data/namenode`.
- **Solución**: Ejecutar `./scripts/init-dirs.sh` en la VM correspondiente (asigna UID 1000 a Kafka/Hadoop y UID 999 a Postgres).

## 3. Kafka no forma quórum o `CLUSTER_ID` inválido
- **Síntoma**: Kafka se reinicia con `InconsistentClusterIdException` o `Invalid cluster.id`.
- **Causa**: `KAFKA_CLUSTER_ID` distinto entre VM1, VM2 y VM3 o no generado con `kafka-storage.sh random-uuid`.
- **Solución**: Verificar que `.env` tiene exactamente el mismo `KAFKA_CLUSTER_ID` en las 3 VMs y que al menos 2 de 3 brokers están arriba.

## 4. Los DataNodes o NodeManagers no aparecen en VM1
- **Síntoma**: NameNode UI (`:9870`) muestra < 3 DataNodes o RM UI (`:8090`) < 3 NodeManagers.
- **Verificación**:
  1. `./scripts/check-network.sh` en VM2/VM3 para validar conectividad a `${VM1_IP}:8020` y `8032`.
  2. Revisar UFW: `sudo ufw status` debe permitir todo el tráfico desde `RADMIN_CIDR`.
  3. Confirmar que `config/hadoop/*.xml` fueron renderizados con `SELF_IP` correcto (`./scripts/render-config.sh`).

## 5. Spark sobre YARN se queda en estado `ACCEPTED` indefinidamente
- **Síntoma**: El job no pasa a `RUNNING`.
- **Causa**: No hay recursos libres en YARN (por ejemplo, `streaming_kafka.py` sigue corriendo y ocupando los slots).
- **Solución**: Detener el streaming antes de correr jobs batch (`silver_etl.py`, `gold_datasets.py`) o revisar memoria disponible en `http://${VM1_IP}:8090`.

## 6. Trino muestra menos de 3 nodos en `system.runtime.nodes`
- **Síntoma**: `SELECT count(*) FROM system.runtime.nodes` devuelve `1` en lugar de `3`.
- **Causa**: `node.internal-address` en `trino-worker/node.properties` no apunta a `${SELF_IP}`, o UFW bloquea el puerto `8080`.
- **Solución**: Re-renderizar `config/trino-worker/node.properties.tmpl` con `./scripts/render-config.sh` y reiniciar `trino-worker`.

## 7. Error `S3AFileSystem` o conexión rechazada a MinIO (`:9000`)
- **Síntoma**: Spark o Hive fallan al acceder a `s3a://bronze/` o `s3a://warehouse/`.
- **Solución**: Verificar que `minio` está `healthy`, que `init-minio-buckets.sh` creó los 4 buckets (`bronze`, `silver`, `gold`, `warehouse`) y que `publish-spark-jars.sh` subió `hadoop-aws` y `aws-java-sdk-bundle` a HDFS.
