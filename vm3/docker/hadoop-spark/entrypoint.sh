#!/usr/bin/env bash
set -euo pipefail

ROL="${1:-}"

case "$ROL" in
  namenode)
    mkdir -p /data/namenode
    if [[ -z "$(ls -A /data/namenode 2>/dev/null)" ]]; then
      echo "[entrypoint] Formateando NameNode por primera vez..."
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs --config "${HADOOP_CONF_DIR}" namenode
    ;;
  datanode)
    mkdir -p /data/datanode
    exec hdfs --config "${HADOOP_CONF_DIR}" datanode
    ;;
  resourcemanager)
    exec yarn --config "${HADOOP_CONF_DIR}" resourcemanager
    ;;
  nodemanager)
    mkdir -p /data/nm-local /data/nm-logs
    exec yarn --config "${HADOOP_CONF_DIR}" nodemanager
    ;;
  client)
    exec sleep infinity
    ;;
  *)
    echo "Uso: entrypoint.sh {namenode|datanode|resourcemanager|nodemanager|client}" >&2
    exit 1
    ;;
esac
