"""Consumidor Kafka validador (grupo grp-validador) con envío a DLQ."""

import argparse
import json
import logging
import os
import signal
import time
from collections import Counter
from typing import Dict, Optional, Tuple

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("consumidor_kafka")

TIPOS_VALIDOS = {"INGRESO_CAUSA", "ACTUACION", "RESOLUCION", "AUDIENCIA"}
EJECUTANDO = True


def _sig_handler(_signum: int, _frame: object) -> None:
    global EJECUTANDO
    EJECUTANDO = False


def get_bootstrap() -> str:
    vm1 = os.environ.get("VM1_IP", "26.10.10.11")
    vm2 = os.environ.get("VM2_IP", "26.10.10.12")
    vm3 = os.environ.get("VM3_IP", "26.10.10.13")
    return os.environ.get("KAFKA_BOOTSTRAP", f"{vm1}:9092,{vm2}:9092,{vm3}:9092")


def validar_evento(raw: bytes) -> Tuple[bool, Optional[Dict[str, object]], str]:
    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception as exc:
        return False, None, f"json_invalido:{exc}"

    if not isinstance(data, dict):
        return False, None, "no_es_objeto"
    if not data.get("evento_id") or not data.get("timestamp"):
        return False, None, "falta_evento_id_o_timestamp"
    if data.get("tipo_evento") not in TIPOS_VALIDOS:
        return False, data, f"tipo_evento_invalido:{data.get('tipo_evento')}"
    causa = data.get("causa")
    if not isinstance(causa, dict) or not causa.get("id_causa"):
        return False, data, "id_causa_nulo_o_vacio"
    return True, data, "ok"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consumidor validador con DLQ")
    parser.add_argument("--topic", default="eventos-judiciales", help="Tópico fuente")
    parser.add_argument("--dlq-topic", default="eventos-judiciales-dlq", help="Tópico DLQ")
    parser.add_argument("--group-id", default="grp-validador", help="Grupo de consumo")
    parser.add_argument("--max-messages", type=int, default=0, help="Máximo de mensajes (0=ilimitado)")
    return parser.parse_args()


def main() -> None:
    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    args = parse_args()
    bootstrap = get_bootstrap()

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": args.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    dlq_producer = Producer({"bootstrap.servers": bootstrap, "acks": "all"})
    consumer.subscribe([args.topic])

    conteo_tipos: Counter[str] = Counter()
    conteo_distritos: Counter[str] = Counter()
    total = 0
    invalidos = 0
    inicio = time.monotonic()
    ultimo_reporte = inicio

    try:
        while EJECUTANDO:
            if args.max_messages > 0 and total >= args.max_messages:
                break
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Error Kafka: %s", msg.error())
                continue

            total += 1
            valido, data, motivo = validar_evento(msg.value())
            if valido and data is not None:
                conteo_tipos[str(data.get("tipo_evento"))] += 1
                causa = data.get("causa") or {}
                distrito = str(causa.get("distrito_judicial", "DESCONOCIDO")).upper()  # type: ignore[union-attr]
                conteo_distritos[distrito] += 1
            else:
                invalidos += 1
                dlq_payload = json.dumps(
                    {
                        "motivo": motivo,
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "raw": msg.value().decode("utf-8", errors="replace"),
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                dlq_producer.produce(args.dlq_topic, key=msg.key(), value=dlq_payload)
                dlq_producer.poll(0)

            ahora = time.monotonic()
            if ahora - ultimo_reporte >= 5.0:
                tp = TopicPartition(msg.topic(), msg.partition())
                _, high = consumer.get_watermark_offsets(tp, timeout=1.0)
                lag = max(0, high - msg.offset() - 1)
                logger.info(
                    "Consumidos=%d | Inválidos->DLQ=%d | Throughput=%.1f msg/s | Lag(p%d)=%d",
                    total,
                    invalidos,
                    total / max(ahora - inicio, 0.001),
                    msg.partition(),
                    lag,
                )
                ultimo_reporte = ahora
    finally:
        dlq_producer.flush(10)
        consumer.close()
        duracion = max(time.monotonic() - inicio, 0.001)
        logger.info(
            "Fin consumidor: total=%d, invalidos_dlq=%d, throughput=%.1f msg/s",
            total,
            invalidos,
            total / duracion,
        )
        logger.info("Conteo por tipo_evento: %s", dict(conteo_tipos))
        logger.info("Conteo por distrito: %s", dict(conteo_distritos))


if __name__ == "__main__":
    main()
