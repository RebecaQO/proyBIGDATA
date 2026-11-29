"""Productor Kafka idempotente para eventos judiciales sintéticos."""

import argparse
import json
import logging
import os
import sys
import time
from typing import Optional

from confluent_kafka import Producer

from generador_eventos import generar_stream_eventos

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("productor_kafka")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publica eventos judiciales sintéticos en Kafka")
    parser.add_argument("--total", type=int, default=100000, help="Total de eventos a publicar")
    parser.add_argument("--batch-size", type=int, default=100, help="Tamaño de lote antes de poll/sleep")
    parser.add_argument("--sleep", type=float, default=0.1, help="Pausa en segundos entre lotes")
    parser.add_argument("--seed", type=int, default=42, help="Semilla aleatoria")
    parser.add_argument("--topic", default="eventos-judiciales", help="Tópico destino")
    parser.add_argument(
        "--catalogo",
        default="/opt/data/catalogo_juzgados.csv",
        help="Ruta al catálogo de juzgados CSV",
    )
    return parser.parse_args()


def get_bootstrap() -> str:
    vm1 = os.environ.get("VM1_IP", "26.10.10.11")
    vm2 = os.environ.get("VM2_IP", "26.10.10.12")
    vm3 = os.environ.get("VM3_IP", "26.10.10.13")
    return os.environ.get("KAFKA_BOOTSTRAP", f"{vm1}:9092,{vm2}:9092,{vm3}:9092")


def main() -> None:
    args = parse_args()
    bootstrap = get_bootstrap()
    logger.info("Conectando productor a %s -> tópico %s", bootstrap, args.topic)

    conf = {
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "linger.ms": 10,
        "compression.type": "snappy",
    }
    producer = Producer(conf)

    enviados = 0
    fallidos = 0

    def delivery_cb(err: Optional[object], _msg: object) -> None:
        nonlocal enviados, fallidos
        if err is not None:
            fallidos += 1
        else:
            enviados += 1

    inicio = time.monotonic()
    en_lote = 0
    for evento in generar_stream_eventos(args.total, seed=args.seed, catalogo_csv=args.catalogo):
        causa = evento.get("causa") or {}
        key_str = str(causa.get("id_causa") or "SIN-CAUSA")
        payload = json.dumps(evento, ensure_ascii=False).encode("utf-8")

        while True:
            try:
                producer.produce(
                    topic=args.topic,
                    key=key_str.encode("utf-8"),
                    value=payload,
                    on_delivery=delivery_cb,
                )
                break
            except BufferError:
                producer.poll(0.1)

        en_lote += 1
        if en_lote >= args.batch_size:
            producer.poll(0)
            if args.sleep > 0:
                time.sleep(args.sleep)
            en_lote = 0

    producer.flush(30)
    duracion = max(time.monotonic() - inicio, 0.001)
    throughput = enviados / duracion
    logger.info(
        "Resumen productor: enviados=%d, fallidos=%d, tiempo=%.2fs, throughput=%.1f msg/s",
        enviados,
        fallidos,
        duracion,
        throughput,
    )
    if fallidos > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
