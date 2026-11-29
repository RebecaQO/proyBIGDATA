"""Generador de fuentes batch sintéticas (CSV y JSON Lines) para la capa Bronze."""

import argparse
import csv
import json
import logging
import os
import random
from datetime import date, timedelta
from typing import Dict, List

from faker import Faker

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("generar_fuentes")

DISTRITOS: List[Dict[str, object]] = [
    {"distrito": "SANTA CRUZ", "departamento": "Santa Cruz", "poblacion": 3487000, "juzgados": 18},
    {"distrito": "LA PAZ", "departamento": "La Paz", "poblacion": 3023000, "juzgados": 16},
    {"distrito": "COCHABAMBA", "departamento": "Cochabamba", "poblacion": 2117000, "juzgados": 14},
    {"distrito": "CHUQUISACA", "departamento": "Chuquisaca", "poblacion": 654000, "juzgados": 8},
    {"distrito": "ORURO", "departamento": "Oruro", "poblacion": 566000, "juzgados": 7},
    {"distrito": "POTOSI", "departamento": "Potosí", "poblacion": 916000, "juzgados": 8},
    {"distrito": "TARIJA", "departamento": "Tarija", "poblacion": 601000, "juzgados": 7},
    {"distrito": "BENI", "departamento": "Beni", "poblacion": 495000, "juzgados": 6},
    {"distrito": "PANDO", "departamento": "Pando", "poblacion": 163000, "juzgados": 4},
]

MATERIAS = ["PENAL", "CIVIL", "FAMILIA", "SOCIAL", "ADMINISTRATIVO"]
TIPOS_PROCESO = {
    "PENAL": ["ORDINARIO", "ABREVIADO", "INMEDIATO"],
    "CIVIL": ["ORDINARIO", "EJECUTIVO", "MONITORIO"],
    "FAMILIA": ["ASISTENCIA_FAMILIAR", "DIVORCIO", "FILIACION"],
    "SOCIAL": ["BENEFICIOS_SOCIALES", "REINCORPORACION"],
    "ADMINISTRATIVO": ["CONTENCIOSO", "COACTIVO_FISCAL"],
}
ESTADOS = ["EN_TRAMITE", "RESUELTO", "ARCHIVADO", "EN_APELACION"]


def crear_faker(seed: int) -> Faker:
    try:
        fk = Faker("es_ES")
    except Exception:
        fk = Faker("es_MX")
    Faker.seed(seed)
    return fk


def generar_catalogo_juzgados(out_dir: str, rng: random.Random) -> List[Dict[str, object]]:
    juzgados: List[Dict[str, object]] = []
    idx = 1
    for d in DISTRITOS:
        for n in range(1, int(d["juzgados"]) + 1):  # type: ignore[arg-type]
            materia = MATERIAS[(idx - 1) % len(MATERIAS)]
            juzgado_id = f"JUZ-{str(d['distrito'])[:3]}-{idx:03d}"
            juzgados.append(
                {
                    "juzgado_id": juzgado_id,
                    "nombre_juzgado": f"Juzgado Público {materia.title()} Nro. {n} - {d['departamento']}",
                    "distrito_judicial": d["distrito"],
                    "materia_principal": materia,
                    "municipio": d["departamento"],
                    "capacidad_mensual": rng.randint(80, 220),
                    "activo": "true",
                }
            )
            idx += 1

    ruta = os.path.join(out_dir, "catalogo_juzgados.csv")
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(juzgados[0].keys()))
        writer.writeheader()
        writer.writerows(juzgados)
    logger.info("Generado %s (%d juzgados)", ruta, len(juzgados))
    return juzgados


def generar_poblacion_distrito(out_dir: str) -> None:
    ruta = os.path.join(out_dir, "poblacion_distrito.csv")
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["distrito_judicial", "departamento", "poblacion_estimada", "anio_referencia"],
        )
        writer.writeheader()
        for d in DISTRITOS:
            writer.writerow(
                {
                    "distrito_judicial": d["distrito"],
                    "departamento": d["departamento"],
                    "poblacion_estimada": d["poblacion"],
                    "anio_referencia": 2025,
                }
            )
    logger.info("Generado %s (%d distritos)", ruta, len(DISTRITOS))


def generar_causas_historicas(
    out_dir: str,
    juzgados: List[Dict[str, object]],
    rng: random.Random,
    total_causas: int,
) -> None:
    ruta = os.path.join(out_dir, "causas_historicas.jsonl")
    hoy = date.today()
    with open(ruta, "w", encoding="utf-8") as f:
        for i in range(1, total_causas + 1):
            juz = rng.choice(juzgados)
            materia = str(juz["materia_principal"])
            dias_atras = rng.randint(90, 950)
            fecha_ing = hoy - timedelta(days=dias_atras)
            estado = rng.choices(ESTADOS, weights=[60, 25, 10, 5], k=1)[0]
            fecha_res = None
            if estado in ("RESUELTO", "ARCHIVADO"):
                plazo = rng.randint(45, min(dias_atras, 780))
                fecha_res = (fecha_ing + timedelta(days=plazo)).isoformat()
            reg = {
                "id_causa": f"CAU-HIST-{i:06d}",
                "nro_expediente": f"EXP-{fecha_ing.year}-{i:06d}",
                "materia": materia,
                "distrito_judicial": juz["distrito_judicial"],
                "juzgado_id": juz["juzgado_id"],
                "juzgado": juz["nombre_juzgado"],
                "tipo_proceso": rng.choice(TIPOS_PROCESO[materia]),
                "fecha_ingreso": fecha_ing.isoformat(),
                "fecha_resolucion": fecha_res,
                "estado_actual": estado,
            }
            f.write(json.dumps(reg, ensure_ascii=False) + "\n")
    logger.info("Generado %s (%d causas históricas)", ruta, total_causas)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Genera fuentes CSV y JSONL sintéticas")
    parser.add_argument("--out-dir", default="/opt/data", help="Directorio de salida")
    parser.add_argument("--seed", type=int, default=42, help="Semilla aleatoria")
    parser.add_argument("--causas-historicas", type=int, default=5000, help="Cantidad de causas históricas")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    rng = random.Random(args.seed)
    _ = crear_faker(args.seed)
    juzgados = generar_catalogo_juzgados(args.out_dir, rng)
    generar_poblacion_distrito(args.out_dir)
    generar_causas_historicas(args.out_dir, juzgados, rng, args.causas_historicas)


if __name__ == "__main__":
    main()
